from __future__ import annotations

import asyncio
import ssl
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.request import Request, urlopen


SOURCE_URLS = (
    "https://raw.githubusercontent.com/MarinaAqua/ProxyIP/main/Alive.txt",
    "https://raw.githubusercontent.com/FoolVPN-ID/Nautica/main/proxyList.txt",
)
TARGET_COUNTRIES = ("HK", "SG", "US", "JP", "UK", "AU", "TW", "TR")
CHECK_HOST = "speed.cloudflare.com"
CHECK_PATH = "/cdn-cgi/trace"
CHECK_TIMEOUT = 4.0
CHECK_CONCURRENCY = 100
MAX_SUCCESS_PER_GROUP = 100


@dataclass(frozen=True)
class ProxyRow:
    ip: str
    port: str
    country: str
    org: str

    @property
    def ip_port(self) -> str:
        return f"{self.ip}:{self.port}"

    def format_with_latency(self, latency: int = 0) -> str:
        meta = self.country if not self.org else f"{self.country} {self.org}"
        if latency and 0 < latency < 10**9:
            return f"{self.ip}:{self.port}#{meta} ~ {latency}"
        return f"{self.ip}:{self.port}#{meta}"


def fetch_text(url: str) -> str:
    req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_rows(text: str) -> Iterable[ProxyRow]:
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 3:
            continue
        ip, port, country = parts[0], parts[1], parts[2]
        if not ip or not port or not country:
            continue
        org = ",".join(parts[3:]).strip() if len(parts) > 3 else ""
        yield ProxyRow(ip=ip, port=port, country=country, org=org)


def parse_trace_response(raw_bytes: bytes, expected_host: str) -> Optional[Dict[str, str]]:
    text = raw_bytes.decode("utf-8", errors="replace")
    if "\r\n\r\n" in text:
        head, _, body = text.partition("\r\n\r\n")
    elif "\n\n" in text:
        head, _, body = text.partition("\n\n")
    else:
        return None

    status_lines = head.splitlines()
    if not status_lines:
        return None
    status_parts = status_lines[0].strip().split()
    if len(status_parts) < 2 or not status_parts[0].startswith("HTTP/1.") or status_parts[1] != "200":
        return None

    kv: Dict[str, str] = {}
    for line in body.splitlines():
        if "=" not in line:
            continue
        key, _, value = line.partition("=")
        kv[key.strip()] = value.strip()

    if kv.get("h") != expected_host:
        return None
    if not kv.get("colo") or not kv.get("fl"):
        return None
    if not kv.get("ip", "").strip():
        return None
    return kv


def _build_trace_request(check_host: str) -> bytes:
    return (
        f"GET {CHECK_PATH} HTTP/1.1\r\n"
        f"Host: {check_host}\r\n"
        f"User-Agent: Mozilla/5.0\r\n"
        f"Accept: */*\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")


async def _close_writer(writer: Optional[asyncio.StreamWriter]) -> None:
    if writer is None:
        return
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
    except Exception:
        pass


async def detect_local_public_ips(
    ssl_ctx: ssl.SSLContext,
    check_host: str = CHECK_HOST,
    timeout: float = 3.0,
) -> Set[str]:
    deadline = time.monotonic() + timeout
    writer: Optional[asyncio.StreamWriter] = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(
                host=check_host,
                port=443,
                ssl=ssl_ctx,
                server_hostname=check_host,
            ),
            timeout=max(0.1, deadline - time.monotonic()),
        )
        writer.write(_build_trace_request(check_host))
        await asyncio.wait_for(writer.drain(), timeout=max(0.1, deadline - time.monotonic()))
        data = await asyncio.wait_for(reader.read(4096), timeout=max(0.1, deadline - time.monotonic()))
        kv = parse_trace_response(data, check_host)
        if kv and kv.get("ip", "").strip():
            return {kv["ip"].strip()}
    except Exception:
        return set()
    finally:
        await _close_writer(writer)
    return set()


async def probe_proxy_ip(
    ip: str,
    port: str,
    ssl_ctx: ssl.SSLContext,
    check_host: str = CHECK_HOST,
    timeout: float = CHECK_TIMEOUT,
    local_public_ips: Optional[Set[str]] = None,
) -> Optional[int]:
    try:
        port_num = int(str(port).strip())
    except (TypeError, ValueError):
        return None
    if port_num < 1 or port_num > 65535:
        return None

    connect_host = ip.strip().strip("[]")
    if not connect_host:
        return None

    deadline = time.monotonic() + timeout
    started = time.perf_counter()
    writer: Optional[asyncio.StreamWriter] = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(
                host=connect_host,
                port=port_num,
                ssl=ssl_ctx,
                server_hostname=check_host,
            ),
            timeout=max(0.1, deadline - time.monotonic()),
        )
        writer.write(_build_trace_request(check_host))
        await asyncio.wait_for(writer.drain(), timeout=max(0.1, deadline - time.monotonic()))
        data = await asyncio.wait_for(reader.read(4096), timeout=max(0.1, deadline - time.monotonic()))
        latency_ms = max(1, int((time.perf_counter() - started) * 1000))
    except Exception:
        return None
    finally:
        await _close_writer(writer)

    kv = parse_trace_response(data, check_host)
    if not kv:
        return None
    if local_public_ips and kv["ip"].strip() in local_public_ips:
        return None
    return latency_ms


def _deduplicate_group_rows(rows: Sequence[ProxyRow]) -> List[ProxyRow]:
    deduped: List[ProxyRow] = []
    seen: Set[str] = set()
    for row in rows:
        if row.ip_port in seen:
            continue
        seen.add(row.ip_port)
        deduped.append(row)
    return deduped


async def rank_groups_by_country_async(
    groups: Dict[str, List[ProxyRow]],
    target_countries: Sequence[str] = TARGET_COUNTRIES,
    check_host: str = CHECK_HOST,
    timeout: float = CHECK_TIMEOUT,
    concurrency: int = CHECK_CONCURRENCY,
    max_success_per_group: int = MAX_SUCCESS_PER_GROUP,
) -> Dict[str, List[Tuple[ProxyRow, int]]]:
    deduped_groups: Dict[str, List[ProxyRow]] = {
        country: _deduplicate_group_rows(groups.get(country, []))
        for country in target_countries
    }

    unique_targets: Dict[str, Tuple[str, str]] = {}
    for country in target_countries:
        for row in deduped_groups[country]:
            if row.ip_port not in unique_targets:
                unique_targets[row.ip_port] = (row.ip, row.port)

    ranked_by_country: Dict[str, List[Tuple[ProxyRow, int]]] = {
        country: [] for country in target_countries
    }
    if not unique_targets:
        return ranked_by_country

    ssl_ctx = ssl.create_default_context()
    local_public_ips = await detect_local_public_ips(ssl_ctx=ssl_ctx, check_host=check_host)
    semaphore = asyncio.Semaphore(max(1, concurrency))
    latency_by_key: Dict[str, Optional[int]] = {}

    async def _probe_key(key: str, ip: str, port: str) -> None:
        async with semaphore:
            latency_by_key[key] = await probe_proxy_ip(
                ip=ip,
                port=port,
                ssl_ctx=ssl_ctx,
                check_host=check_host,
                timeout=timeout,
                local_public_ips=local_public_ips,
            )

    await asyncio.gather(*(_probe_key(key, ip, port) for key, (ip, port) in unique_targets.items()))

    for country in target_countries:
        valid_rows: List[Tuple[ProxyRow, int]] = []
        for row in deduped_groups[country]:
            latency = latency_by_key.get(row.ip_port)
            if latency is not None:
                valid_rows.append((row, latency))
        valid_rows.sort(key=lambda item: item[1])
        ranked_by_country[country] = valid_rows[:max_success_per_group]
        print(
            f"[{country}] candidates={len(deduped_groups[country])} "
            f"alive={len(valid_rows)} kept={len(ranked_by_country[country])}"
        )

    return ranked_by_country


def rank_groups_by_country(
    groups: Dict[str, List[ProxyRow]],
    target_countries: Sequence[str] = TARGET_COUNTRIES,
    check_host: str = CHECK_HOST,
    timeout: float = CHECK_TIMEOUT,
    concurrency: int = CHECK_CONCURRENCY,
    max_success_per_group: int = MAX_SUCCESS_PER_GROUP,
) -> Dict[str, List[Tuple[ProxyRow, int]]]:
    return asyncio.run(
        rank_groups_by_country_async(
            groups=groups,
            target_countries=target_countries,
            check_host=check_host,
            timeout=timeout,
            concurrency=concurrency,
            max_success_per_group=max_success_per_group,
        )
    )


def main(output_path: str) -> int:
    groups: Dict[str, List[ProxyRow]] = defaultdict(list)
    for url in SOURCE_URLS:
        text = fetch_text(url)
        for row in parse_rows(text):
            if row.country in TARGET_COUNTRIES:
                groups[row.country].append(row)

    ranked_by_country = rank_groups_by_country(groups)
    ordered_output: List[str] = []
    for country in TARGET_COUNTRIES:
        for row, latency in ranked_by_country[country]:
            ordered_output.append(row.format_with_latency(latency))

    if not ordered_output:
        print(
            "Error: no alive proxy IPs found across all target countries; keeping existing output unchanged.",
            file=sys.stderr,
        )
        return 1

    with open(output_path, "w", encoding="utf-8") as f:
        for line in ordered_output:
            f.write(line + "\n")

    return 0


if __name__ == "__main__":
    output = "Alive.txt"
    if len(sys.argv) > 1 and sys.argv[1].strip():
        output = sys.argv[1].strip()
    raise SystemExit(main(output))
