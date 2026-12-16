#!/usr/bin/env python3
"""Unified entrypoint for convert_cm and local TLS ProxyIP verification."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import ssl
import sys
import time
import traceback
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.request import Request, urlopen


DEFAULT_URL = "https://zip.cm.edu.kg/all.json"
DEFAULT_OUTPUT = "all_output.txt"
DEFAULT_FORMAT_TEMPLATE = "{$.ip}:{$.port}#{$.meta.country_cn} {$.meta.asOrganization} {$.meta.city}"
PLACEHOLDER_PATTERN = re.compile(r"\{\s*(\$\.[^{}]+?)\s*\}")

DEFAULT_SOURCE_URLS = (
    "https://raw.githubusercontent.com/xihadance/CloudflareIP/main/CM.txt",
    "https://raw.githubusercontent.com/MarinaAqua/ProxyIP/main/Alive.txt",
    "https://raw.githubusercontent.com/FoolVPN-ID/Nautica/main/proxyList.txt",
)
DEFAULT_TARGET_COUNTRIES = ("HK", "SG", "US", "UK", "AU", "JP", "TW", "TR")
DEFAULT_CHECK_HOST = "speed.cloudflare.com"
CHECK_PATH = "/cdn-cgi/trace"
DEFAULT_CHECK_TIMEOUT = 4.0
DEFAULT_CONCURRENCY = 100
DEFAULT_MAX_SUCCESS_PER_GROUP = 100
COUNTRY_ALIASES = {
    "HK": "HK",
    "香港": "HK",
    "HONGKONG": "HK",
    "HONG KONG": "HK",
    "SG": "SG",
    "新加坡": "SG",
    "SINGAPORE": "SG",
    "US": "US",
    "美国": "US",
    "UNITED STATES": "US",
    "USA": "US",
    "UK": "UK",
    "英国": "UK",
    "UNITED KINGDOM": "UK",
    "GB": "UK",
    "AU": "AU",
    "澳大利亚": "AU",
    "澳洲": "AU",
    "AUSTRALIA": "AU",
    "JP": "JP",
    "日本": "JP",
    "JAPAN": "JP",
    "TW": "TW",
    "台湾": "TW",
    "台灣": "TW",
    "中国台湾": "TW",
    "TAIWAN": "TW",
    "TR": "TR",
    "土耳其": "TR",
    "TURKEY": "TR",
    "TURKIYE": "TR",
    "TÜRKIYE": "TR",
    "TÜRKİYE": "TR",
}
TAGGED_PROXY_PATTERN = re.compile(r"^(?P<ip>[^:\s#]+):(?P<port>\d+)\#(?P<meta>.+)$")


def fetch_json_text(url: str, timeout: float = 15.0) -> str:
    headers = {
        "content-type": "text/plain;charset=UTF-8",
        "sec-ch-ua": '"Chromium";v="146", "Not-A.Brand";v="24", "Google Chrome";v="146"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "referer": "https://proxyip.snu.cc/",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/146.0.0.0 Safari/537.36"
        ),
    }

    request = Request(url, headers=headers)
    with urlopen(request, timeout=timeout) as response:
        charset = response.headers.get_content_charset() or "utf-8"
        content = response.read().decode(charset, errors="replace")
        return content


def build_display_name(item: dict) -> str:
    meta = item.get("meta")
    if not isinstance(meta, dict):
        meta = {}
    parts = [
        str(meta.get("country_cn", "")).strip(),
        str(meta.get("asOrganization", "")).strip(),
        str(meta.get("city", "")).strip(),
    ]
    name = " ".join(part for part in parts if part)
    return name or "UNKNOWN"


def _tokenize_json_path(path: str) -> list[str | int]:
    if not path.startswith("$."):
        raise ValueError(f"Unsupported placeholder path: {path}")

    body = path[2:]
    tokens: list[str | int] = []
    for part in body.split("."):
        if not part:
            continue
        while True:
            bracket_start = part.find("[")
            if bracket_start == -1:
                tokens.append(part)
                break
            if bracket_start > 0:
                tokens.append(part[:bracket_start])
            bracket_end = part.find("]", bracket_start)
            if bracket_end == -1:
                raise ValueError(f"Invalid placeholder path: {path}")
            index_text = part[bracket_start + 1 : bracket_end].strip()
            tokens.append(int(index_text))
            part = part[bracket_end + 1 :]
            if not part:
                break
    return tokens


def resolve_json_path(data: object, path: str) -> str:
    current = data
    try:
        for token in _tokenize_json_path(path):
            if isinstance(token, int):
                if not isinstance(current, list):
                    return ""
                current = current[token]
                continue
            if not isinstance(current, dict):
                return ""
            current = current.get(token, "")
    except (IndexError, TypeError, ValueError):
        return ""

    if current is None:
        return ""
    if isinstance(current, (dict, list)):
        return json.dumps(current, ensure_ascii=False)
    return str(current)


def render_format_template(item: dict, format_template: str) -> str:
    return PLACEHOLDER_PATTERN.sub(
        lambda match: resolve_json_path(item, match.group(1)),
        format_template,
    ).strip()


def build_output_lines(
    raw_json: str,
    format_template: str = DEFAULT_FORMAT_TEMPLATE,
) -> list[str]:
    payload = json.loads(raw_json)
    data = payload.get("data", [])
    if not isinstance(data, list):
        raise ValueError("Invalid JSON format: 'data' must be an array")

    lines: list[str] = []
    for item in data:
        if not isinstance(item, dict):
            continue

        ip = str(item.get("ip", "")).strip()
        if not ip:
            continue

        ports = item.get("port", [])
        if not isinstance(ports, list):
            continue

        for raw_port in ports:
            try:
                port = int(raw_port)
            except (TypeError, ValueError):
                continue
            if port < 1 or port > 65535:
                continue
            render_item = dict(item)
            render_item["ip"] = ip
            render_item["port"] = port
            if "meta" not in render_item or not isinstance(render_item["meta"], dict):
                render_item["meta"] = {}
            line = render_format_template(render_item, format_template)
            lines.append(line)
    return lines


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


def read_text_file(path: str) -> str:
    with open(path, "r", encoding="utf-8") as handle:
        return handle.read()


def normalize_country_label(label: str) -> str:
    normalized = label.strip()
    if not normalized:
        return ""
    alias_key = normalized.upper()
    return COUNTRY_ALIASES.get(alias_key, COUNTRY_ALIASES.get(normalized, normalized))


def _parse_csv_row(line: str) -> ProxyRow | None:
    parts = [p.strip() for p in line.split(",")]
    if len(parts) < 3:
        return None
    ip, port, country = parts[0], parts[1], parts[2]
    if not ip or not port or not country:
        return None
    org = ",".join(parts[3:]).strip() if len(parts) > 3 else ""
    return ProxyRow(ip=ip, port=port, country=normalize_country_label(country), org=org)


def _parse_tagged_row(line: str) -> ProxyRow | None:
    match = TAGGED_PROXY_PATTERN.match(line)
    if not match:
        return None
    meta = match.group("meta").strip()
    if not meta:
        return None
    parts = meta.split(None, 1)
    country = normalize_country_label(parts[0])
    org = parts[1].strip() if len(parts) > 1 else ""
    if not country:
        return None
    return ProxyRow(
        ip=match.group("ip").strip(),
        port=match.group("port").strip(),
        country=country,
        org=org,
    )


def parse_rows(text: str) -> Iterable[ProxyRow]:
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        row = _parse_csv_row(line)
        if row is None:
            row = _parse_tagged_row(line)
        if row is not None:
            yield row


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
    check_host: str = DEFAULT_CHECK_HOST,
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
    check_host: str = DEFAULT_CHECK_HOST,
    timeout: float = DEFAULT_CHECK_TIMEOUT,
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


async def filter_and_rank_groups_async(
    groups: Dict[str, List[ProxyRow]],
    target_countries: Sequence[str],
    max_success_per_group: int,
    check_host: str = DEFAULT_CHECK_HOST,
    check_timeout: float = DEFAULT_CHECK_TIMEOUT,
    concurrency: int = DEFAULT_CONCURRENCY,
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
                timeout=check_timeout,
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


def filter_and_rank_groups(
    groups: Dict[str, List[ProxyRow]],
    target_countries: Sequence[str],
    max_success_per_group: int,
    check_host: str = DEFAULT_CHECK_HOST,
    check_timeout: float = DEFAULT_CHECK_TIMEOUT,
    concurrency: int = DEFAULT_CONCURRENCY,
) -> Dict[str, List[Tuple[ProxyRow, int]]]:
    return asyncio.run(
        filter_and_rank_groups_async(
            groups=groups,
            target_countries=target_countries,
            max_success_per_group=max_success_per_group,
            check_host=check_host,
            check_timeout=check_timeout,
            concurrency=concurrency,
        )
    )


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run convert_cm or local TLS ProxyIP verification from a single entrypoint",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    convert_parser = subparsers.add_parser(
        "convert",
        help="Export ip:port lines from cm all.json data",
    )
    convert_parser.add_argument("--url", default=DEFAULT_URL, help="JSON source URL")
    convert_parser.add_argument(
        "--output",
        default=DEFAULT_OUTPUT,
        help="Output file path",
    )
    convert_parser.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="Download timeout in seconds",
    )
    convert_parser.add_argument(
        "--format",
        default=DEFAULT_FORMAT_TEMPLATE,
        help="Output template, for example '{$.ip}:{$.port}#{$.meta.country_cn}'",
    )

    alive_parser = subparsers.add_parser(
        "alive",
        help="Fetch proxy lists, verify availability locally via TLS trace, and write ranked output",
    )
    alive_parser.add_argument(
        "output",
        nargs="?",
        default="Alive.txt",
        help="Output file path",
    )
    alive_parser.add_argument(
        "--source-url",
        action="append",
        dest="source_urls",
        default=None,
        help="Source URL, repeat to provide multiple lists",
    )
    alive_parser.add_argument(
        "--source-file",
        action="append",
        dest="source_files",
        default=None,
        help="Local source file path, repeat to provide multiple files",
    )
    alive_parser.add_argument(
        "--target-country",
        action="append",
        dest="target_countries",
        default=None,
        help="Country code to keep, repeat to provide multiple countries",
    )
    alive_parser.add_argument(
        "--check-host",
        default=DEFAULT_CHECK_HOST,
        help="Cloudflare hostname used for SNI and /cdn-cgi/trace verification",
    )
    alive_parser.add_argument(
        "--check-timeout",
        type=float,
        default=DEFAULT_CHECK_TIMEOUT,
        help="Per-IP TLS probe timeout in seconds",
    )
    alive_parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help="Maximum concurrent TLS probes",
    )
    alive_parser.add_argument(
        "--max-success-per-group",
        type=int,
        default=DEFAULT_MAX_SUCCESS_PER_GROUP,
        help="Maximum number of rows to keep per country after ranking",
    )
    # Deprecated compatibility options retained so existing callers do not fail.
    alive_parser.add_argument("--api-url", default=None, help=argparse.SUPPRESS)
    alive_parser.add_argument("--large-group-batch-size", type=int, default=None, help=argparse.SUPPRESS)
    alive_parser.add_argument("--direct-request-limit", type=int, default=None, help=argparse.SUPPRESS)
    alive_parser.add_argument("--shard-workers", type=int, default=None, help=argparse.SUPPRESS)
    alive_parser.add_argument("--batch-retries", type=int, default=None, help=argparse.SUPPRESS)
    return parser


def run_convert(args: argparse.Namespace) -> int:
    raw_json = fetch_json_text(args.url, timeout=args.timeout)
    lines = build_output_lines(raw_json, format_template=args.format)
    with open(args.output, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines))
        if lines:
            handle.write("\n")
    print(f"已输出 {len(lines)} 条到 {args.output}")
    return 0


def run_alive(args: argparse.Namespace) -> int:
    groups: Dict[str, List[ProxyRow]] = defaultdict(list)
    source_files = list(args.source_files) if args.source_files else []
    if args.source_urls:
        source_urls = list(args.source_urls)
    elif source_files:
        source_urls = []
    else:
        source_urls = list(DEFAULT_SOURCE_URLS)
    if args.target_countries:
        normalized_targets: List[str] = []
        for raw_country in args.target_countries:
            code = normalize_country_label(raw_country)
            if code and code not in normalized_targets:
                normalized_targets.append(code)
        target_countries = tuple(normalized_targets) if normalized_targets else DEFAULT_TARGET_COUNTRIES
    else:
        target_countries = DEFAULT_TARGET_COUNTRIES
    target_country_set = set(target_countries)

    for url in source_urls:
        text = fetch_text(url)
        for row in parse_rows(text):
            if row.country in target_country_set:
                groups[row.country].append(row)
    for path in source_files:
        text = read_text_file(path)
        for row in parse_rows(text):
            if row.country in target_country_set:
                groups[row.country].append(row)

    ranked_by_country = filter_and_rank_groups(
        groups=groups,
        target_countries=target_countries,
        max_success_per_group=max(1, args.max_success_per_group),
        check_host=args.check_host,
        check_timeout=max(0.5, args.check_timeout),
        concurrency=max(1, args.concurrency),
    )

    ordered_output: List[str] = []
    for country in target_countries:
        for row, latency in ranked_by_country[country]:
            ordered_output.append(row.format_with_latency(latency))

    if not ordered_output:
        print(
            "Error: no alive proxy IPs found across all target countries; keeping existing output unchanged.",
            file=sys.stderr,
        )
        return 1

    with open(args.output, "w", encoding="utf-8") as handle:
        for line in ordered_output:
            handle.write(line + "\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_argument_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "convert":
            return run_convert(args)
        if args.command == "alive":
            return run_alive(args)
        parser.error(f"Unsupported command: {args.command}")
        return 2
    except Exception as exc:  # noqa: BLE001
        print(f"执行失败: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
