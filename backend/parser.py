"""Common Log Format (CLF) parser and diagnostic utilities for NASA web logs."""

from __future__ import annotations

import re
from typing import Any

# Standard Common Log Format: host ident authuser [timestamp] "METHOD URL PROTOCOL" status bytes
LOG_PATTERN = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]*)\] "(\S+) (\S+)[^"]*" (\d{3}) (\S+)'
)

_MONTH_MAP = {
    "Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04",
    "May": "05", "Jun": "06", "Jul": "07", "Aug": "08",
    "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12",
}

_IMAGE_EXTS = (".gif", ".jpg", ".jpeg", ".xbm", ".bmp", ".png", ".ico")
_DOC_EXTS = (".html", ".htm", ".txt", ".ps", ".pdf", ".doc")
_SCRIPT_EXTS = (".pl", ".cgi", ".sh")


def parse_line_basic(line: str) -> tuple[str, str, int] | None:
    """Parse a CLF log line into (host, url, status) or None if malformed."""
    match = LOG_PATTERN.match(line)
    if match is None:
        return None
    host, _ts, _method, url, status, _size = match.groups()
    return (host, url, int(status))


def _parse_timestamp_parts(ts: str) -> tuple[str, str]:
    """Extract ('YYYY-MM-DD', 'HH') from '01/Jul/1995:00:00:01 -0400' without strptime."""
    # Expected format: DD/Mon/YYYY:HH:MM:SS ...
    if len(ts) >= 14 and ts[2] == "/" and ts[6] == "/" and ts[11] == ":":
        day = ts[0:2]
        mon = _MONTH_MAP.get(ts[3:6], "00")
        year = ts[7:11]
        hour = ts[12:14]
        if mon != "00" and day.isdigit() and year.isdigit() and hour.isdigit():
            return (f"{year}-{mon}-{day}", hour)
    return ("unknown", "00")


def parse_line_rich(line: str) -> tuple[str, str, str, int, int, str, str] | None:
    """Parse a CLF line into (host, method, url, status, bytes_sent, date_str, hour_str)."""
    match = LOG_PATTERN.match(line)
    if match is None:
        return None
    host, ts, method, url, status_str, size_str = match.groups()
    bytes_sent = int(size_str) if size_str.isdigit() else 0
    date_str, hour_str = _parse_timestamp_parts(ts)
    return (host, method.upper(), url, int(status_str), bytes_sent, date_str, hour_str)


def classify_url_category(url: str) -> str:
    """Group a requested URL path into an interpretable web resource category."""
    lower = url.lower()
    if lower.endswith(_IMAGE_EXTS):
        return "Images & Media"
    if lower.endswith(_DOC_EXTS):
        return "HTML & Docs"
    if lower.endswith("/") or lower == "/":
        return "Directory / Index"
    if lower.endswith(_SCRIPT_EXTS) or "/cgi-bin/" in lower or "/htbin/" in lower:
        return "CGI / Scripts"
    return "Other Assets"


def inspect_line(line: str) -> dict[str, Any]:
    """Return full diagnostic parse details for the interactive CLF Regex Inspector."""
    clean = line.rstrip("\r\n")
    match = LOG_PATTERN.match(clean)
    if match is None:
        # Diagnose common failure mode
        reason = "Line does not match Common Log Format structure"
        if not clean.strip():
            reason = "Empty line"
        elif "[" not in clean or "]" not in clean:
            reason = "Missing bracketed [timestamp] field (truncated or binary line)"
        elif '"' not in clean:
            reason = "Missing quoted HTTP request block"
        else:
            quote_part = re.search(r'"([^"]*)"', clean)
            if quote_part:
                tokens = quote_part.group(1).split()
                if len(tokens) < 2 or (len(tokens) == 2 and tokens[1].upper().startswith("HTTP/")):
                    reason = "Malformed HTTP request: missing URL token after method"
                elif not re.search(r'" \d{3} \S+$', clean):
                    reason = "Missing or non-numeric HTTP status code / response bytes"
            elif not re.search(r'" \d{3} \S+$', clean):
                reason = "Missing or non-numeric HTTP status code / response bytes"
        return {
            "raw": clean,
            "valid": False,
            "reason": reason,
            "fields": None,
        }

    host, ts, method, url, status_str, size_str = match.groups()
    date_str, hour_str = _parse_timestamp_parts(ts)
    has_inner_quote = '"' in url
    return {
        "raw": clean,
        "valid": True,
        "reason": "Matched with stray quote inside URL token" if has_inner_quote else "Valid NCSA Common Log Format",
        "warning": "URL contains an embedded double-quote (client malformed request)" if has_inner_quote else None,
        "fields": {
            "host": host,
            "timestamp": ts,
            "date": date_str,
            "hour": hour_str,
            "method": method.upper(),
            "url": url,
            "category": classify_url_category(url),
            "status": int(status_str),
            "bytes": int(size_str) if size_str.isdigit() else 0,
            "raw_bytes": size_str,
        },
    }


def build_raw_check_pattern(url: str) -> re.Pattern[str]:
    """Build exact raw-line regex matching a requested URL cleanly terminated before status."""
    return re.compile(r'"\S+ ' + re.escape(url) + r'(?:\s+[^\s"]+)?" \d{3}')
