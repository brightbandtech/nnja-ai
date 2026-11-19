"""Helpers shared by the tools: response envelope, dates, bounding output size."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from typing import Any

from nnja_ai_mcp.core.catalog import Catalog

DOCS = {
    "routes": "nnja://docs/get-started/choose-a-route",
    "layout": "nnja://docs/archive/layout",
    "versions": "nnja://docs/archive/versions-and-updates",
    "schema": "nnja://docs/explore/schema-timeline",
    "availability": "nnja://docs/explore/availability",
    "platforms": "nnja://docs/explore/platforms",
    "public": "nnja://docs/archive/public-surfaces",
    "arraylake": "nnja://docs/access/arraylake",
}


async def envelope(cat: Catalog, body: dict[str, Any], docs: list[str] | None = None) -> dict[str, Any]:
    """Stamp a tool response with the catalog date and relevant docs pages.

    Args:
        cat: Catalog the answer came from.
        body: Tool-specific payload.
        docs: Keys of ``DOCS`` (or full ``nnja://`` URIs) to cite.

    Returns:
        The payload with ``catalog_as_of`` and ``docs`` added.
    """
    out = dict(body)
    out["catalog_as_of"] = await cat.catalog_as_of()
    if docs:
        out["docs"] = [DOCS.get(d, d) for d in docs]
    return out


def parse_day(value: str, *, end: bool = False) -> date:
    """Parse ``YYYY``, ``YYYY-MM`` or ``YYYY-MM-DD`` into a date.

    Args:
        value: Date string.
        end: For partial dates, return the last day of the year or month instead of the first.

    Returns:
        The date.

    Raises:
        ValueError: If the string isn't one of the accepted forms.
    """
    v = value.strip()
    if re.fullmatch(r"\d{4}", v):
        return date(int(v), 12, 31) if end else date(int(v), 1, 1)
    if re.fullmatch(r"\d{4}-\d{2}", v):
        y, m = int(v[:4]), int(v[5:])
        if not end:
            return date(y, m, 1)
        nxt = date(y + (m == 12), m % 12 + 1, 1)
        return nxt - timedelta(days=1)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
        return date.fromisoformat(v)
    raise ValueError(f"expected YYYY, YYYY-MM or YYYY-MM-DD, got {value!r}")


def parse_window(start: str, end: str) -> tuple[datetime, datetime]:
    """Parse an observation-time window into a half-open ``[start, end)`` pair of UTC datetimes.

    Dates are whole days and ``end`` is inclusive of its day (``2024-07-14`` to ``2024-07-14`` is one
    day). Datetimes (``2024-07-14T06:00``) are taken as given, with ``end`` exclusive.

    Args:
        start: Start date or datetime.
        end: End date or datetime.

    Returns:
        (start, end) as naive UTC datetimes.

    Raises:
        ValueError: If a value can't be parsed or the window is empty.
    """

    def one(v: str, is_end: bool) -> datetime:
        if "T" in v or " " in v.strip():
            return datetime.fromisoformat(v.strip().replace("Z", "").replace(" ", "T")).replace(tzinfo=None)
        d = parse_day(v, end=is_end)
        dt = datetime(d.year, d.month, d.day)
        return dt + timedelta(days=1) if is_end else dt

    s, e = one(start, False), one(end, True)
    if e <= s:
        raise ValueError(f"empty window: {start} .. {end}")
    return s, e


def days_in(start: date, end: date) -> list[date]:
    """Every date from ``start`` to ``end`` inclusive."""
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def human_bytes(n: float) -> str:
    """Format a byte count, e.g. ``1.2 GB``."""
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if abs(n) < 1000 or unit == "PB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1000
    return f"{n:.1f} PB"


def page(items: list[Any], limit: int, offset: int = 0) -> tuple[list[Any], dict[str, Any]]:
    """Slice a list and describe the slice.

    Args:
        items: Full list.
        limit: Page size.
        offset: Start index.

    Returns:
        (slice, pagination info with ``total``, ``offset``, ``returned`` and ``next_offset``).
    """
    chunk = items[offset : offset + limit]
    nxt = offset + len(chunk)
    return chunk, {
        "total": len(items),
        "offset": offset,
        "returned": len(chunk),
        "next_offset": nxt if nxt < len(items) else None,
    }
