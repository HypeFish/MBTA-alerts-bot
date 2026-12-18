"""MBTA V3 API helpers: stream subway alerts and normalize them.

Deliberately has no third-party imports so the parsing/filtering logic can be
tested on its own. `stream_alerts` takes an aiohttp-style session from the caller.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone

log = logging.getLogger("mbta")

API_BASE = "https://api-v3.mbta.com"

# Route IDs the V3 API uses for rapid transit.
SUBWAY_ROUTES = [
    "Red", "Orange", "Blue",
    "Green-B", "Green-C", "Green-D", "Green-E",
    "Mattapan",
]

# User-facing lines (all Green branches are grouped under "Green").
LINES = ["Red", "Orange", "Blue", "Green", "Mattapan"]

LINE_COLORS = {
    "Red": 0xDA291C,
    "Orange": 0xED8B00,
    "Blue": 0x003DA5,
    "Green": 0x00843D,
    "Mattapan": 0xDA291C,
}

# Defaults focus on delays and suspensions. Both are overridable via env vars
# (see .env.example); the effect names come from the GTFS-realtime Alert spec.
DEFAULT_EFFECTS = frozenset(
    {"DELAY", "SUSPENSION", "SHUTTLE", "CANCELLATION", "DETOUR", "NO_SERVICE"}
)
DEFAULT_MIN_SEVERITY = 3

Period = tuple["datetime | None", "datetime | None"]


@dataclass(frozen=True)
class Alert:
    id: str
    effect: str
    severity: int
    lifecycle: str
    header: str
    url: str | None
    updated_at: str                  # ISO 8601 string, exactly as the API sent it
    lines: tuple[str, ...]           # subset of LINES, in LINES order
    routes: tuple[str, ...]          # raw route IDs, e.g. ("Green-B", "Green-C")
    active_periods: tuple[Period, ...] = ()
    description: str = ""            # longer details, when the MBTA provides them
    timeframe: str = ""              # human-readable, e.g. "this weekend"


def line_for_route(route_id: str) -> str | None:
    if route_id.startswith("Green"):
        return "Green"
    return route_id if route_id in LINES else None


def _parse_dt(value) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse_alert(item: dict) -> Alert:
    """Convert one JSON:API alert resource into an Alert."""
    attrs = item.get("attributes", {})
    routes = sorted(
        {e["route"] for e in attrs.get("informed_entity", []) if e.get("route")}
    )
    found = {line_for_route(r) for r in routes}
    lines = tuple(l for l in LINES if l in found)
    periods = tuple(
        (_parse_dt(p.get("start")), _parse_dt(p.get("end")))
        for p in attrs.get("active_period", [])
    )
    return Alert(
        id=str(item["id"]),
        effect=attrs.get("effect") or "UNKNOWN",
        severity=int(attrs.get("severity") or 0),
        lifecycle=attrs.get("lifecycle") or "",
        header=(attrs.get("header") or attrs.get("short_header") or "").strip(),
        url=attrs.get("url"),
        updated_at=attrs.get("updated_at") or "",
        lines=lines,
        routes=tuple(routes),
        active_periods=periods,
        description=(attrs.get("description") or "").strip(),
        timeframe=(attrs.get("timeframe") or "").strip(),
    )


def should_post(alert: Alert, effects, min_severity: int) -> bool:
    return bool(alert.lines) and alert.effect in effects and alert.severity >= min_severity


def is_active(alert: Alert, now: datetime) -> bool:
    """True if `now` falls inside any of the alert's active periods.

    The stream delivers future and past alerts too, so this replaces the
    filter[datetime]=NOW query we'd use with plain requests. An alert with no
    period information is treated as active.
    """
    if not alert.active_periods:
        return True
    return any(
        (start is None or start <= now) and (end is None or now <= end)
        for start, end in alert.active_periods
    )


def updated_epoch(alert: Alert) -> int | None:
    dt = _parse_dt(alert.updated_at)
    return int(dt.timestamp()) if dt else None


async def iter_sse(lines):
    """Parse a Server-Sent Events stream.

    `lines` is an async iterator of lines (bytes or str). Yields (event, data)
    for each complete event; data lines of one event are joined with newlines.
    """
    event, data = None, []
    async for raw in lines:
        line = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        line = line.rstrip("\r\n")
        if line == "":
            if event is not None or data:
                yield event or "message", "\n".join(data)
            event, data = None, []
        elif line.startswith(":"):
            continue  # comment / keep-alive
        else:
            field, _, value = line.partition(":")
            if value.startswith(" "):
                value = value[1:]
            if field == "event":
                event = value
            elif field == "data":
                data.append(value)


async def stream_alerts(session, api_key: str, timeout=None):
    """Connect to the alerts stream and yield decoded updates, forever or until it drops.

    Yields:
      ("reset", [Alert, ...])  full current state (always first; may repeat)
      ("add" | "update", Alert)
      ("remove", alert_id)

    Streaming requires an API key. Raises on HTTP errors; the caller reconnects.
    """
    params = {"filter[route]": ",".join(SUBWAY_ROUTES)}
    headers = {"Accept": "text/event-stream", "x-api-key": api_key}
    async with session.get(
        f"{API_BASE}/alerts", params=params, headers=headers, timeout=timeout
    ) as resp:
        resp.raise_for_status()
        async for event, data in iter_sse(resp.content):
            try:
                payload = json.loads(data)
                if event == "reset":
                    yield "reset", [parse_alert(i) for i in payload]
                elif event in ("add", "update"):
                    yield event, parse_alert(payload)
                elif event == "remove":
                    yield "remove", str(payload["id"])
            except (ValueError, KeyError, TypeError) as exc:
                log.warning("Skipping malformed %r event: %s", event, exc)
