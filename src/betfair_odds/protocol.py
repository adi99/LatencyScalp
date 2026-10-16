"""Validation of the documented betfair-odds wire contract, before publication."""

import math
from datetime import datetime


class InvalidFrame(ConnectionError):
    """The session must obtain a new snapshot before its cache is usable."""


def require(condition, message):
    if not condition:
        raise InvalidFrame(message)


def number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def identifier(value):
    return isinstance(value, str) and bool(value.strip()) and not any(c.isspace() for c in value)


def timestamp(value):
    require(isinstance(value, str), "invalid timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        require(parsed.utcoffset() is not None, "timestamp requires timezone")
        return parsed.timestamp()
    except (ValueError, OverflowError, OSError) as error:
        raise InvalidFrame("invalid timestamp") from error


def removed_key(value):
    require(isinstance(value, str), "invalid removed row")
    parts = value.split()
    require(len(parts) == 3, "invalid removed row")
    try:
        runner, handicap = int(parts[1]), float(parts[2])
    except (ValueError, OverflowError) as error:
        raise InvalidFrame("invalid removed row") from error
    require(identifier(parts[0]) and runner > 0 and math.isfinite(handicap), "invalid removed row")
    return parts[0], runner, handicap


def validate_rows(rows):
    require(isinstance(rows, list), "rows must be an array")
    keys = set()
    for row in rows:
        require(isinstance(row, dict), "row must be an object")
        require(identifier(row.get("marketId")), "invalid marketId")
        for field in ("name", "runner"):
            require(isinstance(row.get(field), str), "invalid row name")
        require("marketType" in row and (row["marketType"] is None or isinstance(row["marketType"], str)),
                "invalid marketType")
        for field in ("runnerId", "handicap", "sortPriority", "backOdds", "backSize", "layOdds", "laySize"):
            require(number(row.get(field)), "invalid numeric row field: " + field)
        require(row["runnerId"] > 0 and row["runnerId"] == int(row["runnerId"]), "invalid runnerId")
        require(row["sortPriority"] >= 1 and row["sortPriority"] == int(row["sortPriority"]), "invalid sortPriority")
        for side in ("back", "lay"):
            odds, size = row[side + "Odds"], row[side + "Size"]
            require((odds == 0 or odds > 1) and size >= 0, "invalid odds or size")
            require(odds != 0 or size == 0, "unpriced side has size")
        key = (row["marketId"], row["runnerId"], row["handicap"])
        require(key not in keys, "duplicate row identity")
        keys.add(key)


def validate_head(head, *, delta=False):
    require(isinstance(head, dict), "head must be an object")
    require(not any(key.startswith("_") or (key == "rows" and not delta) for key in head), "reserved event field")
    for field in ("team1", "team2", "sport", "tournament"):
        if field in head:
            require(head[field] is None or isinstance(head[field], str), "invalid event identity")
    if head.get("openTimestamp") is not None:
        timestamp(head["openTimestamp"])


def validate_frame(frame, feed):
    """Return the board revision and provider receipt timestamp."""
    require(frame.get("feed") == feed, "missing or invalid feed")
    meta = frame.get("meta")
    require(isinstance(meta, dict) and meta.get("feed") == feed, "missing or invalid metadata")
    for field in ("seq", "delta_seq", "event_count"):
        require(type(meta.get(field)) is int and meta[field] >= 0, "invalid metadata " + field)
    require(type(meta.get("stale")) is bool, "missing or invalid stale flag")
    for field in ("age_ms", "snapshot_age_ms"):
        require(number(meta.get(field)) and meta[field] >= 0, "invalid metadata " + field)
    received = timestamp(meta.get("receivedAt"))
    kind = frame["type"]
    if kind == "snapshot":
        require("removed" not in frame, "snapshot cannot carry removals")
        require(("seq" in frame) == ("final" in frame), "incomplete snapshot chunk envelope")
        if "seq" in frame:
            require(type(frame["seq"]) is int and frame["seq"] >= 0 and type(frame["final"]) is bool,
                    "invalid snapshot chunk envelope")
    else:
        require(isinstance(frame.get("removed"), list) and all(identifier(x) for x in frame["removed"]),
                "invalid removed events")
    payload = frame.get({"snapshot": "liveMap", "update": "changed", "delta": "events"}[kind])
    require(isinstance(payload, dict), "event collection must be an object")
    for event_id, event in payload.items():
        require(identifier(event_id) and isinstance(event, dict), "invalid event")
        validate_head(event, delta=kind == "delta")
        validate_rows(event.get("rows" if kind == "delta" else "markets"))
        if kind == "delta":
            if "new" in event:
                require(type(event["new"]) is bool, "invalid new flag")
            require(not event.get("new") or "head" in event, "new event requires head")
            if "head" in event:
                validate_head(event["head"])
            if "removedRows" in event:
                require(isinstance(event["removedRows"], list), "invalid removedRows")
                for value in event["removedRows"]:
                    removed_key(value)
        for field in ("status", "suspendReason", "marketId"):
            if event.get(field) is not None:
                require(isinstance(event[field], str), "invalid " + field)
        if event.get("inPlay") is not None:
            require(type(event["inPlay"]) is bool, "invalid inPlay")
        if event.get("ts") is not None:
            require(number(event["ts"]) and event["ts"] >= 0, "invalid ts")
    return (meta["seq"], meta["delta_seq"]), received
