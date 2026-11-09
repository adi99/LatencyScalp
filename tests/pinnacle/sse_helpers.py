"""Shared builders for test_sse.py (pinnodds SSE: snapshots, bootstrap, latest events and access errors); other test modules use them too."""
import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.pinnacle.sse import PinnoddsSSEClient


def drop(**overrides):
    return {"alerted": time.time(), "id": 123, "sport_id": 7, "home": "A", "away": "B",
            "starts": "2026-10-02T12:00:00Z", "period": 0,
            "sect": "Moneyline", "outcome": "home", "to_price": 2.0,
            "nvp": 2.0, **overrides}


def event(**overrides):
    return {"source_updated_at": time.time(), "event_id": 123, "sport_id": 7, "home": "A", "away": "B",
            "starts": "2026-10-02T12:00:00Z", "event_type": "live",
            "periods": {"num_0": {"money_line": {"home": 2, "away": 4, "draw": 4}}},
            **overrides}


def response(payload=None, status=200, **headers):
    return SimpleNamespace(status=status, headers={"X-Data-Status": "fresh",
        "X-Data-Age-Ms": "0", "X-Data-Board": "live", **headers},
        json=AsyncMock(return_value={"events": [event()]} if payload is None else payload),
        release=Mock())


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.)
    feed = PinnoddsSSEClient(api_key="offline-test", snapshot_min_interval_seconds=0)
    feed.session = SimpleNamespace(get=AsyncMock(return_value=response()), close=AsyncMock())
    feed.running = feed.connected = True
    return feed


async def drain(client):
    while client.active_tasks:
        await asyncio.gather(*list(client.active_tasks))


def drop_pinnacle_latest_events(side="home", price=2.5, **overrides):
    return {
        "alerted": time.time(),
        "id": 1001,
        "sport_id": 3,
        "home": "Home team",
        "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "sect": "Moneyline",
        "outcome": side,
        "to_price": price,
        "outcome_count": 2,
        **overrides,
    }


def complete(**overrides):
    return {
        "source_updated_at": time.time(),
        "event_id": 1001,
        "sport_id": 3,
        "home": "Home team",
        "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "event_type": "live",
        "periods": {"num_0": {"money_line": {"home": 1.5, "away": 3.0}}},
        **overrides,
    }


async def feed(client, kind, **overrides):
    if kind == "raw":
        payload = [drop_pinnacle_latest_events(**overrides), drop_pinnacle_latest_events("away", 1.8, **overrides)]
    elif kind == "nvp":
        payload = drop_pinnacle_latest_events(nvp=4.0, **overrides)
        client._adapt_to_pipeline_messages(complete(**overrides))
    else:
        payload = complete(**overrides)
    await client._process_sse_data(json.dumps(payload))
