import asyncio
import importlib

import pytest

import config as config_module
from src.pinnacle.rest import PinnoddsRESTPoller


@pytest.fixture
def rest_poller():
    return PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="live",
        poll_seconds=60,
        daily_request_budget=5,
        budget_state_path=None,
    )


async def _drain_callbacks(poller: PinnoddsRESTPoller) -> None:
    if poller.active_tasks:
        await asyncio.gather(*poller.active_tasks)


@pytest.mark.asyncio
async def test_rest_event_payload_dispatches_pipeline_message(rest_poller):
    calls = []

    async def callback(data):
        calls.append(data)

    await rest_poller.subscribe(["NBA"])
    rest_poller.on_odds_update(callback)

    await rest_poller._process_rest_payload(
        {
            "sport_id": 3,
            "events": [
                {
                    "event_id": 1001,
                    "sport_id": 3,
                    "home": "Los Angeles Lakers",
                    "away": "Golden State Warriors",
                    "starts": "2026-05-20T01:00:00Z",
                    "event_type": "live",
                    "periods": {
                        "num_0": {
                            "money_line": {"home": 1.91, "away": 2.05}
                        }
                    },
                }
            ],
        }
    )
    await _drain_callbacks(rest_poller)

    assert len(calls) == 1
    assert calls[0]["id"] == "1001"
    assert calls[0]["sport_id"] == 3
    assert calls[0]["moneyline"] == {"home": -110, "away": 105}
    assert calls[0]["source"] == "pinnodds_rest_event"


@pytest.mark.asyncio
async def test_rest_drop_payload_uses_same_accumulation_as_sse():
    poller = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="drops",
        drops_mode="live",
        poll_seconds=60,
        daily_request_budget=5,
        budget_state_path=None,
    )
    calls = []

    async def callback(data):
        calls.append(data)

    await poller.subscribe(["NBA"])
    poller.on_odds_update(callback)

    await poller._process_rest_payload(
        {
            "drops": [
                {
                    "event_id": 2002,
                    "sport_id": 3,
                    "home": "Lakers",
                    "away": "Warriors",
                    "starts": 1777624200,
                    "market": "moneyline",
                    "side": "home",
                    "to": 1.91,
                    "is_live": True,
                }
            ]
        }
    )
    await _drain_callbacks(poller)
    assert calls == []

    await poller._process_rest_payload(
        {
            "drops": [
                {
                    "event_id": 2002,
                    "sport_id": 3,
                    "home": "Lakers",
                    "away": "Warriors",
                    "starts": 1777624200,
                    "market": "moneyline",
                    "side": "away",
                    "to": 2.05,
                    "is_live": True,
                }
            ]
        }
    )
    await _drain_callbacks(poller)

    assert len(calls) == 1
    assert calls[0]["id"] == "2002"
    assert calls[0]["moneyline"] == {"home": -110, "away": 105}
    assert calls[0]["source"] == "pinnodds_rest_drop"


@pytest.mark.asyncio
async def test_rest_live_mode_builds_markets_request(rest_poller):
    seen = []

    async def fake_request(endpoint, params):
        seen.append((endpoint, params))
        return {"events": []}

    rest_poller._request_json = fake_request
    await rest_poller.subscribe(["NBA"])

    await rest_poller._fetch_sport_payload(3)

    assert seen == [
        (
            "kit/v1/markets",
            {
                "sport_id": 3,
                "event_type": "live",
            },
        )
    ]


@pytest.mark.asyncio
async def test_rest_drops_mode_builds_drops_request():
    poller = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="drops",
        drops_mode="prematch",
        min_drop_pct=3.5,
        max_age_seconds=600,
        budget_state_path=None,
    )
    seen = []

    async def fake_request(endpoint, params):
        seen.append((endpoint, params))
        return {"drops": []}

    poller._request_json = fake_request

    await poller._fetch_sport_payload(5)

    assert seen == [
        (
            "api/drops",
            {
                "mode": "prematch",
                "sport_id": 5,
                "min_drop_pct": 3.5,
                "max_age_sec": 600,
                "markets": "moneyline",
                "periods": "0",
            },
        )
    ]


@pytest.mark.asyncio
async def test_live_mode_uses_since_cursor_after_first_payload(rest_poller):
    seen = []

    async def fake_request(endpoint, params):
        seen.append((endpoint, params))
        return {"sport_id": 2, "last": 141, "events": []}

    rest_poller._request_json = fake_request
    await rest_poller.subscribe(["TENNIS"])

    payload = await rest_poller._fetch_sport_payload(2)
    await rest_poller._process_rest_payload(payload)
    await rest_poller._fetch_sport_payload(2)

    assert seen == [
        (
            "kit/v1/markets",
            {
                "sport_id": 2,
                "event_type": "live",
            },
        ),
        (
            "kit/v1/markets",
            {
                "sport_id": 2,
                "event_type": "live",
                "since": 141,
            },
        ),
    ]
    assert rest_poller.get_stats()["last_by_sport"] == {2: 141}


@pytest.mark.asyncio
async def test_live_mode_can_disable_since_cursor():
    poller = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="live",
        use_since=False,
        budget_state_path=None,
    )
    poller._last_by_sport[2] = 141
    seen = []

    async def fake_request(endpoint, params):
        seen.append((endpoint, params))
        return {"sport_id": 2, "last": 142, "events": []}

    poller._request_json = fake_request

    await poller._fetch_sport_payload(2)

    assert seen == [
        (
            "kit/v1/markets",
            {
                "sport_id": 2,
                "event_type": "live",
            },
        )
    ]


@pytest.mark.asyncio
async def test_prematch_mode_uses_since_cursor():
    poller = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="prematch",
        budget_state_path=None,
    )
    seen = []

    async def fake_request(endpoint, params):
        seen.append((endpoint, params))
        return {"sport_id": 1, "last": 523864, "events": []}

    poller._request_json = fake_request

    payload = await poller._fetch_sport_payload(1)
    await poller._process_rest_payload(payload)
    await poller._fetch_sport_payload(1)

    assert seen == [
        ("kit/v1/prematch/fixtures", {"sport_id": 1}),
        ("kit/v1/prematch/fixtures", {"sport_id": 1, "since": 523864}),
    ]


@pytest.mark.asyncio
async def test_empty_success_payload_does_not_mark_odds_fresh(rest_poller):
    await rest_poller._process_rest_payload({"sport_id": 2, "last": 141, "events": []})

    assert rest_poller.last_odds_message_at is None
    assert rest_poller.last_message_at is None


@pytest.mark.asyncio
async def test_retry_after_is_honored(monkeypatch):
    poller = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="live",
        budget_state_path=None,
    )
    sleeps = []

    class FakeResponse:
        status = 429
        headers = {"Retry-After": "2"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def text(self):
            return '{"error": "rate_limited"}'

    class FakeSession:
        def get(self, *args, **kwargs):
            return FakeResponse()

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    poller.session = FakeSession()
    poller.running = True
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    assert await poller._request_json("kit/v1/markets", {"sport_id": 2}) is None
    assert sleeps == [2.0]
    assert poller.last_message_at is None
    assert poller.retry_after_until is not None


@pytest.mark.asyncio
async def test_budget_state_persists_across_instances(tmp_path):
    state_file = tmp_path / "budget.json"

    class FakeResponse:
        status = 200
        headers = {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            return {"sport_id": 2, "last": 1, "events": []}

    class FakeSession:
        def get(self, *args, **kwargs):
            return FakeResponse()

    first = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="live",
        budget_state_path=str(state_file),
    )
    first.session = FakeSession()
    await first._request_json("kit/v1/markets", {"sport_id": 2})

    second = PinnoddsRESTPoller(
        base_url="https://test.example.com",
        api_key="test_key",
        mode="live",
        budget_state_path=str(state_file),
    )

    assert second.request_count == 1


def test_invalid_rest_limit_is_reported_by_validate(monkeypatch):
    monkeypatch.setenv("PINNODDS_REST_LIMIT", "abc")
    reloaded = importlib.reload(config_module)

    errors = reloaded.Config.validate()

    assert any("PINNODDS_REST_LIMIT must be an integer" in error for error in errors)
    monkeypatch.delenv("PINNODDS_REST_LIMIT", raising=False)
    importlib.reload(config_module)
