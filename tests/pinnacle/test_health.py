"""Pinnodds staleness and shadow polling."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from scripts.shadow_polling_run import RequestBudget, adapt_drop
from src.pinnacle import health as health_module
from src.pinnacle.health import PLANS, PinnoddsHealthMonitor, PinnoddsRestBudget
from src.pinnacle.sse import PinnoddsSSEClient
from tests.sportsmeld_fakes import Clock


HEALTHY = {"status": "healthy", "degraded_reason": None, "live_write_age_ms": 546, "source": "ws",
           "events_in_store": 145}


# --- the /health verdict -------------------------------------------------------------------


def fast_budget():
    """A plan that checks /health every few seconds, so the 30 s lifetime applies."""
    return PinnoddsRestBudget(PLANS["pro_sse"], clock=Clock(now=1_800_000_000.0))


def monitor(**kwargs):
    clock = Clock()
    silence = {"value": None}
    budget = kwargs.pop("budget", PinnoddsRestBudget(PLANS["stream"], clock=Clock(now=1_800_000_000.0)))
    kwargs.setdefault("session", SimpleNamespace(get=Mock(side_effect=AssertionError("unexpected request"))))
    mon = PinnoddsHealthMonitor(
        base_url="https://pinnodds.example/", api_key="key", budget=budget, max_write_age_seconds=15,
        data_silence_seconds=lambda: silence["value"], silence_threshold_seconds=180, clock=clock,
        tick_seconds=0, **kwargs,
    )
    return mon, clock, silence


class FakeResponse:
    def __init__(self, status, body):
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


def _lifecycle_bot():
    from tests.main.orchestration_helpers import _bot

    bot = _bot()
    bot.pinnodds_health = Mock(start=AsyncMock(), stop=AsyncMock())
    # The live boards (volleyball, and Stream's structure boards) follow the same lifecycle.
    bot.pinnodds_sport_board = Mock(start=AsyncMock(), stop=AsyncMock())
    bot.pinnodds_boards = [bot.pinnodds_sport_board, Mock(start=AsyncMock(), stop=AsyncMock())]
    bot.load_kalshi_markets = AsyncMock()
    for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop", "_restore_exit_monitor_state"):
        setattr(bot, name, AsyncMock())
    return bot


# --- plan-aware evidence lifetime -----------------------------------------------------------


SLOW_PLAN = health_module.PinnoddsPlan(
    "Slow", None, 20, 100, 100, health_reserve={"minute": 2, "hour": 50, "day": 50},
    check_interval_seconds=3600.0, min_check_gap_seconds=900.0, min_evidence_ttl_seconds=3600.0 + 120.0)


class TestPinnoddsHealth:
    """Pinnodds staleness per https://pinnodds.com/docs#staleness: /health alongside the drop
stream, within the plan's REST budget."""

    # --- the plan's REST budget -------------------------------------------------------------


    def test_stream_plan_keeps_full_minute_budget_for_boards(self):
        clock = Clock(now=1_800_000_000.0)  # start of a UTC minute
        budget = PinnoddsRestBudget(PLANS["stream"], clock=clock)
        assert PLANS["stream"].rest_boards_only and PLANS["stream"].health_reserve == {}
        assert sum(budget.try_acquire() for _ in range(21)) == 20
        assert budget.used() == {"minute": 20, "hour": 20, "day": 20}
        assert budget.denied == 1

    def test_stream_plan_day_budget_is_available_to_boards(self):
        clock = Clock(now=1_800_000_000.0)
        budget = PinnoddsRestBudget(PLANS["stream"], clock=clock)
        allowed = 0
        for _ in range(200):
            clock.advance(61)  # a new minute each time; the hour and day fill up
            allowed += budget.try_acquire()
        assert allowed == 100

    @pytest.mark.parametrize("plan", ["pro_sse", "scale"])
    def test_per_second_plans_use_health_and_backfill(self, plan):
        assert not PLANS[plan].rest_boards_only and PLANS[plan].health_reserve == {"second": 1}

    def test_a_429_stops_every_request_until_the_server_says(self):
        clock = Clock(now=1_800_000_000.0)
        budget = PinnoddsRestBudget(PLANS["pro_sse"], clock=clock)
        budget.note_rate_limited(41.052)
        assert not budget.try_acquire() and not budget.try_acquire(health=True)
        assert budget.blocked_for == pytest.approx(41.052) and budget.rate_limited == 1
        clock.advance(41.1)
        assert budget.try_acquire() and budget.blocked_for == 0
        budget.note_rate_limited(10)
        budget.note_rate_limited(5)  # a shorter wait never shortens the block
        assert budget.blocked_for == pytest.approx(10)

    @pytest.mark.parametrize("headers, body, expected", [
        ({"Retry-After": "30"}, {"retry_after_ms": 41052}, 30.0),
        ({}, {"error": "rate_limited", "window": "minute", "limit": 20, "retry_after_ms": 41052}, 41.052),
        ({"Retry-After": "soon"}, None, 60.0),
        ({}, {"retry_after_ms": "x"}, 60.0),
    ])
    def test_retry_after_reads_the_header_then_the_body(self, headers, body, expected):
        assert health_module.retry_after_seconds(headers, body) == pytest.approx(expected)

    @pytest.mark.asyncio
    async def test_a_429_from_health_blocks_the_budget(self):
        class Response:
            status = 429
            headers = {}

            async def json(self, content_type=None):
                return {"error": "rate_limited", "retry_after_ms": 30000}

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        budget = fast_budget()
        mon, _, _ = monitor(budget=budget, session=SimpleNamespace(get=Mock(return_value=Response())))
        await mon.check()
        assert budget.blocked_for == pytest.approx(30) and not budget.try_acquire()
        assert mon.state == "unknown"

    def test_windows_reset_on_their_boundaries(self):
        clock = Clock(now=1_800_000_000.0)
        budget = PinnoddsRestBudget(PLANS["pro_sse"], clock=clock)
        assert sum(budget.try_acquire() for _ in range(12)) == 9  # 10/s, 1 kept for /health
        assert budget.try_acquire(health=True)
        clock.advance(1)
        assert budget.try_acquire() and budget.used() == {"second": 1}

    @pytest.mark.parametrize("health,reason", [
        (HEALTHY, None),
        ({**HEALTHY, "status": "degraded", "degraded_reason": "no live write for 900s"}, "no live write for 900s"),
        ({**HEALTHY, "status": "degraded", "degraded_reason": None}, "no reason given"),
        ({**HEALTHY, "source": "rest"}, "not the WebSocket upstream"),
        ({**HEALTHY, "source": "none"}, "not the WebSocket upstream"),
        ({**HEALTHY, "live_write_age_ms": 15_001}, "no live write for 15.0s"),
        ({**HEALTHY, "live_write_age_ms": None}, "live_write_age_ms missing"),
        ({**HEALTHY, "live_write_age_ms": -1}, "live_write_age_ms invalid"),
        ({**HEALTHY, "live_write_age_ms": "nan"}, "live_write_age_ms invalid"),
        ({}, "status None"),
    ])
    def test_health_verdicts(self, health, reason):
        mon, _, _ = monitor()
        mon._apply(health)
        if reason is None:
            assert not mon.degraded and mon.degraded_reason is None
        else:
            assert mon.degraded and reason in mon.degraded_reason

    def test_degraded_until_a_healthy_answer_and_status_reports_it(self):
        mon, _, silence = monitor()
        mon._apply({**HEALTHY, "source": "rest"})
        assert mon.degraded
        mon._apply(HEALTHY)
        assert not mon.degraded
        silence["value"] = 12.0
        status = mon.status()
        assert status["degraded"] is False and status["last_health"]["source"] == "ws"
        assert status["data_silence_seconds"] == 12.0 and status["plan"] == "Stream"
        assert status["seconds_since_check"] is None and status["degraded_checks"] == 1

    # --- when /health is asked ------------------------------------------------------------------


    def test_checks_at_start_on_schedule_on_silence_and_while_degraded(self):
        mon, clock, silence = monitor(evidence_ttl_seconds=7200)
        assert mon._due()  # startup
        mon._apply(HEALTHY)
        mon._last_check = clock()
        clock.advance(899)
        silence["value"] = 1000.0
        assert not mon._due()  # never sooner than 15 minutes on Stream
        clock.advance(1)
        assert mon._due()  # the stream has been silent past 180 s
        silence["value"] = 10.0
        assert not mon._due()  # data is flowing: wait for the schedule
        mon.degraded_reason = "x"
        assert mon._due()  # degraded: recheck at the minimum gap
        mon.degraded_reason = None
        clock.advance(2700)
        assert mon._due()  # hourly schedule

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', ['http', 'budget'])
    async def test_failed_or_skipped_attempts_never_renew_health_evidence(self, failure):
        mon, clock, _ = monitor(session=SimpleNamespace(get=Mock(return_value=FakeResponse(503, {}))),
                                budget=fast_budget())
        assert mon.state == 'unknown' and mon.degraded
        mon._apply(HEALTHY)
        succeeded = mon.status()['last_successful_monotonic']
        clock.advance(29)
        if failure == 'budget':
            mon._budget.try_acquire = Mock(return_value=False)
        await mon.check()
        assert mon.state == 'healthy'
        assert mon.status()['last_successful_monotonic'] == succeeded
        assert mon.status()['last_attempted_monotonic'] == clock()
        clock.advance(1)
        assert mon.state == 'expired' and mon.degraded
        assert mon.reason == 'Pinnodds health evidence expired'
        mon._apply(HEALTHY)
        assert mon.state == 'healthy' and not mon.degraded

    @pytest.mark.asyncio
    @pytest.mark.parametrize('state', ['unknown', 'expired', 'degraded'])
    async def test_unusable_health_blocks_queued_buys_without_stopping_exit_monitor(self, state):
        from tests.main.orchestration_helpers import _bot
        bot = _bot()
        mon, clock, _ = monitor(budget=fast_budget())
        if state != 'unknown':
            mon._apply(HEALTHY if state == 'expired' else {**HEALTHY, 'source': 'rest'})
        if state == 'expired':
            clock.advance(30)
        bot.pinnodds_health = mon
        exits = bot.exit_monitor
        assert await bot._validate_queued_entry({'ticker': 'X', 'side': 'yes'}) == 'pinnodds_upstream_degraded'
        assert bot.exit_monitor is exits

    @pytest.mark.asyncio
    async def test_expired_health_does_not_validate_or_block_position_reducing_sells(self):
        from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _executor
        from tests.main.orchestration_helpers import _bot
        executor = await _executor()
        bot = _bot()
        mon, clock, _ = monitor()
        mon._apply(HEALTHY)
        clock.advance(30)
        bot.pinnodds_health = mon
        executor.entry_validator = AsyncMock(side_effect=bot._validate_queued_entry)
        try:
            assert await executor._entry_submission_reason({'action': 'sell', 'side': 'yes'}) is None
            executor.entry_validator.assert_not_awaited()
        finally:
            await executor.ledger.close()

    @pytest.mark.parametrize('ttl', [0, -1, float('nan'), float('inf')])
    def test_invalid_health_evidence_ttl(self, ttl):
        with pytest.raises(ValueError, match='TTL'):
            monitor(evidence_ttl_seconds=ttl)

    def test_wall_clock_corrections_do_not_extend_health_evidence(self):
        wall = Clock(now=1000)
        mon, clock, _ = monitor(wall_clock=wall, budget=fast_budget())
        mon._apply(HEALTHY)
        wall.advance(-500)
        clock.advance(30)
        assert mon.state == 'expired'
        assert mon.status()['last_successful_at'] == 1000
        assert mon.status()['seconds_since_success'] == 30

    @pytest.mark.asyncio
    async def test_check_reads_health_with_the_key_and_applies_it(self):
        session = SimpleNamespace(get=Mock(return_value=FakeResponse(200, {**HEALTHY, "source": "rest"})))
        mon, _, _ = monitor(session=session)
        await mon.check()
        url = session.get.call_args.args[0]
        assert url == "https://pinnodds.example/health"
        assert session.get.call_args.kwargs["headers"] == {"x-api-key": "key"}
        assert mon.degraded and mon.stats["checks"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("response", [FakeResponse(429, {}), FakeResponse(200, ValueError("bad json"))])
    async def test_no_answer_keeps_the_previous_state(self, response):
        mon, _, _ = monitor(session=SimpleNamespace(get=Mock(return_value=response)))
        mon._apply({**HEALTHY, "status": "degraded"})
        await mon.check()
        assert mon.degraded and mon.stats["failures"] == 1

    @pytest.mark.asyncio
    async def test_a_non_object_answer_counts_as_degraded(self):
        mon, _, _ = monitor(session=SimpleNamespace(get=Mock(return_value=FakeResponse(200, ["?"]))))
        await mon.check()
        assert mon.degraded

    @pytest.mark.asyncio
    async def test_no_budget_left_skips_the_check_without_a_request(self):
        budget = PinnoddsRestBudget(PLANS["stream"], clock=Clock(now=1_800_000_000.0))
        while budget.try_acquire(health=True):
            pass
        mon, _, _ = monitor(budget=budget)  # the session raises if called
        await mon.check()
        assert mon.stats["skipped_budget"] == 1 and mon.stats["checks"] == 0

    @pytest.mark.asyncio
    async def test_runs_in_the_background_and_closes_its_own_session(self, monkeypatch):
        created = []

        class Session:
            def __init__(self):
                created.append(self)
                self.closed = False

            def get(self, *args, **kwargs):
                return FakeResponse(200, HEALTHY)

            async def close(self):
                self.closed = True

        monkeypatch.setattr(health_module.aiohttp, "ClientSession", Session)
        mon, _, _ = monitor(session=None)
        mon._owns_session = True
        await mon.start()
        await mon.start()
        for _ in range(50):
            await asyncio.sleep(0)
            if mon.stats["checks"]:
                break
        await mon.stop()
        assert mon.stats["checks"] == 1 and created and created[0].closed
        await mon.stop()  # idempotent

    @pytest.mark.asyncio
    async def test_an_unexpected_error_does_not_stop_the_loop(self, monkeypatch):
        mon, _, _ = monitor()
        calls = []

        async def flaky():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("bug")

        mon.check = flaky
        mon._due = lambda: True
        await mon.start()
        for _ in range(50):
            await asyncio.sleep(0)
            if len(calls) >= 2:
                break
        await mon.stop()
        assert len(calls) >= 2

    # --- the drop stream: data frames versus keep-alives -------------------------------------


    @pytest.mark.asyncio
    async def test_keep_alives_and_control_frames_are_not_data(self):
        client = PinnoddsSSEClient(api_key="k")
        assert client.data_silence_seconds() is None
        await client._process_sse_data('{"type": "ping"}')
        assert client.last_message_at is not None and client.last_data_at is None
        await client._process_sse_data('[]')
        assert client.last_data_at is not None and client.data_silence_seconds() >= 0
        assert client.get_stats()["last_data_at"] == client.last_data_at

    @pytest.mark.asyncio
    async def test_snapshots_are_not_requested_past_the_plan_budget(self):
        budget = Mock(try_acquire=Mock(return_value=False))
        client = PinnoddsSSEClient(api_key="k", rest_budget=budget)
        client.session = SimpleNamespace(get=AsyncMock(side_effect=AssertionError("no request expected")))
        assert await client._fetch_moneyline_snapshot("1", verification=True) is None
        assert client.rest_budget_denials == 1 and client.snapshot_requests == 0

    # --- engine wiring ------------------------------------------------------------------------


    def test_the_engine_checks_health_except_when_replaying(self, monkeypatch):
        from tests.main.startup_helpers import _replace_components

        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
        monkeypatch.setattr(main.Config, "PINNODDS_SSE_URL", "https://pinnodds.com/odds-drop")
        bot = main.LatencyBot()
        assert isinstance(bot.pinnodds_health, PinnoddsHealthMonitor)
        assert bot.pinnodds_health._url == "https://pinnodds.com/health"
        assert bot.pinnodds_rest_budget.plan is PLANS["pro_sse"]
        kwargs = main.PinnoddsSSEClient.call_args.kwargs
        assert kwargs["rest_budget"] is bot.pinnodds_rest_budget and kwargs["backfill_enabled"] is True

        monkeypatch.setattr(main.Config, "OPERATING_MODE", "replay")
        assert main.LatencyBot().pinnodds_health is None

    def test_the_stream_plan_uses_boards_without_health_checks(self, monkeypatch):
        from tests.main.startup_helpers import _replace_components

        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "stream")
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)
        monkeypatch.setattr(main.Config, "SPORTS_TO_MONITOR", ["soccer", "tennis", "basketball"])
        bot = main.LatencyBot()
        assert bot.pinnodds_health is None
        kwargs = main.PinnoddsSSEClient.call_args.kwargs
        assert kwargs["backfill_enabled"] is False
        assert kwargs["rest_snapshots_enabled"] is False and kwargs["rest_snapshot_sport_ids"] == []
        # Soccer drops carry their own three-way price; the others get a live board.
        assert sorted(bot.pinnodds_structure_boards) == [2, 3]
        board = bot.pinnodds_structure_boards[2]
        assert board.refresh_seconds is None and board._budget is bot.pinnodds_rest_budget
        assert board.min_refresh_gap_seconds == main.Config.PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS
        assert set(map(id, bot.pinnodds_boards)) == set(map(id, bot.pinnodds_structure_boards.values()))

    def test_outcome_counts_come_from_betfair_then_the_live_board(self, monkeypatch):
        from tests.main.orchestration_helpers import _bot

        bot = _bot()
        bot._betfair_outcome_count = Mock(return_value=None)
        board = SimpleNamespace(outcome_count=Mock(return_value=2))
        bot.pinnodds_structure_boards = {2: board}
        assert bot._event_outcome_count({"sport_id": 2, "id": "77"}) == 2
        board.outcome_count.assert_called_once_with("77")
        assert bot._event_outcome_count({"sport_id": 3, "id": "78"}) is None
        bot._betfair_outcome_count = Mock(return_value=3)
        assert bot._event_outcome_count({"sport_id": 2, "id": "79"}) == 3

    @pytest.mark.asyncio
    async def test_entries_are_blocked_while_the_upstream_is_degraded(self):
        from tests.main.orchestration_helpers import _bot

        bot = _bot()
        bot.pinnodds_health = SimpleNamespace(degraded=True)
        queued = {"ticker": "HOME", "side": "yes", "execution_context": {"pinnacle_event_id": "e"}}
        assert await bot._validate_queued_entry(queued) == "pinnodds_upstream_degraded"

    @pytest.mark.asyncio
    async def test_status_reports_and_alerts_on_upstream_health(self, monkeypatch):
        from tests.main.orchestration_helpers import _bot

        bot = _bot()
        monkeypatch.setattr(main.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**12))
        report = {"degraded": True, "reason": "live source 'rest', not the WebSocket upstream"}
        bot.pinnodds_health = SimpleNamespace(status=Mock(return_value=report))
        status = await bot._control_plane_status()
        assert status["feeds"]["pinnodds_health"] == report
        assert not status['ready']
        assert 'pinnodds_health_degraded' in status['not_ready_reasons']
        assert any(alert["code"] == "pinnodds_upstream_degraded" for alert in status["alerts"])

    @pytest.mark.asyncio
    async def test_run_starts_and_shutdown_stops_the_health_monitor(self, monkeypatch):
        bot = _lifecycle_bot()
        bot.pinnodds_feed.run = AsyncMock()
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "writer")
        await bot.run()
        bot.pinnodds_feed.run.assert_awaited_once()
        bot.pinnodds_health.start.assert_awaited_once()
        bot.pinnodds_health.stop.assert_awaited_once()
        for board in bot.pinnodds_boards:
            board.start.assert_awaited_once()
            board.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget(self, monkeypatch):
        # Pinnodds keeps one drop stream per key: a standby on the writer's key
        # would evict the writer's stream.
        bot = _lifecycle_bot()
        bot.pinnodds_feed.run = AsyncMock()
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        original_wait = bot._wait_for_shutdown
        bot._wait_for_shutdown = lambda: original_wait(poll_seconds=0.01)
        task = asyncio.create_task(bot.run())
        await asyncio.sleep(0.05)
        assert not task.done()  # it keeps monitoring until asked to stop
        bot._shutdown_requested = True
        await asyncio.wait_for(task, timeout=5)
        bot.pinnodds_feed.run.assert_not_awaited()
        bot.pinnodds_health.start.assert_not_awaited()
        for board in bot.pinnodds_boards:
            board.start.assert_not_awaited()

    def test_a_slow_plan_trusts_a_healthy_answer_until_the_next_scheduled_check(self):
        # /health about once an hour: no current plan does this, but the lifetime rule stands.
        mon, clock, silence = monitor(budget=PinnoddsRestBudget(SLOW_PLAN, clock=Clock(now=1_800_000_000.0)))
        assert mon.evidence_ttl_seconds == 3720 and mon.configured_evidence_ttl_seconds == 30
        silence["value"] = 1.0  # odds are flowing
        healthy = 0
        for _ in range(3600):
            if mon._due():
                mon._last_check = clock()
                mon._apply(HEALTHY)
            healthy += mon.state == "healthy"
            clock.advance(1)
        assert healthy == 3600  # before: about 120 seconds an hour
        assert mon.status()["evidence_ttl_seconds"] == 3720

    def test_slow_plan_answers_still_expire_when_the_next_check_never_succeeds(self):
        mon, clock, _ = monitor(budget=PinnoddsRestBudget(SLOW_PLAN, clock=Clock(now=1_800_000_000.0)))
        mon._apply(HEALTHY)
        clock.advance(3719)
        assert mon.state == "healthy"
        clock.advance(1)
        assert mon.state == "expired" and mon.degraded

    @pytest.mark.parametrize("plan", ["pro_sse", "scale"])
    def test_fast_plans_keep_the_configured_lifetime(self, plan):
        mon, _, _ = monitor(budget=PinnoddsRestBudget(PLANS[plan], clock=Clock(now=1_800_000_000.0)))
        assert mon.evidence_ttl_seconds == 30

    def test_a_longer_configured_lifetime_is_kept(self):
        mon, _, _ = monitor(evidence_ttl_seconds=7200)
        assert mon.evidence_ttl_seconds == 7200


class TestShadowPollingRun:
    def test_session_budget_covers_polls_snapshots_and_health(self):
        budget = RequestBudget(3, clock=lambda: 0)
        assert budget.try_acquire(category='mcp_drop_poll')
        assert budget.try_acquire()
        assert budget.try_acquire(health=True)
        assert not budget.try_acquire()
        assert budget.report()['categories'] == {'mcp_drop_poll': 1, 'snapshot_or_verification': 1, 'health': 1}
        assert budget.report()['remaining'] == 0

    def test_rolling_minute_reserves_a_health_request_and_recovers(self):
        now = [0]
        budget = RequestBudget(100, per_minute=4, clock=lambda: now[0])
        assert all(budget.try_acquire() for _ in range(3))
        assert not budget.try_acquire()
        assert budget.try_acquire(health=True)
        assert not budget.try_acquire(health=True)
        now[0] = 60.1
        assert budget.try_acquire(category='mcp_drop_poll')
        budget.note_rate_limited(10)
        now[0] = 80
        assert not budget.try_acquire()  # A bounded trial stops after a 429.

    def test_poll_adapter_preserves_age_and_does_not_invent_structure(self):
        row = {'event_id': 1, 'sport': 'Tennis', 'home': 'A', 'away': 'B', 'side': 'home',
               'from': 2, 'to': 1.9, 'age_s': 3, 'nvp': 2.1, 'is_live': True}
        item = adapt_drop(row, received_at=1000, request_seconds=.4)
        assert item['sport_id'] == 2
        assert item['age_s'] == 3.4 and item['received_at'] == 1000
        assert 'outcome_count' not in item and 'source_updated_at' not in item
        assert item['diagnostic_transport'] == 'mcp_poll'
        assert row['age_s'] == 3
        assert adapt_drop(dict(row, age_s=True), received_at=1000, request_seconds=.4) is None

    def test_budget_supports_the_production_health_status_interface(self):
        from src.pinnacle.health import PinnoddsHealthMonitor
        budget = RequestBudget(10, clock=lambda: 0)
        monitor = PinnoddsHealthMonitor(base_url='https://example.invalid', api_key='', budget=budget,
            max_write_age_seconds=5, data_silence_seconds=lambda: None)
        status = monitor.status()
        assert status['rest_denied'] == 0
        assert status['rest_blocked_seconds'] == 0
        assert status['rest_used']['cap'] == 10
