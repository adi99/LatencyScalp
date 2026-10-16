"""Volleyball in sport 10 "Other": told from handball by the live volleyball board
(Pro + SSE and Scale), and not monitored at all on the Stream plan."""

import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import config
import main
from src.pinnacle.health import PLANS, PinnoddsRestBudget
from src.pinnacle.sport_board import PinnoddsSportBoard, board_runs_on, resolve_other_sport
from src.pinnacle.sse import PinnoddsSSEClient
from tests.sportsmeld_fakes import Clock


class _Response:
    def __init__(self, status=200, payload=None, data_status="fresh"):
        self.status = status
        self._payload = payload if payload is not None else {"events": []}
        self.headers = {"X-Data-Status": data_status} if data_status else {}

    async def json(self, content_type=None):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _board(responses, *, plan="pro_sse", clock=None, **kwargs):
    clock = clock or Clock(now=1_800_000_000.0)
    session = SimpleNamespace(get=Mock(side_effect=list(responses)))
    board = PinnoddsSportBoard("https://pinnodds.example", "key",
                               PinnoddsRestBudget(PLANS[plan], clock=clock),
                               clock=clock, session=session, **kwargs)
    return board, session, clock


def _events(*ids):
    return {"events": [{"event_id": event_id, "sport_id": 14} for event_id in ids]}


# --- the board -----------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_refresh_reads_the_live_volleyball_board_with_the_key():
    board, session, _ = _board([_Response(payload=_events(111, "222"))])
    assert await board.refresh()
    assert board.contains(111) and board.contains("222") and not board.contains(333)
    url = session.get.call_args.args[0]
    assert url == "https://pinnodds.example/kit/v1/markets"
    assert session.get.call_args.kwargs["params"] == {"sport_id": 14, "event_type": "live"}
    assert session.get.call_args.kwargs["headers"]["x-api-key"] == "key"
    assert board.status()["events_known"] == 2 and board.stats["refreshes"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    _Response(data_status="stale"),     # withheld board: the ordinary empty shape
    _Response(data_status="unknown"),
    _Response(data_status=None),
    _Response(status=429),
    _Response(payload={"events": "bad"}),
])
async def test_a_withheld_or_failed_refresh_keeps_known_events(response):
    board, _, _ = _board([_Response(payload=_events(111)), response])
    assert await board.refresh()
    assert not await board.refresh()
    assert board.contains(111)


@pytest.mark.asyncio
async def test_specials_and_malformed_rows_are_not_volleyball_games():
    board, _, _ = _board([_Response(payload={"events": [
        {"event_id": 1, "special": "Total Points"}, {"event_id": 2, "special_category": "Props"},
        {"event_id": True}, "junk", {"id": 3},
    ]})])
    await board.refresh()
    assert not board.contains(1) and not board.contains(2) and not board.contains(True)
    assert board.contains(3)


@pytest.mark.asyncio
async def test_events_are_forgotten_after_the_retention_window():
    board, _, clock = _board([_Response(payload=_events(111)), _Response(payload=_events())],
                             retention_seconds=100)
    await board.refresh()
    clock.advance(50)
    await board.refresh()  # gone from the board, still within retention
    assert board.contains(111)
    clock.advance(51)
    assert not board.contains(111)


@pytest.mark.asyncio
async def test_refresh_respects_the_rest_budget():
    clock = Clock(now=1_800_000_000.0)
    board, session, _ = _board([_Response(payload=_events(1)) for _ in range(12)], clock=clock)
    results = [await board.refresh() for _ in range(12)]
    assert results.count(True) == 9  # 10/s on Pro + SSE, 1 kept for /health
    assert board.stats["skipped_budget"] == 3 and session.get.call_count == 9


@pytest.mark.asyncio
async def test_an_unknown_event_wakes_an_early_refresh_no_closer_than_the_gap(monkeypatch):
    clock = Clock(now=1_800_000_000.0)
    board, session, _ = _board([_Response(payload=_events()), _Response(payload=_events(555))],
                               clock=clock, refresh_seconds=3600, min_refresh_gap_seconds=10)
    sleeps = []
    real_sleep = asyncio.sleep

    async def sleep(seconds):
        sleeps.append(seconds)
        clock.advance(seconds)
        await real_sleep(0)

    monkeypatch.setattr("src.pinnacle.sport_board.asyncio.sleep", sleep)
    task = asyncio.create_task(board.run())
    await real_sleep(0)
    assert session.get.call_count == 1 and not board.contains(555)
    clock.advance(4)
    assert resolve_other_sport(10, 555, board) == 10  # unknown: not volleyball yet
    for _ in range(5):
        await real_sleep(0)
    assert sleeps == [6]  # 4 s since the last refresh; waits out the 10 s gap
    assert session.get.call_count == 2 and board.contains(555)
    assert resolve_other_sport(10, 555, board) == 14
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_only_other_events_on_the_board_become_volleyball():
    board = SimpleNamespace(sport_id=14, contains=lambda event_id: str(event_id) == "7",
                            note_unknown=Mock())
    assert resolve_other_sport(10, 7, board) == 14
    assert resolve_other_sport(3, 7, board) == 3        # not "Other": unchanged
    assert resolve_other_sport(10, None, board) == 10
    assert resolve_other_sport(10, 7, None) == 10        # no board (Stream plan)
    assert resolve_other_sport(10, 8, board) == 10
    board.note_unknown.assert_called_once_with(8)


@pytest.mark.parametrize("plan,runs", [("stream", True), ("pro_sse", True), ("scale", True), ("trial", False)])
def test_board_runs_on_every_streaming_plan(plan, runs):
    assert board_runs_on(plan) is runs


@pytest.mark.asyncio
async def test_the_board_learns_each_events_outcome_count():
    payload = {"events": [
        {"event_id": 1, "periods": {"num_0": {"money_line": {"home": 1.9, "away": 2.0}}}},
        {"event_id": 2, "periods": {"num_0": {"money_line": {"home": 2.4, "away": 3.1, "draw": 3.3}}}},
        {"event_id": 3, "periods": {"num_0": {"money_line": {"home": 1.9}}}},
        {"event_id": 4, "periods": {}},
    ]}
    board, _, _ = _board([_Response(payload=payload)], plan="stream")
    board.note_unknown = Mock()
    assert await board.refresh()
    assert board.outcome_count(1) == 2 and board.outcome_count("2") == 3
    assert board.outcome_count(3) is None and board.outcome_count(4) is None
    assert board.outcome_count(5) is None
    assert [call.args[0] for call in board.note_unknown.call_args_list] == ["3", "4", "5"]


@pytest.mark.asyncio
async def test_a_429_from_the_board_blocks_the_shared_budget():
    class Limited(_Response):
        def __init__(self):
            super().__init__(status=429, payload={"error": "rate_limited", "retry_after_ms": 20000})

    board, _, _ = _board([Limited()], plan="stream")
    assert not await board.refresh()
    assert board._budget.blocked_for == pytest.approx(20) and not board._budget.try_acquire()


@pytest.mark.asyncio
async def test_an_on_demand_board_refreshes_only_when_woken(monkeypatch):
    board, session, clock = _board([_Response(payload=_events(1)), _Response(payload=_events(1, 2))],
                                   plan="stream", refresh_seconds=None, min_refresh_gap_seconds=0)
    task = asyncio.create_task(board.run())
    await asyncio.sleep(0.05)
    assert session.get.call_count == 1  # startup only: no schedule
    board.note_unknown(2)
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert session.get.call_count == 2 and board.contains(2)


# --- the stream ------------------------------------------------------------------------------


def _drop(event_id, outcome, price):
    return (f'[{{"id": {event_id}, "sport_id": 10, "sport": "Other", "league": "Italy - Superlega", '
            f'"home": "Perugia", "away": "Trento", "age_s": 0, "starts": 1777624200, '
            f'"sect": "Moneyline", "period": 0, "outcome": "{outcome}", "to_price": {price}}}]')


@pytest.mark.asyncio
@pytest.mark.parametrize("on_board,dispatched", [(True, True), (False, False)])
async def test_other_alerts_are_volleyball_only_when_the_board_lists_the_event(on_board, dispatched):
    board = SimpleNamespace(sport_id=14, contains=lambda event_id: on_board, note_unknown=Mock())
    client = PinnoddsSSEClient(sse_url="https://test.example.com/odds-drop", api_key="k",
                               sport_board=board)
    calls = []

    async def callback(data):
        calls.append(data)

    await client.subscribe(["volleyball"])
    client.on_odds_update(callback)
    await client._process_sse_data(_drop(4242, "Home", 1.8))
    await client._process_sse_data(_drop(4242, "Away", 2.1))
    await asyncio.gather(*client.active_tasks)

    if dispatched:
        assert len(calls) == 1 and calls[0]["sport_id"] == 14 and calls[0]["id"] == "4242"
        board.note_unknown.assert_not_called()
    else:
        assert calls == [] and client.filtered_sport_count == 2
        board.note_unknown.assert_called_with(4242)


@pytest.mark.asyncio
async def test_without_a_board_other_alerts_are_never_volleyball():
    client = PinnoddsSSEClient(sse_url="https://test.example.com/odds-drop", api_key="k")
    await client.subscribe(["volleyball"])
    await client._process_sse_data(_drop(4242, "Home", 1.8))
    await client._process_sse_data(_drop(4242, "Away", 2.1))
    assert client.filtered_sport_count == 2


# --- configuration -----------------------------------------------------------------------------


def _config(plan, sports, requested=None, refresh=60.0):
    return type("TestConfig", (config.Config,), {
        "PINNODDS_PLAN": plan, "SPORTS_TO_MONITOR": sports,
        "PINNODDS_REST_VERIFICATION_REQUESTED": requested,
        "PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS": refresh,
    })


def test_stream_plan_keeps_volleyball():
    sports = ["soccer", "volleyball", "14", "KXVOLLEYBALLMATCH", "tennis"]
    assert _config("stream", sports).pinnodds_sports_to_monitor() == (sports, [])


def test_unknown_sport_names_are_kept_for_validation_to_report():
    # Not volleyball as far as the plan filter can tell; Config.validate() rejects the name.
    assert _config("stream", ["soccer", "not-a-sport"]).pinnodds_sports_to_monitor() == (
        ["soccer", "not-a-sport"], [])


@pytest.mark.parametrize("plan", ["pro_sse", "scale"])
def test_board_plans_keep_volleyball(plan):
    sports = ["soccer", "volleyball"]
    assert _config(plan, sports).pinnodds_sports_to_monitor() == (sports, [])


def test_validation_rejects_stream_plan_settings_it_cannot_serve():
    errors = _config("stream", ["volleyball"], requested="true", refresh=0).validate()
    assert not any(error.startswith("SPORTS_TO_MONITOR has only volleyball") for error in errors)
    assert any(error.startswith("PINNODDS_REST_VERIFICATION_ENABLED=true is not available")
               for error in errors)
    assert "PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS must be finite and positive" in errors
    ok = _config("pro_sse", ["volleyball"], requested="true").validate()
    assert not any("volleyball" in error or "REST_VERIFICATION" in error for error in ok)


# --- the engine --------------------------------------------------------------------------------


@pytest.fixture
def engine(monkeypatch):
    from tests.test_main_initialization import _replace_components
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    monkeypatch.setattr(main.Config, "SPORTS_TO_MONITOR", ["soccer", "volleyball"])
    return monkeypatch


def test_board_plans_build_the_board_and_hand_it_to_the_stream(engine):
    engine.setattr(main.Config, "PINNODDS_PLAN", "scale")
    bot = main.LatencyBot()
    assert isinstance(bot.pinnodds_sport_board, PinnoddsSportBoard)
    assert bot.pinnodds_sports == ["soccer", "volleyball"]
    assert main.PinnoddsSSEClient.call_args.kwargs["sport_board"] is bot.pinnodds_sport_board


def test_stream_plan_shares_one_on_demand_volleyball_board(engine):
    engine.setattr(main.Config, "PINNODDS_PLAN", "stream")
    engine.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)
    bot = main.LatencyBot()
    board = bot.pinnodds_sport_board
    assert isinstance(board, PinnoddsSportBoard) and board.refresh_seconds is None
    assert bot.pinnodds_sports == ["soccer", "volleyball"]
    # The same board resolves sport 10 and supplies volleyball's outcome counts.
    assert bot.pinnodds_structure_boards == {14: board} and bot.pinnodds_boards == [board]
    assert main.PinnoddsSSEClient.call_args.kwargs["sport_board"] is board


def test_no_board_when_volleyball_is_not_monitored(engine):
    engine.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
    engine.setattr(main.Config, "SPORTS_TO_MONITOR", ["soccer"])
    assert main.LatencyBot().pinnodds_sport_board is None
