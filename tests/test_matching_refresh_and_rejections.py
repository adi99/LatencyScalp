"""Index rebuilds keep valid mappings; refused SportsMeld requests are isolated and retried."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import main
from src.matching.sportsmeld_client import SportsMeldError, SportsMeldRequestError
from src.matching.sportsmeld_matcher import MATCHED, NO_MATCH, PENDING
from tests.sportsmeld_fakes import build_index, mlb_game
from tests.test_sportsmeld_joint_resolver import (
    KALSHI_GAME,
    KALSHI_OTHER,
    OTHER,
    POLY_GAME,
    queue,
    setup,
)
from tests.test_sportsmeld_best_practices import event
from tests.test_sportsmeld_matcher import CHC_SD, make_matcher, normalized, resolve

NYY_BOS = "KXMLBGAME-26SEP302200NYYBOS"
BOSTON = normalized("2", home="Boston Red Sox", away="New York Yankees")


def two_games():
    return {"KXMLBGAME": mlb_game() + mlb_game(
        event=NYY_BOS, first="NYY", second="BOS", names=("New York Y", "Boston"),
    )}


def rebuild(index, markets):
    rebuilt = build_index(markets)
    index.market_metadata = rebuilt.market_metadata
    index.fixtures = rebuilt.fixtures


class RefusesEvent:
    """Wraps a fake: refuses any event request that carries the given Pinnacle id."""

    def __init__(self, client, event_id):
        self.client, self.event_id = client, event_id
        self.original = client.match_events

    async def __call__(self, sport, sources):
        if any(row["id"] == self.event_id for row in sources[0]["events"]):
            self.client.event_calls.append({"sport": sport, "sources": sources})
            raise SportsMeldRequestError("422", detail="invalid row", status=422)
        return await self.original(sport, sources)


# --- Rebuilds keep mappings that are still valid ---------------------------------


@pytest.mark.asyncio
async def test_a_rebuild_keeps_a_mapping_whose_markets_are_unchanged():
    matcher, client, index, _ = make_matcher()
    assert (await resolve(matcher))[0] == MATCHED
    calls = (len(client.event_calls), len(client.name_calls))

    rebuild(index, {"KXMLBGAME": mlb_game()})
    matcher.on_index_refreshed()

    state, resolution = matcher.lookup(normalized())
    assert state == MATCHED and resolution.event_ticker == CHC_SD
    assert (len(client.event_calls), len(client.name_calls)) == calls  # no SportsMeld calls
    assert matcher.get_stats()["mappings_kept_on_refresh"] == 1


@pytest.mark.asyncio
async def test_a_rebuild_listing_an_unrelated_game_keeps_the_mapping():
    matcher, _, index, _ = make_matcher()
    await resolve(matcher)

    rebuild(index, two_games())
    matcher.on_index_refreshed()

    assert matcher.lookup(normalized())[0] == MATCHED


@pytest.mark.asyncio
async def test_a_rebuild_that_delists_the_game_drops_the_mapping():
    matcher, _, index, _ = make_matcher(two_games())
    await resolve(matcher)

    rebuild(index, {"KXMLBGAME": two_games()["KXMLBGAME"][2:]})  # only NYY-BOS left
    matcher.on_index_refreshed()

    assert matcher.lookup(normalized())[0] == PENDING


@pytest.mark.asyncio
async def test_a_rebuild_that_changes_nothing_keeps_a_rejection_and_a_new_game_lifts_it():
    matcher, client, index, _ = make_matcher()
    await resolve(matcher, BOSTON)
    rebuild(index, {"KXMLBGAME": mlb_game()})
    matcher.on_index_refreshed()
    assert matcher.lookup(BOSTON)[0] == NO_MATCH

    rebuild(index, two_games())
    matcher.on_index_refreshed()
    assert matcher.lookup(BOSTON)[0] == PENDING
    await matcher.resolve_pending_once()
    assert matcher.lookup(BOSTON)[0] == MATCHED


@pytest.mark.asyncio
async def test_an_event_with_no_game_on_its_date_is_retried_once_one_is_listed():
    matcher, _, index, _ = make_matcher({"KXMLBGAME": []})
    state, _ = await resolve(matcher)
    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}

    rebuild(index, {"KXMLBGAME": mlb_game()})
    matcher.on_index_refreshed()

    assert matcher.lookup(normalized())[0] == PENDING
    await matcher.resolve_pending_once()
    assert matcher.lookup(normalized())[0] == MATCHED


# --- Refused requests -------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_refused_event_request_is_retried_after_the_cooldown_only():
    matcher, client, _, clock = make_matcher(request_error_retry_seconds=60)
    client.event_error = SportsMeldRequestError("422")
    assert (await resolve(matcher))[0] == NO_MATCH

    clock.advance(59)
    assert matcher.lookup(normalized())[0] == NO_MATCH

    client.event_error = None
    clock.advance(2)
    assert matcher.lookup(normalized())[0] == PENDING
    await matcher.resolve_pending_once()
    assert matcher.lookup(normalized())[0] == MATCHED


@pytest.mark.asyncio
async def test_a_refused_side_request_is_retried_after_the_cooldown():
    matcher, client, _, clock = make_matcher(request_error_retry_seconds=60)
    client.name_error = SportsMeldRequestError("bad")
    assert (await resolve(matcher))[0] == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"side_request_rejected": 1}

    client.name_error = None
    clock.advance(61)
    assert matcher.lookup(normalized())[0] == PENDING
    await matcher.resolve_pending_once()
    assert matcher.lookup(normalized())[0] == MATCHED


@pytest.mark.asyncio
async def test_a_wrong_answer_is_still_final_and_not_retried_by_time():
    matcher, client, _, clock = make_matcher()
    client.ambiguous_names = {"San Diego"}
    assert (await resolve(matcher))[0] == NO_MATCH
    clock.advance(24 * 3600)
    assert matcher.lookup(normalized())[0] == NO_MATCH


@pytest.mark.asyncio
async def test_one_refused_event_does_not_reject_the_others_sent_with_it():
    matcher, client, _, _ = make_matcher(two_games())
    client.match_events = RefusesEvent(client, "2")
    good = normalized()
    assert matcher.lookup(good)[0] == PENDING
    assert matcher.lookup(BOSTON)[0] == PENDING

    await matcher.resolve_pending_once()

    assert matcher.lookup(good)[0] == MATCHED
    assert matcher.lookup(BOSTON)[0] == NO_MATCH
    stats = matcher.get_stats()
    assert stats["rejections"] == {"request_rejected": 1}
    assert stats["request_splits"] == 1
    assert stats["consecutive_failures"] == 0


@pytest.mark.asyncio
async def test_an_outage_while_splitting_leaves_the_events_queued():
    matcher, client, _, _ = make_matcher(two_games())
    refuse = RefusesEvent(client, "2")
    outage = {"on": False}

    async def refuse_then_fail(sport, sources):
        if outage["on"]:
            raise SportsMeldError("down")
        outage["on"] = True
        return await refuse(sport, sources)

    client.match_events = refuse_then_fail
    matcher.lookup(normalized())
    matcher.lookup(BOSTON)

    await matcher.resolve_pending_once()

    assert matcher.is_pending(1) and matcher.is_pending(2)
    assert matcher.get_stats()["rejections"] == {}
    assert matcher.get_stats()["consecutive_failures"] == 1


@pytest.mark.asyncio
async def test_a_refusal_answered_for_an_old_index_is_ignored():
    matcher, client, _, _ = make_matcher(two_games())

    async def refresh_then_refuse(sport, sources):
        matcher.on_index_refreshed()
        raise SportsMeldRequestError("422")

    client.match_events = refresh_then_refuse
    matcher.lookup(normalized())
    matcher.lookup(BOSTON)
    await matcher.resolve_pending_once()

    assert matcher.is_pending(1) and matcher.is_pending(2)
    assert matcher.get_stats()["request_splits"] == 0


@pytest.mark.asyncio
async def test_a_refused_joint_request_is_isolated_per_venue():
    resolver, kalshi, poly, client = setup([KALSHI_GAME, KALSHI_OTHER], [POLY_GAME])
    original = client.match_events

    async def refuse_boston(sport, sources):
        if any(row["id"] == "2" for row in sources[0]["events"]):
            client.event_calls.append({"sport": sport, "sources": sources})
            raise SportsMeldRequestError("422", detail="invalid row", status=422)
        return await original(sport, sources)

    client.match_events = refuse_boston
    queue(kalshi, poly, events=(event(), OTHER))

    await resolver.resolve_pending_once()

    # The game sent alongside the refused row still matches on both venues.
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED
    assert kalshi.lookup(OTHER)[0] == NO_MATCH
    assert kalshi.get_stats()["rejections"] == {"request_rejected": 1}


# --- New Kalshi markets get their order books followed ------------------------------


def bot_with(subscribed, indexed):
    return SimpleNamespace(
        kalshi_client=SimpleNamespace(
            stream_ws=SimpleNamespace(subscribed_tickers=set(subscribed)),
            subscribe_orderbook=AsyncMock(),
        ),
        mapping_pipeline=SimpleNamespace(market_index=SimpleNamespace(
            market_metadata={ticker: {} for ticker in indexed},
        )),
    )


@pytest.mark.asyncio
async def test_markets_added_by_a_rebuild_are_subscribed_in_batches():
    new = [f"KX-{i}" for i in range(150)]
    bot = bot_with(["KX-OLD"], ["KX-OLD", *new])

    await main.LatencyBot._subscribe_new_orderbooks(bot)

    batches = [call.args[0] for call in bot.kalshi_client.subscribe_orderbook.await_args_list]
    assert batches == [new[:100], new[100:]]


@pytest.mark.asyncio
async def test_a_rebuild_with_no_new_markets_subscribes_nothing():
    bot = bot_with(["KX-OLD"], ["KX-OLD"])
    await main.LatencyBot._subscribe_new_orderbooks(bot)
    bot.kalshi_client.subscribe_orderbook.assert_not_awaited()


def test_the_bot_follows_new_markets_after_each_rebuild(monkeypatch):
    from tests.test_main_initialization import _replace_components

    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "KALSHI_MARKET_INDEX_REFRESH_SECONDS", 120.0)

    bot = main.LatencyBot()

    pipeline_config = main.MarketMappingPipeline.call_args.kwargs["config"]
    assert pipeline_config.index_refresh_seconds == 120.0
    assert bot.mapping_pipeline.on_index_rebuilt == bot._subscribe_new_orderbooks
