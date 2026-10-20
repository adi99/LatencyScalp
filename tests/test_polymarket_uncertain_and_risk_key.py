"""Uncertain Polymarket submissions, and one risk event per game across venues."""

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import PolymarketTradingClient
from tests.test_main_orchestration import _bot
from tests.test_polymarket_trading_e2e import FakeGateway, market, trade

PM = "PM-t-mav"
ORDER = "0x" + "cd" * 32
OTHER = "0x" + "ef" * 32


def _client(**kwargs):
    index = PolymarketMarketIndex()
    game = parse_games([market()])[0]
    index.register(game, game.outcomes[0], event_ticker="PIN-1")
    now = [1_000_000.0]
    gateway = FakeGateway()
    trading = PolymarketTradingClient(gateway, index, clock=lambda: now[0], **kwargs)
    fills, updates, errors = [], [], []
    trading.on_fill(fills.append)
    trading.on_order_update(updates.append)
    trading.on_api_error(errors.append)
    return trading, gateway, now, fills, updates, errors


async def _timed_out_buy(trading, gateway, client_order_id="c1"):
    gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
    with pytest.raises(TimeoutError):
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id=client_order_id)


def _remote(order_id, now, **values):
    return {"id": order_id, "asset_id": "t-mav", "side": "BUY", "price": "0.48", "original_size": "10",
            "created_at": datetime.fromtimestamp(now, timezone.utc).isoformat(), **values}


def _stamped(row, epoch):
    return {**row, "matched_at": datetime.fromtimestamp(epoch, timezone.utc)}


@pytest.mark.asyncio
async def test_timed_out_submission_is_identified_and_linked_to_its_client_order_id():
    trading, gateway, now, fills, updates, _ = _client()
    await _timed_out_buy(trading, gateway)
    assert "c1" in trading.uncertain
    as_of = datetime.fromisoformat((await trading.get_user_data_timestamp())["as_of_time"]).timestamp()
    assert as_of < now[0]  # snapshot not authoritative while the order is unidentified

    # Its fill arrives on the stream before the order is known.
    trading.record_trade(_stamped(trade("t1", ORDER, size="10"), now[0] + 0.5))
    assert fills and "client_order_id" not in fills[0]["msg"]
    gateway.trades_list = [_stamped(trade("t1", ORDER, size="10"), now[0] + 0.5)]
    assert (await trading.get_fills())["fills"] == []  # held back until identified

    gateway.get_order = AsyncMock(return_value=_remote(ORDER, now[0], status="MATCHED", size_matched="10"))
    now[0] += 2
    await trading.poll_once()
    assert "c1" not in trading.uncertain and trading.orders[ORDER]["client_order_id"] == "c1"
    linked = [u["msg"] for u in updates if u["msg"]["order_id"] == ORDER]
    assert linked[0]["client_order_id"] == "c1"
    assert linked[-1]["status"] == "executed" and linked[-1]["fill_count_fp"] == "10.00"
    assert (await trading.get_fills())["fills"][0]["client_order_id"] == "c1"
    assert trading.stats["uncertain_orders_adopted"] == 1


@pytest.mark.asyncio
async def test_an_open_order_with_the_same_terms_is_identified():
    trading, gateway, now, _, updates, _ = _client()
    await _timed_out_buy(trading, gateway)
    gateway.open = [_remote(ORDER, now[0], status="LIVE", size_matched="0")]
    gateway.get_order = AsyncMock(return_value=_remote(ORDER, now[0], status="LIVE", size_matched="0"))
    await trading.poll_once()
    order = trading.orders[ORDER]
    assert not order["done"] and order["matched"] is None and updates[-1]["msg"]["client_order_id"] == "c1"


@pytest.mark.asyncio
@pytest.mark.parametrize("remote", [
    {"price": "0.47"},                     # different limit
    {"original_size": "9"},                # different size
    {"side": "SELL"},                      # different side
    {"created_at": "1970-01-01T00:00:00+00:00"},  # placed before the attempt
])
async def test_orders_with_other_terms_are_not_claimed(remote):
    trading, gateway, now, _, _, errors = _client(settlement_alert_seconds=30)
    await _timed_out_buy(trading, gateway)
    gateway.trades_list = [_stamped(trade("t1", ORDER), now[0] + 1)]
    gateway.get_order = AsyncMock(return_value={**_remote(ORDER, now[0]), **remote})
    await trading.poll_once()
    assert "c1" in trading.uncertain and ORDER not in trading.orders
    now[0] += 31
    await trading.poll_once()
    await trading.poll_once()  # alerted once
    assert [e["kind"] for e in errors].count("uncertain_order_unresolved") == 1


@pytest.mark.asyncio
async def test_ambiguous_matches_stay_uncertain():
    trading, gateway, now, _, _, errors = _client()
    await _timed_out_buy(trading, gateway, "c1")
    await _timed_out_buy(trading, gateway, "c2")  # same terms: cannot tell them apart
    gateway.trades_list = [_stamped(trade("t1", ORDER), now[0] + 1)]
    gateway.get_order = AsyncMock(return_value=_remote(ORDER, now[0]))
    await trading.poll_once()
    await trading.poll_once()
    assert set(trading.uncertain) == {"c1", "c2"} and ORDER not in trading.orders
    assert [e["kind"] for e in errors].count("uncertain_order_ambiguous") == 2


@pytest.mark.asyncio
async def test_unverifiable_and_unrelated_orders_are_skipped():
    trading, gateway, now, _, _, _ = _client()
    await _timed_out_buy(trading, gateway)
    gateway.trades_list = [_stamped(trade("t1", ORDER), now[0] + 1), _stamped(trade("t0", OTHER), now[0] - 60)]
    await trading.poll_once()  # CLOB has no record of ORDER; OTHER predates the attempt
    assert "c1" in trading.uncertain
    trading.uncertain.clear()
    await trading._resolve_uncertain()  # nothing to do
    gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
    with pytest.raises(TimeoutError):
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)  # no client id: nothing to track
    assert trading.uncertain == {}


# --- one risk event per game across venues ---------------------------------

ODDS = {"id": "ev"}
KALSHI = dict(ticker="KX", fair_prob=.6, kalshi_yes_ask=45, kalshi_yes_bid=44)


@pytest.mark.asyncio
async def test_kalshi_entry_is_evaluated_whatever_polymarket_holds():
    bot = _bot()
    bot._polymarket_candidate = AsyncMock(return_value=None)
    bot._evaluate_opportunity = AsyncMock()
    bot._capture_rejection = AsyncMock()
    bot.orderbook_manager.get_best_bid = Mock(return_value=KALSHI["kalshi_yes_bid"])
    bot._validate_entry_orderbook = Mock(return_value=True)
    # The execution-value gate is covered by the routing tests; Kalshi passes it here.
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    await bot._evaluate_routed("home", set(), ODDS, KALSHI)
    bot._evaluate_opportunity.assert_awaited_once()
    evaluated = dict(bot._evaluate_opportunity.await_args.kwargs)
    # Routing adds its evidence to the alert; the Kalshi candidate is otherwise unchanged.
    routing = evaluated.pop("odds_data")["_routing_evidence"]
    assert evaluated == KALSHI and routing["selected_ticker"] == "KX"
    bot._capture_rejection.assert_not_awaited()


def _risk_bot(positions, pending=()):
    bot = _bot()
    bot.position_manager = SimpleNamespace(
        get_all_positions=AsyncMock(return_value=list(positions)),
        get_pending_orders=AsyncMock(return_value=list(pending)),
    )
    bot._ticker_pinnacle_event = {"KX": "ev", PM: "ev", "KX-OTHER": "other"}
    return bot


def _context(event_id="KXEVT"):
    return {"event_id": event_id, "correlation_group": event_id, "outcome_group": f"event:{event_id}",
            "outcome": "DAL", "outcome_count": 2}


@pytest.mark.asyncio
async def test_new_entry_joins_the_risk_event_its_game_already_uses():
    bot = _risk_bot([{"ticker": PM, "risk_context": {"event_id": "PIN-ev"}}])
    context = _context()
    await bot._share_game_risk_key(context, "KX")
    assert context == {"event_id": "PIN-ev", "correlation_group": "PIN-ev"}  # no cross-venue hedge credit


@pytest.mark.asyncio
async def test_risk_event_is_unchanged_when_keys_agree_or_nothing_is_held():
    same = _context()
    await _risk_bot([], [{"ticker": PM, "execution_context": {"event_id": "KXEVT"}}])._share_game_risk_key(same, "KX")
    assert same == _context()

    unrelated = _context()
    bot = _risk_bot([
        {"ticker": "KX", "risk_context": {"event_id": "ignored-self"}},
        {"ticker": "KX-OTHER", "risk_context": {"event_id": "OTHER"}},
        {"ticker": PM, "risk_context": {}},
    ])
    await bot._share_game_risk_key(unrelated, "KX")
    assert unrelated == _context()

    unmapped = _context()
    await bot._share_game_risk_key(unmapped, "KX-UNMAPPED")
    assert unmapped == _context()
    bot.position_manager.get_all_positions.assert_awaited_once()  # unmapped ticker reads nothing


# --- book reads on the entry path -------------------------------------------

def test_top_of_book_reads_match_the_fully_converted_levels():
    import random

    from src.polymarket_venue.market_stream import PolymarketBooks
    from src.polymarket_venue.orderbook_view import PolymarketOrderbookView

    rng = random.Random(7)
    books = PolymarketBooks()
    view = PolymarketOrderbookView(books)
    for _ in range(200):
        tick = rng.choice([0.01, 0.001])
        books.bids["a"] = {round(rng.randint(1, 499) * tick, 4): 1.0 for _ in range(rng.randint(1, 40))}
        books.asks["a"] = {round(rng.randint(500, 999) * tick, 4): 1.0 for _ in range(rng.randint(1, 40))}
        for side in ("yes", "no"):
            other = "no" if side == "yes" else "yes"
            assert view.get_best_bid("PM-a", side) == max(view._levels("PM-a", side))
            assert view.get_best_ask("PM-a", side) == round(100 - max(view._levels("PM-a", other)), 4)
    books.bids["a"], books.asks["a"] = {}, {}
    assert view.get_best_bid("PM-a") is None and view.get_best_ask("PM-a", "no") is None
    assert view.get_best_bid("KX-1") is None and view.get_best_bid("PM-a", "maybe") is None


# --- finishing orders the CLOB no longer reports ------------------------------

@pytest.mark.asyncio
async def test_a_forgotten_order_waits_for_lagging_trades_before_finishing():
    from tests.test_polymarket_trading_e2e import accepted

    trading, gateway, now, fills, updates, errors = _client(settle_grace_seconds=30)
    gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    now[0] += 5
    gateway.trades_list = [_stamped(trade("t1", "o1", size="4"), now[0] - 1)]
    await trading.poll_once()  # 404 from the CLOB; trades API shows 4 so far
    assert trading.orders["o1"]["done"] and not updates
    now[0] += 10
    gateway.trades_list.append(_stamped(trade("t2", "o1", size="6"), now[0] - 1))  # lagging trade
    await trading.poll_once()
    assert not updates
    now[0] += 20
    await trading.poll_once()
    assert updates[-1]["msg"]["status"] == "executed" and updates[-1]["msg"]["fill_count_fp"] == "10.00"
    assert [fill["msg"]["count_fp"] for fill in fills] == ["4.00", "6.00"] and not errors

    # A fill that still shows up after the terminal update is flagged.
    trading.record_trade(_stamped(trade("t3", "o1", size="1"), now[0]))
    assert errors[-1]["kind"] == "fill_after_terminal" and fills[-1]["msg"]["trade_id"] == "t3"


@pytest.mark.asyncio
async def test_a_reported_matched_size_still_finishes_immediately_and_cancels_get_the_grace():
    from tests.test_polymarket_trading_e2e import accepted

    trading, gateway, now, _, updates, _ = _client(settle_grace_seconds=30)
    gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    now[0] += 5
    gateway.get_order = AsyncMock(return_value={"status": "MATCHED", "size_matched": "10"})
    gateway.trades_list = [_stamped(trade("t1", "o1"), now[0] - 1)]
    await trading.poll_once()
    assert updates[-1]["msg"]["status"] == "executed"

    gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c2")
    # The cancelled order's matched size is unreadable: it settles on trades after the grace.
    gateway.get_order = AsyncMock(return_value=None)
    # Cancellation is only possible once matching has left the pending delay.
    trading._note_delay_resolved(trading.orders['o2'], 'LIVE', 'user_stream')
    await trading.cancel_order("o2")
    await trading.poll_once()
    assert not trading.orders["o2"]["finished"]
    now[0] += 30
    await trading.poll_once()
    assert trading.orders["o2"]["finished"] and updates[-1]["msg"]["status"] == "canceled"
