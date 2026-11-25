"""Live edge board: latest fair value per market, priced against the current book."""
from src.strategy.live_edges import LiveEdgeBoard


class Clock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


def evaluation(ticker="HOME", fair=0.65, age=1.0, team="Home"):
    return {"ticker": ticker, "team_name": team, "fair_probability_yes": fair,
            "pinnacle_reference_age_seconds": age}


def edge(fair, ask, bid, _ticker):
    # The bot's shape without fees: fair - ask - spread.
    return fair - ask / 100 - (ask - bid) / 100


def snapshot(board, books, **kwargs):
    options = dict(min_edge=0.05, max_spread_cents=3, max_reference_age_seconds=5)
    options.update(kwargs)
    return board.snapshot(quote=lambda t: books[t], edge=edge, **options)


def test_a_market_is_priced_against_its_current_book():
    clock = Clock()
    board = LiveEdgeBoard(clock=clock)
    board.observe(evaluation(), "candidate", None, "basketball")
    clock.now += 2
    (row,) = snapshot(board, {"HOME": (51, 52, 0.4)})
    assert row["fair_cents"] == 65 and (row["bid_cents"], row["ask_cents"], row["spread_cents"]) == (51, 52, 1)
    assert row["gap_cents"] == 13 and row["net_edge_cents"] == 12
    assert row["to_threshold_cents"] == -7 and row["status"] == "entry"
    assert row["pinnacle_age_seconds"] == 3 and row["book_age_seconds"] == 0.4
    assert (row["sport"], row["team"], row["last_decision"]) == ("basketball", "Home", "candidate")

    # Kalshi repriced; the fair value has not changed, so the edge is gone.
    (row,) = snapshot(board, {"HOME": (63, 64, 0.1)})
    assert row["net_edge_cents"] == 0 and row["status"] == "far"


def test_status_reflects_each_reason_not_to_enter():
    clock = Clock()
    board = LiveEdgeBoard(clock=clock)
    for ticker, age in (("NEAR", 1), ("WIDE", 1), ("STALE", 30), ("NOQUOTE", 1)):
        board.observe(evaluation(ticker, age=age), "rejected", "edge_below_threshold")
    books = {"NEAR": (57, 58, 1), "WIDE": (40, 50, 1), "STALE": (51, 52, 1), "NOQUOTE": (None, 52, None)}
    statuses = {row["ticker"]: row["status"] for row in snapshot(board, books)}
    assert statuses == {"NEAR": "entry", "WIDE": "wide", "STALE": "stale", "NOQUOTE": "no_quote"}
    # NEAR nets 65 - 58 - 1 = 6c; an 8c minimum leaves it 2c short.
    near = {row["ticker"]: row for row in snapshot(board, books, min_edge=0.08)}["NEAR"]
    assert near["status"] == "near" and near["to_threshold_cents"] == 2


def test_rows_are_sorted_by_net_edge_and_unpriced_last():
    board = LiveEdgeBoard(clock=Clock())
    for ticker, fair in (("LOW", 0.50), ("HIGH", 0.70), ("NONE", 0.60)):
        board.observe(evaluation(ticker, fair=fair), "candidate", None)
    books = {"LOW": (48, 49, 1), "HIGH": (48, 49, 1), "NONE": (None, None, None)}
    assert [row["ticker"] for row in snapshot(board, books)] == ["HIGH", "LOW", "NONE"]


def test_a_later_rejection_without_a_fair_value_keeps_the_last_one():
    board = LiveEdgeBoard(clock=Clock())
    board.observe(evaluation(), "candidate", None)
    board.observe({"ticker": "HOME"}, "rejected", "orderbook_validation_failed")
    (row,) = snapshot(board, {"HOME": (51, 52, 1)})
    assert row["fair_cents"] == 65 and row["last_reason"] == "orderbook_validation_failed"
    # A market never priced is not added by a bare rejection.
    board.observe({"ticker": "OTHER"}, "rejected", "market_not_in_index")
    assert len(snapshot(board, {"HOME": (51, 52, 1)})) == 1


def test_the_board_is_bounded_and_forgets_old_markets():
    clock = Clock()
    board = LiveEdgeBoard(max_markets=2, max_age_seconds=60, clock=clock)
    for ticker in ("A", "B", "C"):
        board.observe(evaluation(ticker), "candidate", None)
    books = {t: (48, 49, 1) for t in "ABC"}
    assert sorted(row["ticker"] for row in snapshot(board, books)) == ["B", "C"]
    clock.now += 61
    assert snapshot(board, books) == []


def test_book_and_pricing_failures_never_break_the_snapshot():
    board = LiveEdgeBoard(clock=Clock())
    board.observe(evaluation(), "candidate", None)

    def broken(_ticker):
        raise RuntimeError("book unavailable")

    (row,) = board.snapshot(quote=broken, edge=edge, min_edge=0.05, max_spread_cents=3,
                            max_reference_age_seconds=5)
    assert row["status"] == "no_quote" and row["net_edge_cents"] is None


def test_invalid_evaluations_are_ignored():
    board = LiveEdgeBoard(clock=Clock())
    for bad in ({}, {"ticker": ""}, evaluation(fair=1.2), evaluation(fair=float("nan")), evaluation(fair=True)):
        board.observe(bad, "candidate", None)
    assert snapshot(board, {}) == []
