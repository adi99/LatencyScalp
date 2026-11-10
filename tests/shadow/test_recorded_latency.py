"""Shadow paper round trip from recorded live acknowledgement latencies."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
from src.shadow.recorded_latency import recorded_ack_samples, resolve_paper_latency
from src.utils.liquidity_filter import FeeCalculator
from tests.shadow.paper_exchange_helpers import Book


def _ledger(path, rows):
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE execution_samples (sequence INTEGER PRIMARY KEY AUTOINCREMENT, "
               "sample_id TEXT UNIQUE NOT NULL, run_id TEXT NOT NULL, kind TEXT NOT NULL, "
               "details JSON NOT NULL, observed_at TEXT NOT NULL)")
    for i, (run_id, kind, details) in enumerate(rows):
        db.execute("INSERT INTO execution_samples (sample_id, run_id, kind, details, observed_at) "
                   "VALUES (?, ?, ?, ?, '2026-11-10')", (f"s{i}", run_id, kind, json.dumps(details)))
    db.commit()
    db.close()


def _acks(run_id, latencies, *, mode="live", ticker="KX-GAME"):
    return [(run_id, "ack", {"ticker": ticker, "latency_ms": ms, "mode": mode}) for ms in latencies]


def _url(path):
    return f"sqlite+aiosqlite:///{path.as_posix()}"


def _resolve(path, **kwargs):
    return resolve_paper_latency(**{"configured_ms": 20.0, "ledger_url": _url(path),
                                    "percentile": 95, **kwargs})


def test_recorded_acks_give_the_percentile_of_the_newest_live_run(tmp_path):
    path = tmp_path / "ledger.db"
    _ledger(path, _acks("old", [500.0] * 30)
            + _acks("new", [float(ms) for ms in range(1, 101)])
            + [("new", "cancel", {"ticker": "KX-GAME", "latency_ms": 9000.0, "mode": "live"})]
            # Polymarket samples from an older version are not Kalshi round trips.
            + _acks("new", [9000.0] * 5, ticker="PM-GAME")
            # Shadow runs measure the simulation, not the network.
            + _acks("shadow-run", [1.0] * 40, mode="shadow"))
    resolved = _resolve(path)
    assert resolved["latency_ms"] == {"kalshi": 95.0} and resolved["source"] == {"kalshi": "recorded"}
    assert resolved["samples"] == {"kalshi": 100} and resolved["recorded_run_id"] == "new"
    assert _resolve(path, percentile=50)["latency_ms"]["kalshi"] == 50.0
    # Deterministic: the same ledger always gives the same round trip.
    assert _resolve(path) == resolved


def test_too_few_samples_fall_back_to_the_configured_latency(tmp_path):
    path = tmp_path / "ledger.db"
    _ledger(path, _acks("run", [80.0] * 19))
    resolved = _resolve(path)
    assert resolved["latency_ms"] == {"kalshi": 20.0} and resolved["source"] == {"kalshi": "configured"}
    assert resolved["samples"] == {"kalshi": 19} and resolved["recorded_run_id"] == "run"
    _ledger(tmp_path / "enough.db", _acks("run", [80.0] * 20))
    assert _resolve(tmp_path / "enough.db")["source"] == {"kalshi": "recorded"}


def test_a_missing_live_ledger_is_never_created(tmp_path):
    path = tmp_path / "missing" / "ledger.db"
    resolved = _resolve(path)
    assert resolved["source"] == {"kalshi": "configured"} and resolved["latency_ms"] == {"kalshi": 20.0}
    assert not path.exists() and not path.parent.exists()


def test_the_live_ledger_is_opened_read_only(tmp_path, monkeypatch):
    path = tmp_path / "ledger.db"
    _ledger(path, _acks("run", [80.0] * 25))
    before = path.read_bytes()
    opened = []
    real_connect = sqlite3.connect

    def connect(database, *args, **kwargs):
        opened.append((database, kwargs.get("uri")))
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect)
    assert recorded_ack_samples(_url(path))[1] == [80.0] * 25
    assert len(opened) == 1 and opened[0][0].endswith("?mode=ro") and opened[0][1] is True
    assert path.read_bytes() == before


def test_a_ledger_without_samples_falls_back(tmp_path):
    path = tmp_path / "ledger.db"
    sqlite3.connect(path).close()
    assert _resolve(path)["source"] == {"kalshi": "configured"}


@pytest.mark.asyncio
async def test_cancels_wait_for_the_cancelled_orders_venue_latency():
    slept = []

    async def sleep(seconds):
        slept.append(seconds)

    book = Book()
    book.set("KX-SLOW", bids=[(40, 5)], asks=[(60, 5)])
    paper = PaperExchange(book, fee_calculator=FeeCalculator(fee_coefficient=0.07),
                          latency_seconds=lambda ticker: 0.4 if ticker == "KX-SLOW" else 0.1,
                          sleep=sleep, clock=lambda: 1000.0)
    order = paper.new_order("c1", "KX-SLOW", "sell", 55, 1, post_only=True)
    paper_client = PaperTradingClient(SimpleNamespace(), paper)
    await paper_client.cancel_order(order.order_id)
    assert slept == [0.2, 0.2]
    slept.clear()
    # An unknown order waits for the default (Kalshi) latency.
    await paper_client.cancel_order("unknown")
    assert slept == [0.05, 0.05]


def test_status_reports_effective_latency_and_source():
    from main import LatencyBot
    bot = SimpleNamespace(paper_exchange=object(), paper_latency={
        "latency_ms": {"kalshi": 31.5}, "source": {"kalshi": "recorded"},
        "percentile": 95.0, "samples": {"kalshi": 240}, "recorded_run_id": "run-7"})
    status = LatencyBot._paper_trading_status(bot)
    assert status["latency_ms"] == {"kalshi": 31.5} and status["source"] == {"kalshi": "recorded"}
    assert status["samples"] == {"kalshi": 240} and status["recorded_run_id"] == "run-7"
    assert LatencyBot._paper_latency_seconds(bot, "KX-GAME") == pytest.approx(0.0315)
    assert LatencyBot._paper_trading_status(SimpleNamespace(paper_exchange=None, paper_latency=None)) is None
