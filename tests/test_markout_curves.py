"""Markout curves: the engine persists each markout with its fill's side, sport and
Pinnacle price age, and Analytics aggregates them by horizon, sport and age."""
import asyncio
from datetime import datetime, timezone
import time

import pytest
import pytest_asyncio

from src.dashboard import analytics
from src.dashboard.queries import LedgerReader
from src.strategy.execution_quality import ExecutionQualityConfig, ExecutionQualityEngine
from src.storage.ledger import TransactionalLedger


@pytest.mark.asyncio
async def test_published_markouts_carry_side_sport_price_age_and_fees(monkeypatch):
    async def immediate_sleep(_seconds):
        return None

    monkeypatch.setattr("src.strategy.execution_quality.asyncio.sleep", immediate_sleep)
    published = []
    engine = ExecutionQualityEngine(ExecutionQualityConfig(minimum_fills=10), mark_provider=lambda *_: 55.0)
    engine.sample_sink = lambda kind, sample_id, details: published.append((kind, sample_id, details))
    engine.record_submission("c1", ticker="KXNBAGAME-HOME", side="yes", action="buy", expected_price_cents=52,
                             quantity=10, sport="basketball", reference_age_seconds=1.7)
    engine.record_fill(fill_id="f1", client_order_id="c1", order_id="o1", realized_price_cents=52, quantity=10,
                       predicted_fee_dollars=0.18, actual_fee_dollars=0.18)
    await asyncio.gather(*engine._markout_tasks)

    markouts = {details["horizon_ms"]: (sample_id, details) for kind, sample_id, details in published if kind == "markout"}
    assert sorted(markouts) == [100, 1000, 5000, 30000]
    sample_id, details = markouts[1000]
    assert sample_id == "markout:f1:1000"
    assert details["markout_cents"] == 3 and details["adverse"] is False
    assert (details["action"], details["sport"], details["reference_age_seconds"]) == ("buy", "basketball", 1.7)
    assert (details["fill_id"], details["quantity"], details["realized_price_cents"]) == ("f1", 10, 52)
    assert details["after_entry_fee_cents"] == pytest.approx(3 - 1.8)


def test_an_invalid_price_age_is_stored_as_unknown():
    engine = ExecutionQualityEngine()
    for bad in (float("nan"), True, "2"):
        engine.record_submission("c", ticker="T", side="yes", action="buy", expected_price_cents=50,
                                 quantity=1, reference_age_seconds=bad)
        assert engine.orders["c"]["reference_age_seconds"] is None


def _sample(fill, horizon, value, *, action="buy", sport="basketball", age=0.5, mode="shadow", after=None):
    details = {"run_id": "run", "mode": mode, "ticker": "T", "horizon_ms": horizon, "markout_cents": value,
               "adverse": value < 0, "fill_id": fill, "sport": sport, "action": action, "quantity": 1,
               "reference_age_seconds": age, "after_entry_fee_cents": after}
    return {"sample_id": f"markout:{fill}:{horizon}", "run_id": "run", "kind": "markout",
            "details": {k: v for k, v in details.items() if v is not None or k == "after_entry_fee_cents"}}


@pytest_asyncio.fixture
async def reader(tmp_path):
    path = tmp_path / "markouts.db"
    ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
    await ledger.initialize()
    samples = []
    for horizon in (100, 1000, 5000, 30000):
        # Fresh basketball entries gained; a stale hockey entry lost.
        samples += [_sample("b1", horizon, 2.0, after=0.25), _sample("b2", horizon, 4.0, after=2.25),
                    _sample("h1", horizon, -3.0, sport="ice_hockey", age=7.0),
                    _sample("x1", horizon, 1.0, action="sell"),
                    _sample("live1", horizon, 9.0, mode="live")]
    # Recorded before the side was stored: counted, never guessed.
    legacy = {"sample_id": "markout:old:1000", "run_id": "run", "kind": "markout",
              "details": {"run_id": "run", "mode": "shadow", "ticker": "T", "horizon_ms": 1000, "markout_cents": 5.0}}
    await ledger.record_execution_samples([*samples, legacy,
        {"sample_id": "ack:1", "run_id": "run", "kind": "ack", "details": {"mode": "shadow", "latency_ms": 20}}])
    await ledger.close()
    return LedgerReader(path)


def _report(reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(reader, analytics.filters({"start": day, "end": day, **query}))["markouts"]


def test_entry_markouts_are_averaged_by_horizon_and_split_by_sport_and_price_age(reader):
    report = _report(reader, mode="shadow")
    entries = {p["horizon_ms"]: p for p in report["entries"]["horizons"]}
    assert report["entries"]["fills"] == 3 and entries[1000]["samples"] == 3
    assert entries[1000]["mean_cents"] == 1.0 and entries[1000]["median_cents"] == 2.0
    assert entries[1000]["adverse_share"] == pytest.approx(1 / 3, abs=1e-4)
    assert entries[1000]["mean_after_entry_fee_cents"] == 1.25  # only fills with a known fee

    by_sport = {row["sport"]: row for row in report["by_sport"]}
    assert [row["sport"] for row in report["by_sport"]] == ["basketball", "ice_hockey"]
    assert by_sport["basketball"]["horizons"][1]["mean_cents"] == 3.0
    assert by_sport["ice_hockey"]["horizons"][1]["mean_cents"] == -3.0

    assert [row["bucket"] for row in report["by_reference_age"]] == ["Under 1 s", "5–15 s"]
    assert report["by_reference_age"][1]["horizons"][0]["mean_cents"] == -3.0

    assert report["exits"]["fills"] == 1 and report["exits"]["horizons"][2]["mean_cents"] == 1.0
    assert report["unclassified_samples"] == 1


def test_mode_and_sport_filters_apply_to_markouts(reader):
    assert _report(reader, mode="live")["entries"]["horizons"][1]["mean_cents"] == 9.0
    hockey = _report(reader, mode="all", sport="ice_hockey")
    assert hockey["entries"]["fills"] == 1 and hockey["exits"] is None


def test_no_samples_or_no_samples_table_is_reported_as_such(reader, tmp_path):
    empty = _report(reader, mode="replay")
    assert empty["entries"] is None and empty["by_sport"] == [] and empty["unclassified_samples"] == 0

    import sqlite3
    bare = tmp_path / "bare.db"
    sqlite3.connect(bare).close()
    assert analytics.markouts(sqlite3.connect(bare), analytics.filters({}), set()) is None


def test_too_many_samples_returns_a_note(reader, monkeypatch):
    monkeypatch.setattr(analytics, "MARKOUT_LIMIT", 3)
    assert "Narrow" in _report(reader)["note"]
