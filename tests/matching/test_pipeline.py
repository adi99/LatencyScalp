"""SportsMeld-backed market mapping pipeline and sport coverage."""
import asyncio
import time
from unittest.mock import AsyncMock

import pytest

import src.matching.market_index as market_index_module
import src.matching.pipeline as pipeline_module
from src.matching import MarketMappingPipeline, PipelineConfig
from src.matching.market_index import SUPPORTED_SERIES
from src.matching.sports import (
    HEAD_TO_HEAD_SERIES,
    PINNODDS_SPORTSMELD_SPORTS,
    sport_for_series,
    DEFAULT_SPORTS_TO_MONITOR,
)
from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient
from tests.sportsmeld_fakes import FakeSportsMeld, epl_game, market, mlb_game, pinnodds_message
from tests.matching.pipeline_helpers import FakeKalshi, pipeline, ready


CHC_SD = "KXMLBGAME-26SEP302200CHCSD"


class TestPipeline:
    """Tests for the SportsMeld-backed market mapping pipeline."""

    @pytest.mark.asyncio
    async def test_event_is_unmapped_until_sportsmeld_answers_then_carries_fresh_probabilities(self, ready):
        message = pinnodds_message()

        assert await ready.process(message) is None
        assert ready.is_match_pending(message)

        await ready.matcher.resolve_pending_once()
        assignment = await ready.process(message)

        assert not ready.is_match_pending(message)
        assert assignment["event_ticker"] == CHC_SD
        assert assignment["team_codes"] == ["SD", "CHC"]
        home, away = assignment["team_assignments"]["SD"], assignment["team_assignments"]["CHC"]
        assert (home["ticker"], home["pinnacle_role"]) == (f"{CHC_SD}-SD", "home")
        assert (away["ticker"], away["pinnacle_role"]) == (f"{CHC_SD}-CHC", "away")
        assert home["fair_prob"] + away["fair_prob"] == pytest.approx(1.0)
        assert home["fair_prob"] > away["fair_prob"]  # -120 vs +105

        # A later odds move reuses the mapping but not the old probabilities.
        moved = pinnodds_message(moneyline={"home": 150, "away": -170})
        again = await ready.process(moved)
        assert again["team_assignments"]["SD"]["ticker"] == home["ticker"]
        assert again["team_assignments"]["SD"]["fair_prob"] < 0.5 < home["fair_prob"]

    @pytest.mark.asyncio
    async def test_three_way_event_maps_the_draw_to_the_tie_market(self, ready):
        message = pinnodds_message(
            2, sport_id=1, home="Newcastle United", away="Coventry City",
            starts="2026-10-12T19:00:00Z", moneyline={"home": -110, "away": 320, "draw": 260},
        )
        await ready.process(message)
        await ready.matcher.resolve_pending_once()

        assignment = await ready.process(message)

        tie = assignment["team_assignments"]["TIE"]
        assert (tie["ticker"], tie["pinnacle_role"]) == ("KXEPLGAME-26OCT12COVNEW-TIE", "draw")
        assert set(assignment["team_codes"]) == {"NEW", "COV", "TIE"}
        total = sum(entry["fair_prob"] for entry in assignment["team_assignments"].values())
        assert total == pytest.approx(1.0)
        # Every outcome also carries its fair value under the robustness-check method.
        check = sum(entry["check_fair_prob"] for entry in assignment["team_assignments"].values())
        assert check == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_events_that_are_filtered_are_neither_mapped_nor_pending(self, ready):
        for message in (
            {**pinnodds_message(3), "period": 1},
            pinnodds_message(4, sport_id=11),  # esports: not offered by SportsMeld
        ):
            assert await ready.process(message) is None
            assert not ready.is_match_pending(message)

    @pytest.mark.asyncio
    async def test_is_match_pending_accepts_either_id_field(self, ready):
        await ready.process(pinnodds_message())
        assert ready.is_match_pending({"id": 1})
        assert ready.is_match_pending({"event_id": 1})
        assert not ready.is_match_pending({})
        assert not ready.is_match_pending({"id": 99})

    @pytest.mark.asyncio
    async def test_fresh_fair_prob_for_a_ticker(self, ready):
        message = pinnodds_message()
        await ready.process(message)
        await ready.matcher.resolve_pending_once()

        home = await ready.get_fresh_fair_prob_for_ticker(message, f"{CHC_SD}-SD")
        away = await ready.get_fresh_fair_prob_for_ticker(message, f"{CHC_SD}-CHC")

        assert home + away == pytest.approx(1.0)
        assert await ready.get_fresh_fair_prob_for_ticker(message, "KXMLBGAME-OTHER-XX") is None

    @pytest.mark.asyncio
    async def test_fresh_fair_prob_is_none_before_a_mapping_exists(self, ready):
        assert await ready.get_fresh_fair_prob_for_ticker(pinnodds_message(), f"{CHC_SD}-SD") is None

    @pytest.mark.asyncio
    async def test_fresh_fair_prob_is_none_when_the_pipeline_is_not_ready_or_fails(self, pipeline, monkeypatch):
        assert await pipeline.get_fresh_fair_prob_for_ticker(pinnodds_message(), "T") is None

        await pipeline.initialize()
        monkeypatch.setattr(pipeline, "process", AsyncMock(side_effect=RuntimeError("bug")))
        assert await pipeline.get_fresh_fair_prob_for_ticker(pinnodds_message(), "T") is None

    @pytest.mark.asyncio
    async def test_a_non_positive_probability_is_not_returned(self, ready, monkeypatch):
        monkeypatch.setattr(ready, "process", AsyncMock(return_value={
            "team_assignments": {"A": {"ticker": "T", "fair_prob": 0}},
        }))
        assert await ready.get_fresh_fair_prob_for_ticker({}, "T") is None

    @pytest.mark.asyncio
    async def test_process_requires_initialization(self, pipeline):
        with pytest.raises(RuntimeError, match="not initialized"):
            await pipeline.process(pinnodds_message())
        with pytest.raises(RuntimeError, match="not initialized"):
            await pipeline.get_stats()
        with pytest.raises(RuntimeError, match="not initialized"):
            await pipeline.start()

    @pytest.mark.asyncio
    async def test_lifecycle_starts_and_stops_background_tasks_and_closes_the_client(self, ready):
        with pytest.raises(RuntimeError, match="Nothing to stop"):
            await ready.stop()
        with pytest.raises(RuntimeError, match="already initialized"):
            await ready.initialize()

        await ready.start()
        with pytest.raises(RuntimeError, match="already started"):
            await ready.start()

        await ready.stop()

        assert ready.sportsmeld_client.closed
        with pytest.raises(RuntimeError, match="Nothing to stop"):
            await ready.stop()

    @pytest.mark.asyncio
    async def test_stats_cover_every_stage(self, ready):
        message = pinnodds_message()
        await ready.process(message)
        await ready.matcher.resolve_pending_once()
        await ready.process(message)

        stats = await ready.get_stats()

        assert stats["market_index"]["fixtures"] == 2
        assert stats["normalizer"]["successful"] == 2
        assert stats["matcher"]["resolved"] == 1
        assert stats["sportsmeld"]["requests"] == 0  # the fake keeps its own counters

    @pytest.mark.asyncio
    async def test_refresh_rebuilds_the_index_and_retries_unmatched_events(self, ready):
        ready.matcher.on_index_refreshed = lambda: calls.append("retry")
        calls = []
        built = []
        real_build = ready.market_index.build_index

        async def build():
            built.append(1)
            await real_build()

        ready.market_index.build_index = build
        await ready.refresh_market_index()

        assert built == [1]
        assert calls == ["retry"]

    @pytest.mark.asyncio
    async def test_refresh_awaits_the_rebuild_hook_and_survives_its_failure(self, ready):
        hook = AsyncMock()
        ready.on_index_rebuilt = hook
        await ready.refresh_market_index()
        hook.assert_awaited_once()

        ready.on_index_rebuilt = AsyncMock(side_effect=RuntimeError("websocket down"))
        await ready.refresh_market_index()  # logged, not raised

    @pytest.mark.asyncio
    async def test_index_refresh_loop_stops_when_cancelled(self, ready, monkeypatch):
        async def cancelled(_delay):
            raise asyncio.CancelledError

        monkeypatch.setattr(pipeline_module.asyncio, "sleep", cancelled)
        await ready._index_refresh_loop()  # returns instead of raising

    @pytest.mark.asyncio
    async def test_index_refresh_loop_rebuilds_every_interval_and_survives_a_failure(self, ready, monkeypatch):
        waits = []

        async def sleep(delay):
            waits.append(delay)
            if len(waits) == 3:
                raise asyncio.CancelledError

        monkeypatch.setattr(pipeline_module.asyncio, "sleep", sleep)
        ready.config.index_refresh_seconds = 120.0
        ready.refresh_market_index = AsyncMock(side_effect=[RuntimeError("kalshi down"), None])

        await ready._index_refresh_loop()

        assert waits == [120.0, 120.0, 120.0]
        assert ready.refresh_market_index.await_count == 2  # the failed rebuild did not stop the loop

    @pytest.mark.asyncio
    async def test_fair_value_refreshes_are_not_reported_as_new_alerts(self, ready):
        seen = []
        ready.on_normalized = lambda event, normalized: seen.append(event["id"])
        message = pinnodds_message()
        await ready.process(message)
        await ready.matcher.resolve_pending_once()
        assert seen == [1]

        fair = await ready.get_fresh_fair_prob_for_ticker(message, f"{CHC_SD}-SD")

        assert fair is not None
        assert seen == [1]  # exit checks and entry validation re-read the same alert

    @pytest.mark.asyncio
    async def test_volume_refresh_loop_refreshes_then_survives_a_failure(self, ready, monkeypatch):
        calls = []
        sleeps = []

        async def sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 3:
                raise asyncio.CancelledError

        async def refresh():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("kalshi down")
            return 5

        monkeypatch.setattr(pipeline_module.asyncio, "sleep", sleep)
        ready.market_index.refresh_volumes = refresh

        await ready._volume_refresh_loop()  # returns when cancelled

        assert calls == [1, 1]  # the failed first pass did not stop the loop
        assert set(sleeps) == {ready.config.volume_refresh_seconds}

    @pytest.mark.asyncio
    async def test_start_runs_the_volume_refresh_task_and_stop_cancels_it(self, ready):
        await ready.start()
        task = ready._volume_task
        assert task is not None and not task.done()

        await ready.stop()

        assert task.done()
        assert ready._volume_task is None

    def test_pipeline_rejects_a_missing_or_unusable_kalshi_client(self):
        with pytest.raises(ValueError, match="cannot be None"):
            MarketMappingPipeline(None, sportsmeld_client=FakeSportsMeld())
        with pytest.raises(ValueError, match="get_markets"):
            MarketMappingPipeline(object(), sportsmeld_client=FakeSportsMeld())

    def test_a_client_is_built_from_config_when_none_is_given(self):
        config = PipelineConfig(sportsmeld_api_key="sportsmeld_x", sportsmeld_requests_per_second=15)
        pipeline = MarketMappingPipeline(FakeKalshi({}), config)
        assert pipeline.sportsmeld_client._api_key == "sportsmeld_x"
        assert pipeline.sportsmeld_client._min_interval == pytest.approx(1 / 15)

    class TestSportVocabulary:
        def test_pinnodds_sports_use_sportsmeld_names(self):
            assert PINNODDS_SPORTSMELD_SPORTS[3] == "basketball"
            assert set(PINNODDS_SPORTSMELD_SPORTS.values()) == {
                "soccer", "basketball", "tennis", "american_football", "volleyball",
                "ice_hockey", "baseball", "rugby",
            }

        def test_sport_for_series(self):
            assert sport_for_series("KXNBAGAME") == "basketball"
            assert sport_for_series("kxeplgame") == "soccer"
            assert sport_for_series("KXNBASPREAD") is None
            assert sport_for_series(None) is None

        def test_the_index_fetches_exactly_the_head_to_head_series(self):
            assert set(SUPPORTED_SERIES) == set(HEAD_TO_HEAD_SERIES)
            assert not any(series.endswith(("SPREAD", "TOTAL", "PLAYER", "CHAMP")) for series in SUPPORTED_SERIES)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sport_id,series", [
        (1, "KXEPLGAME"), (2, "KXATPMATCH"), (3, "KXNBAGAME"),
        (4, "KXNHLGAME"), (5, "KXNFLGAME"), (6, "KXMLBGAME"),
        (7, "KXRUGBYNRLMATCH"), (14, "KXNCAAWVMATCH"),
    ])
    async def test_all_sportsmeld_sports_map_to_game_winner_contracts(self, monkeypatch, sport_id, series):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", [series])
        event = f"{series}-26SEP302200AB"
        rows = [market(f"{event}-A", event, "Team A"), market(f"{event}-B", event, "Team B")]
        pipeline = MarketMappingPipeline(FakeKalshi({series: rows}), PipelineConfig(),
                                         sportsmeld_client=FakeSportsMeld())
        await pipeline.initialize()
        message = pinnodds_message(sport_id=sport_id, home="Team A", away="Team B")
        assert await pipeline.process(message) is None
        await pipeline.matcher.resolve_pending_once()
        assignment = await pipeline.process(message)
        assert assignment["team_assignments"]["A"]["ticker"] == f"{event}-A"
        assert assignment["team_assignments"]["B"]["ticker"] == f"{event}-B"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("label,expected", [("Volleyball", "volleyball"), ("Handball", None), (None, None)])
    async def test_mixed_other_sport_requires_explicit_volleyball_label(self, label, expected):
        from src.matching.normalizer import PinnacleNormalizer
        message = pinnodds_message(sport_id=10)
        if label:
            message["sport"] = label
        result = await PinnacleNormalizer().normalize(message)
        assert (result["sport"] if result else None) == expected


class TestSportCoverage:
    """Feed subscriptions must cover all supported sports without admitting handball."""

    def test_default_subscriptions_cover_all_eight_sports(self):
        assert set(resolve_pinnodds_sports(DEFAULT_SPORTS_TO_MONITOR.split(","))) == set(PINNODDS_SPORTSMELD_SPORTS)
        assert resolve_pinnodds_sports(["VOLLEYBALL"]) == [14]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sport_id,label,accepted", [
        (14, None, True), (10, "Volleyball", True), (10, "Handball", False),
        (10, None, False), (15, "Handball", False),
    ])
    async def test_volleyball_sse_subscription_separates_mixed_sport_drops(self, sport_id, label, accepted):
        client = PinnoddsSSEClient(sse_url="https://example.com/odds-drop", api_key="test")
        await client.subscribe(["VOLLEYBALL"])
        drop = {"id": 1, "sport_id": sport_id, "home": "Team A", "away": "Team B",
                "starts": 1790816400, "period": 0, "sect": "Moneyline", "outcome": "Home",
                "to_price": 2.0, "nvp": 2.0, "is_live": True, "outcome_count": 2}
        if label:
            drop["sport"] = label
        # Untimestamped events are rejected as stale; give the snapshot a source time.
        client._adapt_to_pipeline_messages({**drop, "event_id": 1, "alerted": time.time(),
            "periods": {"num_0": {"money_line": {"home": 2.0, "away": 2.0}}}})
        # Drops arrive through the adapter, which stamps their source time first.
        messages = client._adapt_to_pipeline_messages({**drop, "alerted": time.time()})
        message = messages[0] if messages else None
        assert (message is not None) is accepted
        if accepted:
            assert message["sport_id"] == 14
