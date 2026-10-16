"""Identity-index and match-cache invalidation under live board changes."""
from copy import deepcopy
from unittest.mock import patch

from src.betfair_odds.verifier import name_similarity
from tests.test_betfair_confirmation import setup
from tests.test_betfair_odds_verifier import _pinnacle, _verify


def test_price_only_update_reuses_match_without_fuzzy_work():
    feed, _, rows, _, verifier, update = setup()
    with patch("src.betfair_odds.verifier.name_similarity", wraps=name_similarity) as similarity:
        assert verifier.match_event(_pinnacle())[1] == "matched"
        assert similarity.call_count == 4
        rows[0]["backSize"] += 1
        update(rows)
        assert verifier.match_event(_pinnacle())[1] == "matched"
        assert similarity.call_count == 4
    assert verifier.get_stats()["match_cache_hits"] == 1


def test_competing_candidate_addition_removal_and_identity_change_invalidate_cache():
    feed, _, rows, event, verifier, update = setup()
    assert verifier.match_event(_pinnacle())[1] == "matched"
    feed.apply_frame({"type": "update", "changed": {"OTHER": deepcopy(event)}})
    assert verifier.match_event(_pinnacle())[1] == "ambiguous_event"
    feed.apply_frame({"type": "delta", "events": {}, "removed": ["OTHER"]})
    assert verifier.match_event(_pinnacle())[1] == "matched"
    update([], head={**{key: value for key, value in event.items() if key != "markets"}, "team1": "Unrelated Club"})
    assert verifier.match_event(_pinnacle())[1] == "no_betfair_odds_event"
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    assert verifier.match_event(_pinnacle())[1] == "matched"


def test_candidate_index_excludes_other_sports_and_outside_start_window():
    feed, _, _, event, verifier, _ = setup()
    unrelated = {str(index): {**event, "sport": "tennis"} for index in range(500)}
    unrelated.update({"late" + str(index): {**event, "openTimestamp": "2027-01-01T00:00:00Z"}
                      for index in range(500)})
    feed.apply_frame({"type": "update", "changed": unrelated})
    with patch("src.betfair_odds.verifier.name_similarity", wraps=name_similarity) as similarity:
        assert verifier.match_event(_pinnacle())[1] == "matched"
        assert similarity.call_count == 4
    before = feed.candidate_window("baseball", 1790982300, 1800)[0]
    feed.apply_frame({"type": "update", "changed": {"0": {**event, "sport": "tennis", "team1": "Changed"}}})
    assert feed.candidate_window("baseball", 1790982300, 1800)[0] == before


def test_pinnacle_identity_change_does_not_reuse_an_id_only_match():
    _, _, _, _, verifier, _ = setup()
    assert verifier.match_event(_pinnacle())[1] == "matched"
    assert verifier.match_event(_pinnacle(home="Unrelated Club"))[1] == "no_betfair_odds_event"


def test_verification_duration_includes_rejections():
    _, _, _, _, verifier, _ = setup()
    assert _verify(verifier).reason == "stale_quote"
    assert verifier.get_stats()["verification_ms"]["samples"] == 1
    assert verifier.get_stats()["outcomes"]["stale_quote"] == 1


def test_match_cache_is_bounded():
    _, _, _, _, verifier, _ = setup()
    for index in range(2100):
        verifier.match_event(_pinnacle(home=f"Unrelated {index}"))
    assert verifier.get_stats()["match_cache_size"] == 2048
