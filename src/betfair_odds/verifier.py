"""Cross-check Pinnacle-derived entries against betfair-odds.

betfair-odds relays Betfair exchange prices, a second sharp price source.
Before a buy, the matching betfair-odds event's no-vig probability for the
same outcome must also show an edge over the Kalshi ask after the spread;
otherwise betfair-odds contradicts the signal.

Every doubtful step returns an unverified result with a reason rather than a
guess: unsupported sport, no or several candidate events, no comparable
market, suspended or thin books, or a stale feed. Whether an unverified
result blocks the entry is the caller's decision (observe vs enforce).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from difflib import SequenceMatcher
import re
import time
import unicodedata
from typing import Any, Dict, List, Optional, Tuple

from .feed import LIVE_FEED

# Pinnodds sport ids (src/pinnacle/sports.py) to betfair-odds sport names.
# Pinnodds sports betfair-odds does not cover (rugby, volleyball) have nothing
# to verify against: they report unsupported_sport, which never blocks a trade.
BETFAIR_ODDS_SPORTS = {
    1: "soccer",
    2: "tennis",
    3: "basketball",
    4: "ice hockey",
    5: "american football",
    6: "baseball",
}

# Tokens that say nothing about which team a name refers to.
_GENERIC_TOKENS = {"fc", "cf", "sc", "ac", "afc", "club", "the", "de", "cd", "sk", "fk"}
_NAME_MATCH = 0.75


@dataclass(frozen=True)
class VerificationResult:
    verified: bool
    reason: str
    feed: Optional[str] = None
    betfair_odds_event_id: Optional[str] = None
    market_id: Optional[str] = None
    market_type: Optional[str] = None
    betfair_odds_prob: Optional[float] = None
    pinnacle_prob: Optional[float] = None
    divergence: Optional[float] = None
    betfair_odds_edge: Optional[float] = None
    feed_age_seconds: Optional[float] = None

    @property
    def contradicts(self) -> bool:
        """betfair-odds priced the same outcome and shows no edge over Kalshi.

        Only this blocks an entry in enforce mode. Missing data (no event,
        stale feed, suspension, thin book) does not: right after key events
        Betfair is often suspended, which is exactly when the edge exists.
        """
        return self.reason == "betfair_odds_disagrees"

    def as_dict(self) -> Dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value is not None}


def clean_name(name: Any) -> str:
    """Lower-case, accent-free, punctuation-free name for comparison."""
    text = unicodedata.normalize("NFD", str(name or "").lower())
    text = "".join(char for char in text if unicodedata.category(char) != "Mn")
    text = re.sub(r"\bst\.?\s", "saint ", text)
    text = re.sub(r"([a-z])\.", r"\1", text)
    text = re.sub(r"[^a-z0-9 ]", " ", text)
    return " ".join(token for token in text.split() if token not in _GENERIC_TOKENS)


def name_similarity(left: Any, right: Any) -> float:
    """Similarity of two team or player names in [0, 1].

    Tokens shared by both names say nothing on their own about which team
    is meant ("Manchester", "Williams"), so the tokens that differ decide:
    an abbreviation ("LA" for "Los Angeles", "N" for "Novak") agrees, two
    different words ("United" and "City") do not.
    """
    a, b = clean_name(left), clean_name(right)
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    words_a, words_b = a.split(), b.split()
    shared = set(words_a) & set(words_b)
    rest_a = [word for word in words_a if word not in shared]
    rest_b = [word for word in words_b if word not in shared]
    if not rest_a or not rest_b:
        return 0.9
    ratio = SequenceMatcher(None, a, b).ratio()
    if not shared:
        return ratio
    if _abbreviates(rest_a, rest_b) or _abbreviates(rest_b, rest_a):
        return max(ratio, 0.85)
    if SequenceMatcher(None, " ".join(rest_a), " ".join(rest_b)).ratio() < 0.6:
        return min(ratio, 0.5)
    return ratio


def _abbreviates(short: List[str], words: List[str]) -> bool:
    """True when ``short`` spells the initials of ``words`` ("la", "n y")."""
    letters = "".join(short)
    return len(letters) <= 3 and letters == "".join(word[0] for word in words)


def _parse_time(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def is_draw(runner: Any) -> bool:
    return "draw" in clean_name(runner).split()


class BetfairOddsVerifier:
    """Matches Pinnodds events to betfair-odds events and applies the edge rule."""

    def __init__(
        self, feed: Any, *, min_edge: float = 0.0, min_liquidity: float = 20.0,
        max_spread: float = 0.03, start_tolerance_minutes: float = 30.0,
        max_age_seconds: float = 45.0, clock=time.monotonic,
    ):
        self.feed = feed
        self.min_edge = min_edge
        self.min_liquidity = min_liquidity
        self.max_spread = max_spread
        self.start_tolerance_seconds = start_tolerance_minutes * 60
        self.max_age_seconds = max_age_seconds
        self.clock = clock
        # Pinnodds event id -> (feed, betfair-odds event id, team1 is Pinnacle home).
        self._matches: Dict[str, Tuple[str, str, bool]] = {}
        self.outcomes: Dict[str, int] = {}

    # Matching -----------------------------------------------------------

    def _candidates(self, feed: str, sport: str, pinnacle: Dict[str, Any]):
        starts = _parse_time(pinnacle.get("starts"))
        for event_id, event in self.feed.events(feed).items():
            if event.get("sport") != sport:
                continue
            opens = _parse_time(event.get("openTimestamp"))
            if starts is None or opens is None:
                continue
            if abs((opens - starts).total_seconds()) > self.start_tolerance_seconds:
                continue
            straight = min(name_similarity(pinnacle.get("home"), event.get("team1")),
                           name_similarity(pinnacle.get("away"), event.get("team2")))
            swapped = min(name_similarity(pinnacle.get("home"), event.get("team2")),
                          name_similarity(pinnacle.get("away"), event.get("team1")))
            score, home_is_team1 = max((straight, True), (swapped, False))
            if score >= _NAME_MATCH:
                yield score, event_id, home_is_team1

    def match_event(self, pinnacle: Dict[str, Any]) -> Tuple[Optional[Tuple[str, str, bool]], str]:
        """Return ((feed, event id, home_is_team1), reason) for a Pinnodds event."""
        sport = BETFAIR_ODDS_SPORTS.get(pinnacle.get("sport_id"))
        if sport is None:
            return None, "unsupported_sport"
        key = str(pinnacle.get("id") or pinnacle.get("event_id") or "")
        cached = self._matches.get(key)
        if cached and cached[1] in self.feed.events(cached[0]):
            return cached, "matched"
        # The strategy trades in-play only, so only the live feed is searched.
        candidates = sorted(self._candidates(LIVE_FEED, sport, pinnacle), reverse=True)
        if not candidates:
            return None, "no_betfair_odds_event"
        if len(candidates) > 1 and candidates[1][0] >= candidates[0][0] - 0.05:
            return None, "ambiguous_event"
        _score, event_id, home_is_team1 = candidates[0]
        match = (LIVE_FEED, event_id, home_is_team1)
        if key:
            self._matches[key] = match
        return match, "matched"

    # Market selection ---------------------------------------------------

    @staticmethod
    def _markets(event: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
        markets: Dict[str, List[Dict[str, Any]]] = {}
        for row in event.get("rows", {}).values():
            markets.setdefault(str(row.get("marketId")), []).append(row)
        return markets

    def _comparable_market(self, event: Dict[str, Any], outcome_count: int):
        """The winner market with the same outcomes as the Pinnacle moneyline."""
        preferred = ("MONEY_LINE", "MATCH_ODDS") if outcome_count == 2 else ("MATCH_ODDS",)
        for market_type in preferred:
            found = []
            for market_id, rows in self._markets(event).items():
                if rows[0].get("marketType") != market_type:
                    continue
                if any(float(row.get("handicap") or 0) != 0 for row in rows):
                    continue
                draws = sum(is_draw(row.get("runner")) for row in rows)
                if len(rows) == outcome_count and draws == (1 if outcome_count == 3 else 0):
                    found.append((market_id, rows))
            if len(found) == 1:
                return found[0]
            if len(found) > 1:
                return None
        return None

    @staticmethod
    def _runner(rows: List[Dict[str, Any]], role: str, team_name: Any):
        if role == "draw":
            draws = [row for row in rows if is_draw(row.get("runner"))]
            return draws[0] if len(draws) == 1 else None
        scored = sorted(
            ((name_similarity(team_name, row.get("runner")), index)
             for index, row in enumerate(rows) if not is_draw(row.get("runner"))),
            reverse=True,
        )
        if not scored or scored[0][0] < _NAME_MATCH:
            return None
        if len(scored) > 1 and scored[1][0] >= scored[0][0] - 0.05:
            return None
        return rows[scored[0][1]]

    def _no_vig_probability(self, rows: List[Dict[str, Any]], runner: Dict[str, Any]):
        """Normalized back/lay mid probability, or a rejection reason."""
        mids = {}
        for row in rows:
            back, lay = float(row.get("backOdds") or 0), float(row.get("layOdds") or 0)
            if back <= 1 or lay <= 1 or lay < back:
                return None, "incomplete_book"
            if float(row.get("backSize") or 0) < self.min_liquidity or \
                    float(row.get("laySize") or 0) < self.min_liquidity:
                return None, "thin_book"
            if 1 / back - 1 / lay > self.max_spread:
                return None, "wide_book"
            mids[id(row)] = (1 / back + 1 / lay) / 2
        return mids[id(runner)] / sum(mids.values()), "priced"

    # Verification -------------------------------------------------------

    def verify(
        self, pinnacle: Dict[str, Any], *, role: Optional[str], pinnacle_prob: float,
        ask_cents: int, bid_cents: Optional[int],
    ) -> VerificationResult:
        result = self._verify(pinnacle, role=role, pinnacle_prob=pinnacle_prob,
                              ask_cents=ask_cents, bid_cents=bid_cents)
        self.outcomes[result.reason] = self.outcomes.get(result.reason, 0) + 1
        return result

    def _verify(self, pinnacle, *, role, pinnacle_prob, ask_cents, bid_cents):
        base = {"pinnacle_prob": pinnacle_prob}
        if role not in {"home", "away", "draw"}:
            return VerificationResult(False, "unknown_outcome", **base)
        match, reason = self.match_event(pinnacle)
        if match is None:
            return VerificationResult(False, reason, **base)
        feed, event_id, home_is_team1 = match
        base.update(feed=feed, betfair_odds_event_id=event_id)
        age = self.feed.feed_age_seconds(feed)
        if age is not None:
            base["feed_age_seconds"] = age
        if age is None or age > self.max_age_seconds or self.feed.is_stale(feed):
            return VerificationResult(False, "stale_feed", **base)
        event = self.feed.events(feed).get(event_id)
        if event is None:
            return VerificationResult(False, "no_betfair_odds_event", **base)
        if str(event.get("status") or "").upper() == "SUSPENDED":
            return VerificationResult(False, "suspended", **base)
        outcome_count = int(pinnacle.get("outcome_count") or 2)
        market = self._comparable_market(event, outcome_count)
        if market is None:
            return VerificationResult(False, "no_comparable_market", **base)
        market_id, rows = market
        base.update(market_id=market_id, market_type=rows[0].get("marketType"))
        team_name = pinnacle.get(role) if role != "draw" else None
        runner = self._runner(rows, role, team_name)
        if runner is None:
            return VerificationResult(False, "runner_not_found", **base)
        betfair_odds_prob, reason = self._no_vig_probability(rows, runner)
        if betfair_odds_prob is None:
            return VerificationResult(False, reason, **base)
        base.update(betfair_odds_prob=betfair_odds_prob, divergence=betfair_odds_prob - pinnacle_prob)
        if bid_cents is None or not 0 < bid_cents < ask_cents < 100:
            return VerificationResult(False, "no_kalshi_quote", **base)
        # The same exit-adjusted edge the strategy uses, at betfair-odds' price.
        edge = betfair_odds_prob - ask_cents / 100 - (ask_cents - bid_cents) / 100
        base["betfair_odds_edge"] = edge
        if edge < self.min_edge:
            return VerificationResult(False, "betfair_odds_disagrees", **base)
        return VerificationResult(True, "verified", **base)

    def get_stats(self) -> Dict[str, Any]:
        return {"matched_events": len(self._matches), "outcomes": dict(self.outcomes)}
