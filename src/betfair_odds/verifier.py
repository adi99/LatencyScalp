"""Cross-check Pinnacle-derived entries against betfair-odds.

betfair-odds relays Betfair exchange prices, a second sharp price source.
Before a buy, the matching betfair-odds event's no-vig probability for the
same outcome must also show an edge over the Kalshi ask after the spread and
estimated round-trip Kalshi fees;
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
from collections import OrderedDict
import re
import math
import time
import unicodedata
from typing import Any, Dict, List, Optional, Tuple

from .feed import LIVE_FEED
from src.utils.liquidity_filter import FeeCalculator
from src.utils.runtime_timing import TimingWindow

# Pinnodds sport ids (src/pinnacle/sports.py) to betfair-odds sport names.
# Pinnodds sports betfair-odds does not cover (rugby, volleyball) have nothing
# to verify against: they return unsupported_sport, which is recorded but does
# not block in enforce mode (see covers_sport and LatencyBot._betfair_enforced).
BETFAIR_ODDS_SPORTS = {
    1: "soccer",
    2: "tennis",
    3: "basketball",
    4: "ice hockey",
    5: "american football",
    6: "baseball",
}



def covers_sport(sport_id: Any) -> bool:
    """Whether betfair-odds carries this Pinnodds sport at all.

    For sports it does not carry (rugby, volleyball) there is nothing to
    confirm against, so enforce mode does not apply to them.
    """
    if isinstance(sport_id, bool):
        return False
    try:
        return int(sport_id) in BETFAIR_ODDS_SPORTS
    except (TypeError, ValueError):
        return False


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
    betfair_odds_gross_edge: Optional[float] = None
    kalshi_round_trip_fee_per_contract: Optional[float] = None
    feed_age_seconds: Optional[float] = None
    quote_age_seconds: Optional[float] = None
    price_change_age_seconds: Optional[float] = None
    observation_age_seconds: Optional[float] = None
    commission_rate: Optional[float] = None
    verification_kind: Optional[str] = None
    suspension_reason: Optional[str] = None
    suspension_age_seconds: Optional[float] = None
    alert_suspension_gap_seconds: Optional[float] = None

    @property
    def price_verified(self) -> bool:
        return self.verified and self.verification_kind == "price"

    @property
    def incident_supported(self) -> bool:
        return self.verified and self.verification_kind == "incident"

    @property
    def contradicts(self) -> bool:
        """betfair-odds priced the same outcome and shows no edge over Kalshi.

        This classifies disagreement for reporting. Enforce mode requires
        verified=True and also blocks missing or unusable data.
        """
        return self.reason == "betfair_odds_disagrees"

    def as_dict(self) -> Dict[str, Any]:
        return {**{key: value for key, value in asdict(self).items() if value is not None},
                "price_verified": self.price_verified, "incident_supported": self.incident_supported}


def clean_name(name: Any) -> str:
    """Lower-case, accent-free, punctuation-free name for comparison."""
    text = unicodedata.normalize("NFD", str(name or "").lower())
    text = "".join(char for char in text if unicodedata.category(char) != "Mn")
    text = re.sub(r"\bst\.?\s", "saint ", text)
    text = re.sub(r"([a-z])\.", r"\1", text)
    text = re.sub(r"[^a-z0-9 ]", " ", text)
    return " ".join(token for token in text.split() if token not in _GENERIC_TOKENS)


def _name_identity(name: Any, entity_type: Optional[str] = None) -> Tuple[str, frozenset[str]]:
    """Separate explicit squad qualifiers from the fuzzy-comparable name.

    Missing qualifiers never imply equivalence. Keep age groups distinct;
    recognize spelling variants without letting shared qualifiers boost the
    similarity of otherwise unrelated teams. Sport context preserves player
    initials while interpreting short team suffixes as squad qualifiers.
    """
    text = clean_name(name)
    qualifiers: set[str] = set()

    def age(match):
        qualifiers.add("age:" + str(int(match.group(1))))
        return " "

    text = re.sub(r"\b(?:u|under)\s*(\d{1,2})\b", age, text)
    patterns = (
        ("women", r"\b(?:women(?:\s+s)?|womens|woman|ladies|female|wfc)\b"),
        ("men", r"\b(?:men(?:\s+s)?|mens|male)\b"),
        ("youth", r"\b(?:youth|junior|juniors)\b"),
        ("academy", r"\bacademy\b"),
        ("reserves", r"\b(?:reserve|reserves|res)\b"),
        ("squad:2", r"\bii$"),
        ("squad:3", r"\biii$"),
    )
    # Parenthesized W is a squad label; an unadorned W may be a player initial.
    if re.search(r"\(\s*w\s*\)", str(name), re.IGNORECASE):
        qualifiers.add("women")
        text = re.sub(r"\bw\b", " ", text)
    for qualifier, pattern in patterns:
        if re.search(pattern, text):
            qualifiers.add(qualifier)
            text = re.sub(pattern, " ", text)
    if entity_type != "player":
        # In team names these suffixes identify a different squad. Without
        # context, keep them distinct rather than assuming a player initial.
        short = {"b": "squad:2", "c": "squad:3", "w": "women", "m": "men"}
        words = text.split()
        while words and words[-1] in short:
            qualifiers.add(short[words.pop()])
        text = " ".join(words)
    return " ".join(text.split()), frozenset(qualifiers)


def name_similarity(left: Any, right: Any, *, entity_type: Optional[str] = None) -> float:
    """Similarity of two team or player names in [0, 1].

    Tokens shared by both names say nothing on their own about which team
    is meant ("Manchester", "Williams"), so the tokens that differ decide:
    an abbreviation ("LA" for "Los Angeles", "N" for "Novak") agrees, two
    different words ("United" and "City") do not.
    """
    a, qualifiers_a = _name_identity(left, entity_type)
    b, qualifiers_b = _name_identity(right, entity_type)
    if qualifiers_a != qualifiers_b:
        return 0.0
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    words_a, words_b = a.split(), b.split()
    shared = set(words_a) & set(words_b)
    rest_a = [word for word in words_a if word not in shared]
    rest_b = [word for word in words_b if word not in shared]
    if not rest_a or not rest_b:
        if entity_type == "player" and all(len(word) == 1 for word in (rest_a or rest_b)):
            return 0.0  # A bare surname cannot confirm a particular initial.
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


# The Draw's selection id in MATCH_ODDS on every soccer event
# (https://betfair-odds.com/docs, cross-market participant identity).
MATCH_ODDS_DRAW_RUNNER_ID = 58805


def match_odds_layout(rows: List[Dict[str, Any]], outcome_count: int) -> Optional[Dict[int, Dict[str, Any]]]:
    """Rows of a MATCH_ODDS market keyed by ``sortPriority``, or None.

    betfair-odds documents the structure: priorities 1 and 2 are the two
    participants in event-name order (``team1``, ``team2``) and 3 is the Draw.
    A market that does not follow it exactly is not guessed through.
    """
    layout: Dict[int, Dict[str, Any]] = {}
    for row in rows:
        priority = row.get("sortPriority")
        if type(priority) not in (int, float) or priority != int(priority) or int(priority) in layout:
            return None
        layout[int(priority)] = row
    if set(layout) != ({1, 2, 3} if outcome_count == 3 else {1, 2}):
        return None
    for priority in (1, 2):
        participant = layout[priority]
        if is_draw(participant.get("runner")) or participant.get("runnerId") == MATCH_ODDS_DRAW_RUNNER_ID:
            return None
    if outcome_count == 3:
        draw = layout[3]
        if draw.get("runnerId") != MATCH_ODDS_DRAW_RUNNER_ID and not is_draw(draw.get("runner")):
            return None
    return layout


class BetfairOddsVerifier:
    """Matches Pinnodds events to betfair-odds events and applies the edge rule."""

    def __init__(
        self, feed: Any, *, min_edge: float = 0.0, min_liquidity: float = 20.0,
        max_spread: float = 0.03, start_tolerance_minutes: float = 30.0,
        max_age_seconds: float = 45.0, max_quote_age_seconds: float = 5.0, commission_rate: float = 0.0, clock=time.monotonic,
        suspension_confirmation: bool = True, suspension_window_seconds: float = 3.0,
        wall_clock=time.time,
    ):
        if not math.isfinite(commission_rate) or not 0 <= commission_rate < 1:
            raise ValueError("commission_rate must be finite and in [0, 1)")
        if not math.isfinite(suspension_window_seconds) or not 0 < suspension_window_seconds <= 30:
            raise ValueError("suspension_window_seconds must be finite and in (0, 30]")
        self.suspension_confirmation = suspension_confirmation
        self.suspension_window_seconds = suspension_window_seconds
        self.wall_clock = wall_clock
        self.commission_rate = commission_rate
        self.feed = feed
        self.min_edge = min_edge
        self.min_liquidity = min_liquidity
        self.max_spread = max_spread
        self.start_tolerance_seconds = start_tolerance_minutes * 60
        if not math.isfinite(max_quote_age_seconds) or max_quote_age_seconds <= 0:
            raise ValueError("max_quote_age_seconds must be finite and positive")
        self.max_age_seconds = max_age_seconds
        self.max_quote_age_seconds = max_quote_age_seconds
        self.clock = clock
        self._default_fee_calculator = FeeCalculator()
        # Last successful matches for statistics, never an authority for reuse.
        # Pinnodds event id -> (feed, betfair-odds event id, team1 is Pinnacle home).
        self._matches: Dict[str, Tuple[str, str, bool]] = {}
        self.outcomes: Dict[str, int] = {}
        self._match_cache = OrderedDict()
        self._verification_timing = TimingWindow()
        self.match_cache_hits = 0

    # Matching -----------------------------------------------------------

    def _candidates(self, feed: str, sport: str, pinnacle: Dict[str, Any], event_ids=None):
        entity_type = "player" if sport == "tennis" else "team"
        starts = _parse_time(pinnacle.get("starts"))
        board = self.feed.events(feed)
        for event_id in board if event_ids is None else event_ids:
            event = board[event_id]
            if event.get("sport") != sport:
                continue
            opens = _parse_time(event.get("openTimestamp"))
            if starts is None or opens is None:
                continue
            if abs((opens - starts).total_seconds()) > self.start_tolerance_seconds:
                continue
            straight = min(name_similarity(pinnacle.get("home"), event.get("team1"), entity_type=entity_type),
                           name_similarity(pinnacle.get("away"), event.get("team2"), entity_type=entity_type))
            swapped = min(name_similarity(pinnacle.get("home"), event.get("team2"), entity_type=entity_type),
                          name_similarity(pinnacle.get("away"), event.get("team1"), entity_type=entity_type))
            score, home_is_team1 = max((straight, True), (swapped, False))
            if score >= _NAME_MATCH:
                yield score, event_id, home_is_team1

    def match_event(self, pinnacle: Dict[str, Any]) -> Tuple[Optional[Tuple[str, str, bool]], str]:
        """Return ((feed, event id, home_is_team1), reason) for a Pinnodds event."""
        key = str(pinnacle.get("id") or pinnacle.get("event_id") or "")
        self._matches.pop(key, None)
        sport = BETFAIR_ODDS_SPORTS.get(pinnacle.get("sport_id"))
        if sport is None:
            return None, "unsupported_sport"
        event_ids = None
        cache_key = None
        starts = _parse_time(pinnacle.get("starts"))
        window = getattr(self.feed, "candidate_window", None)
        if window is not None and starts is not None:
            version, event_ids = window(sport, starts.timestamp(), self.start_tolerance_seconds)
            cache_key = (version, sport, starts, str(pinnacle.get("home")), str(pinnacle.get("away")), self.start_tolerance_seconds)
        if cache_key is not None and cache_key in self._match_cache:
            self.match_cache_hits += 1
            candidates = self._match_cache[cache_key]
            self._match_cache.move_to_end(cache_key)
        else:
            candidates = sorted(self._candidates(LIVE_FEED, sport, pinnacle, event_ids), reverse=True)
            if cache_key is not None:
                self._match_cache[cache_key] = candidates[:2]
                if len(self._match_cache) > 2048:
                    self._match_cache.popitem(last=False)
        if not candidates:
            return None, "no_betfair_odds_event"
        if len(candidates) > 1 and candidates[1][0] >= candidates[0][0] - 0.05:
            return None, "ambiguous_event"
        _score, event_id, home_is_team1 = candidates[0]
        match = (LIVE_FEED, event_id, home_is_team1)
        if key:
            self._matches[key] = match
            if len(self._matches) > 2048:
                self._matches.pop(next(iter(self._matches)))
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
                if any(type(row.get("handicap")) not in (int, float) or row["handicap"] != 0 for row in rows):
                    continue
                if market_type == "MATCH_ODDS":
                    # Structure, not display names, identifies the outcomes.
                    if match_odds_layout(rows, outcome_count) is not None:
                        found.append((market_id, rows))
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
    def _runner(rows: List[Dict[str, Any]], role: str, team_name: Any, *, entity_type: Optional[str] = None):
        if role == "draw":
            draws = [row for row in rows if is_draw(row.get("runner"))]
            return draws[0] if len(draws) == 1 else None
        scored = sorted(
            ((name_similarity(team_name, row.get("runner"), entity_type=entity_type), index)
             for index, row in enumerate(rows) if not is_draw(row.get("runner"))),
            reverse=True,
        )
        if not scored or scored[0][0] < _NAME_MATCH:
            return None
        if len(scored) > 1 and scored[1][0] >= scored[0][0] - 0.05:
            return None
        return rows[scored[0][1]]

    @classmethod
    def _select_runner(cls, rows, role, team_name, *, market_type, home_is_team1, outcome_count,
                       entity_type: Optional[str] = None):
        """Return (runner row, reason); the row is None when it cannot be identified.

        MATCH_ODDS runners are chosen by the documented ``sortPriority`` rule
        and must agree with the runner-name match, so neither a misordered
        market nor a fuzzy name alone can select an outcome. Other markets
        (``MONEY_LINE``) have no documented ordering and use names only.
        """
        if market_type != "MATCH_ODDS":
            runner = cls._runner(rows, role, team_name, entity_type=entity_type)
            return runner, "matched" if runner is not None else "runner_not_found"
        layout = match_odds_layout(rows, outcome_count)
        if layout is None:
            return None, "runner_not_found"
        if role == "draw":
            return (layout[3], "matched") if outcome_count == 3 else (None, "runner_not_found")
        team1_role = "home" if home_is_team1 else "away"
        structural = layout[1] if role == team1_role else layout[2]
        named = cls._runner(rows, role, team_name, entity_type=entity_type)
        if named is None:
            return None, "runner_not_found"
        if named is not structural:
            return None, "runner_order_mismatch"
        return structural, "matched"

    def _no_vig_probability(self, rows: List[Dict[str, Any]], runner: Dict[str, Any]):
        """Normalize commission-adjusted back/lay break-even midpoints.

        Quotes exclude commission. Model a standalone back/lay bet with
        commission on winnings; actual commission is netted per market.
        This is a probability estimate, not an exact recovery of fair odds.
        """
        mids = {}
        for row in rows:
            try:
                if any(isinstance(row.get(field), bool) for field in ("backOdds", "layOdds")):
                    return None, "incomplete_book"
                back, lay = float(row.get("backOdds") or 0), float(row.get("layOdds") or 0)
            except (TypeError, ValueError, OverflowError):
                return None, "incomplete_book"
            if not math.isfinite(back) or not math.isfinite(lay) or back <= 1 or lay <= 1 or lay < back:
                return None, "incomplete_book"
            sizes = []
            for field in ("backSize", "laySize"):
                value = row.get(field)
                if isinstance(value, bool):
                    return None, "invalid_liquidity"
                try:
                    size = float(value)
                except (TypeError, ValueError, OverflowError):
                    return None, "invalid_liquidity"
                if not math.isfinite(size) or size < 0:
                    return None, "invalid_liquidity"
                sizes.append(size)
            if any(size < self.min_liquidity for size in sizes):
                return None, "thin_book"
            if 1 / back - 1 / lay > self.max_spread:
                return None, "wide_book"
            commission = self.commission_rate
            back_probability = 1 / (1 + (back - 1) * (1 - commission))
            lay_probability = (1 - commission) / (lay - commission)
            mids[id(row)] = (back_probability + lay_probability) / 2
        return mids[id(runner)] / sum(mids.values()), "priced"

    # Verification -------------------------------------------------------

    def verify(
        self, pinnacle: Dict[str, Any], *, role: Optional[str], pinnacle_prob: float,
        ask_cents: int, bid_cents: Optional[int],
        size: Optional[int] = None, ticker: Optional[str] = None,
        fee_calculator=None, price_only=False,
    ) -> VerificationResult:
        started = time.perf_counter()
        try:
            result = self._verify(pinnacle, role=role, pinnacle_prob=pinnacle_prob,
                                  ask_cents=ask_cents, bid_cents=bid_cents,
                                  size=size, ticker=ticker, fee_calculator=fee_calculator, price_only=price_only)
        finally:
            self._verification_timing.add((time.perf_counter() - started) * 1000)
        self.outcomes[result.reason] = self.outcomes.get(result.reason, 0) + 1
        return result

    def _suspension_confirmation(self, pinnacle, event, market_id, role, base):
        """Corroborate a recent incident, without pricing the suspended book."""
        if (not self.suspension_confirmation
                or event.get("_market_in_play", {}).get(market_id) is not True
                or pinnacle.get("liveStatus") != 1):
            return VerificationResult(False, "suspended", **base)
        incident = event.get("_market_suspensions", {}).get(market_id)
        drop = pinnacle.get("pinnodds_drop")
        if not incident or not isinstance(drop, dict) or pinnacle.get("source") != "pinnodds_sse_drop":
            return VerificationResult(False, "suspension_unpaired", **base)
        reason = incident.get("reason")
        if reason and any(word in str(reason).lower() for word in ("unavailable", "non in play", "non-in-play")):
            return VerificationResult(False, "suspension_operational", **base)
        side = str(drop.get("outcome", drop.get("side", ""))).lower()
        if (side != role or isinstance(drop.get("period"), bool)
                or drop.get("period", 0) not in (0, "0")):
            return VerificationResult(False, "suspension_unpaired", **base)
        try:
            before = drop.get("from_price", drop.get("from"))
            after = drop.get("to_price", drop.get("to"))
            if isinstance(before, bool) or isinstance(after, bool) or not 1 < float(after) < float(before) < float("inf"):
                raise ValueError("Not a price drop")
            times = []
            for field in ("source_updated_at", "alerted"):
                if field in drop:
                    raw = drop[field]
                    if isinstance(raw, bool):
                        raise ValueError("Invalid timestamp")
                    stamp = float(raw)
                    times.append(stamp / 1000 if stamp > 10_000_000_000 else stamp)
            if "age_s" in drop:
                raw_age = drop["age_s"]
                age = float(raw_age)
                if isinstance(raw_age, bool) or not math.isfinite(age) or age < 0:
                    raise ValueError("Invalid age")
                times.append(float(drop["received_at"]) - age)
            if not times or any(not math.isfinite(stamp) or stamp <= 0 for stamp in times):
                raise ValueError("Missing source time")
            alert_time = min(times)
            now = self.wall_clock()
            if any(stamp > now for stamp in times):
                raise ValueError("Future alert timestamp")
            source_age = now - float(incident["published_at"])
            receipt_age = self.feed.clock() - float(incident["observed_at"])
            alert_age = now - alert_time
            gap = abs(alert_time - float(incident["published_at"]))
            ages = (source_age, receipt_age, alert_age, gap)
            if any(not math.isfinite(age) or not 0 <= age <= self.suspension_window_seconds for age in ages):
                return VerificationResult(False, "suspension_expired", **base)
        except (TypeError, ValueError, KeyError, OverflowError):
            return VerificationResult(False, "suspension_unpaired", **base)
        return VerificationResult(True, "verified_suspension", **base,
                                  verification_kind="incident", suspension_reason=reason,
                                  suspension_age_seconds=max(source_age, receipt_age),
                                  alert_suspension_gap_seconds=gap)

    def _verify(self, pinnacle, *, role, pinnacle_prob, ask_cents, bid_cents,
                size, ticker, fee_calculator, price_only=False):
        base = {"pinnacle_prob": pinnacle_prob, "commission_rate": self.commission_rate}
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
        outcome_count = int(pinnacle.get("outcome_count") or 2)
        market = self._comparable_market(event, outcome_count)
        if market is None:
            return VerificationResult(False, "no_comparable_market", **base)
        market_id, rows = market
        base.update(market_id=market_id, market_type=rows[0].get("marketType"))
        if (event.get("_market_in_play", {}).get(market_id) is False
                or event.get("_unscoped_market_in_play") is False
                or ("_market_in_play" not in event and event.get("inPlay") is False)):
            return VerificationResult(False, "market_not_in_play", **base)
        if event.get("_unscoped_market_status"):
            return VerificationResult(False, "market_status_unknown", **base)
        status = event.get("_market_status", {}).get(market_id)
        if status == "SUSPENDED":
            if (not math.isfinite(pinnacle_prob) or not 0 < pinnacle_prob < 1):
                return VerificationResult(False, "invalid_pinnacle_probability", **base)
            if bid_cents is None or not 0 < bid_cents < ask_cents < 100:
                return VerificationResult(False, "no_kalshi_quote", **base)
            return self._suspension_confirmation(pinnacle, event, market_id, role, base)
        if status is not None and status != "OPEN":
            return VerificationResult(False, "market_not_open", **base)
        base["observation_age_seconds"] = self.feed.observation_age_seconds(feed, event_id, rows)
        quote_age = self.feed.quote_age_seconds(feed, event_id, rows)
        price_age = getattr(self.feed, "price_change_age_seconds", None)
        if price_age is not None:
            base["price_change_age_seconds"] = price_age(feed, event_id, rows)
        if quote_age is not None:
            base["quote_age_seconds"] = quote_age
        if quote_age is None or not math.isfinite(quote_age) or quote_age < 0 or quote_age > self.max_quote_age_seconds:
            return VerificationResult(False, "stale_quote", **base)
        team_name = pinnacle.get(role) if role != "draw" else None
        runner, runner_reason = self._select_runner(
            rows, role, team_name, market_type=rows[0].get("marketType"),
            home_is_team1=home_is_team1, outcome_count=outcome_count,
            entity_type="player" if pinnacle.get("sport_id") == 2 else "team")
        if runner is None:
            return VerificationResult(False, runner_reason, **base)
        betfair_odds_prob, reason = self._no_vig_probability(rows, runner)
        if betfair_odds_prob is None:
            return VerificationResult(False, reason, **base)
        base.update(betfair_odds_prob=betfair_odds_prob, divergence=betfair_odds_prob - pinnacle_prob)
        if price_only:
            # A current quote can support an exit without a buying edge.
            # Suspended markets never reach this price-evidence branch.
            return VerificationResult(True, 'verified', **base, verification_kind='price')
        if bid_cents is None or not 0 < bid_cents < ask_cents < 100:
            return VerificationResult(False, "no_kalshi_quote", **base)
        # The same exit-adjusted edge the strategy uses, at betfair-odds' price.
        edge = betfair_odds_prob - ask_cents / 100 - (ask_cents - bid_cents) / 100
        base["betfair_odds_gross_edge"] = edge
        exit_price = min(99, max(1, round(ask_cents + edge * 100)))
        calculator = fee_calculator if fee_calculator is not None else self._default_fee_calculator
        net_edge = calculator.adjust_edge_for_fees(
            edge=edge, price=ask_cents, size=size, side="yes",
            exit_price=exit_price, ticker=ticker,
        )
        base["kalshi_round_trip_fee_per_contract"] = edge - net_edge
        edge = net_edge
        base["betfair_odds_edge"] = edge
        # Absolute tolerance only: 1e-12 dollars per contract absorbs binary
        # arithmetic residue at break-even without a size-dependent allowance.
        if edge < self.min_edge and not math.isclose(edge, self.min_edge, rel_tol=0.0, abs_tol=1e-12):
            return VerificationResult(False, "betfair_odds_disagrees", **base)
        return VerificationResult(True, "verified", **base, verification_kind="price")

    def get_stats(self) -> Dict[str, Any]:
        return {"matched_events": len(self._matches), "outcomes": dict(self.outcomes),
                "match_cache_hits": self.match_cache_hits, "match_cache_size": len(self._match_cache),
                "verification_ms": self._verification_timing.report()}
