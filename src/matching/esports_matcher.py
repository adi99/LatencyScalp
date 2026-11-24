"""Local matching for esports, which SportsMeld does not support.

``SportsMeldMatcher`` asks this resolver instead of SportsMeld for the sports
in ``LOCALLY_MATCHED_SPORTS``. It answers the same two questions, which Kalshi
game an event is and which Kalshi outcome each team is, and everything else
(batching, caching, the start-time limit, contested games, rejection reasons,
index rebuilds) is the matcher's own.

The rules are deliberately strict, because a wrong match is a wrong-direction
trade:

- The title is already fixed: each esports title is its own sport, so a CS2
  event is only ever compared with Kalshi CS2 games.
- Team names must be equal after normalization: case, accents, punctuation,
  spacing, and the generic words in ``GENERIC_WORDS`` are ignored. Nothing is
  fuzzy-matched, and squad words such as Academy, Junior or NXT are kept, so
  "MOUZ NXT" never matches "MOUZ".
- A title word Kalshi appends to a name in that title's games ("DENDELE CS")
  is ignored when it is the name's last word.
- Names that differ otherwise only match through the operator's alias file.
- Both teams must each match exactly one, different, outcome.
- A Kalshi game with an exact start must start within the matcher's limit of
  Pinnacle's start (the same teams often meet again days later).
"""

import json
import re
import unicodedata
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from src.matching.sports import ESPORTS_TITLE_TAGS
from src.utils.logger import get_logger

logger = get_logger(__name__)

# Words teams add or drop freely between feeds ("G2 Esports" / "G2",
# "Team Liquid" / "Liquid"). Never words that tell squads apart.
GENERIC_WORDS = frozenset({"esports", "esport", "gaming", "team", "club", "the"})

MAX_ALIAS_FILE_BYTES = 1024 * 1024

# Alias files name teams without saying which title they play.
ALL_TITLE_TAGS = frozenset().union(*ESPORTS_TITLE_TAGS.values())


def team_key(name: Any, title_tags: frozenset = frozenset()) -> str:
    """Reduce a team name to the form two feeds' spellings are compared in.

    ``title_tags`` are the title words to ignore as the last word of a longer
    name ("DENDELE CS" is "DENDELE" in a CS2 game).
    """
    text = unicodedata.normalize("NFKD", str(name or ""))
    text = "".join(ch for ch in text if not unicodedata.combining(ch)).casefold()
    text = re.sub(r"\be[\s\-.]?sports?\b", "esports", text).replace("&", " and ")
    words = re.findall(r"[^\W_]+", text)
    if len(words) > 1 and words[-1] in title_tags:
        words = words[:-1]
    meaningful = [word for word in words if word not in GENERIC_WORDS]
    # A name made only of generic words ("Team Gaming") keeps them.
    return "".join(meaningful or words)


class TeamAliases:
    """Operator-maintained groups of names that are the same team, from a JSON file.

    Format: ``{"version": 1, "teams": [["Natus Vincere", "NAVI"], ...]}``.
    The file is re-read when it changes. An invalid file is ignored as a
    whole (logged as an error): aliases only ever add matches, so without
    them names simply have to be equal. ``generation`` counts changes to the
    loaded aliases, so decisions made with older aliases can be discarded.
    """

    def __init__(self, path: Optional[str] = None):
        self.path = Path(path) if path else None
        self._stamp: Optional[Tuple[int, int]] = None
        self._canonical: Dict[str, str] = {}
        self.generation = 0

    def canonical(self, key: str) -> str:
        self._load()
        return self._canonical.get(key, key)

    def refresh(self) -> int:
        """Re-read the file if it changed; return the current generation."""
        self._load()
        return self.generation

    def _set(self, canonical: Dict[str, str]) -> None:
        if canonical != self._canonical:
            self.generation += 1
        self._canonical = canonical

    def _load(self) -> None:
        if self.path is None:
            return
        try:
            stat = self.path.stat()
        except OSError:
            self._stamp = None
            self._set({})
            return
        stamp = (stat.st_mtime_ns, stat.st_size)
        if stamp == self._stamp:
            return
        self._stamp = stamp
        try:
            if stat.st_size > MAX_ALIAS_FILE_BYTES:
                raise ValueError("file too large")
            self._set(self._parse(json.loads(self.path.read_text(encoding="utf-8"))))
            logger.info(f"Loaded {len(self._canonical)} esports team aliases from {self.path}")
        except (OSError, ValueError, TypeError, AttributeError) as error:
            self._set({})
            logger.error(f"Ignoring esports team aliases in {self.path}: {error}")

    @staticmethod
    def _parse(data: Any) -> Dict[str, str]:
        if not isinstance(data, dict) or data.get("version") != 1 or not isinstance(data.get("teams"), list):
            raise ValueError('expected {"version": 1, "teams": [[name, ...], ...]}')
        canonical: Dict[str, str] = {}
        for group in data["teams"]:
            if not isinstance(group, list) or len(group) < 2 or not all(isinstance(n, str) for n in group):
                raise ValueError("each team must be a list of at least two names")
            keys = [team_key(name, ALL_TITLE_TAGS) for name in group]
            if not all(keys):
                raise ValueError(f"a name in {group} has no letters or digits")
            for key in keys:
                # One spelling in two groups would join two different teams.
                if canonical.get(key, keys[0]) != keys[0]:
                    raise ValueError(f"{key!r} appears in more than one team")
                canonical[key] = keys[0]
        return canonical


class EsportsResolver:
    """Answers the matcher's event and side questions for esports, without any network call."""

    def __init__(self, aliases: Optional[TeamAliases] = None, *, max_start_delta_seconds: float):
        self.aliases = aliases or TeamAliases()
        self.max_start_delta_seconds = max_start_delta_seconds
        self.stats: Dict[str, int] = {"event_checks": 0, "name_mismatches": 0, "start_mismatches": 0}
        # Events whose only name matches were games too far from Pinnacle's start.
        self._start_mismatched: Set[str] = set()

    def key(self, name: Any, sport: Optional[str] = None) -> str:
        return self.aliases.canonical(team_key(name, ESPORTS_TITLE_TAGS.get(sport, frozenset())))

    def start_mismatched(self, event_id: str) -> bool:
        """Whether the event's last check found its teams only in games at another time."""
        return event_id in self._start_mismatched

    def match_events(self, events: Iterable[Any], candidates: Dict[str, List[Any]]) -> Dict[str, Set[str]]:
        """Pinnacle event id -> representative tickers of the candidate games it is.

        Several matches are returned as they are, for the matcher to reject as
        ambiguous; none means no match.
        """
        matches: Dict[str, Set[str]] = {}
        for event in events:
            self.stats["event_checks"] += 1
            event_id = event.identity.event_id
            found: Set[str] = set()
            too_far = False
            for representative, group in candidates.items():
                fixture = group[0]
                if self.sides(event, fixture) is None:
                    continue
                # Same-name games on one day are separated by start time later;
                # a single game far from Pinnacle's start is another meeting.
                if len(group) == 1 and self._start_too_far(event, fixture):
                    too_far = True
                    continue
                found.add(representative)
            # The matcher reports these as start_time_mismatch, not no_match:
            # the names matched, so no alias would help.
            self._start_mismatched.discard(event_id)
            if not found and too_far:
                self.stats["start_mismatches"] += 1
                self._start_mismatched.add(event_id)
            elif not found:
                self.stats["name_mismatches"] += 1
            matches[event_id] = found
        return matches

    def sides(self, event: Any, fixture: Any) -> Optional[Tuple[int, int]]:
        """(home outcome index, away outcome index), or None unless both are certain."""
        sport = getattr(fixture, "sport", None)
        outcome_keys = [self.key(name, sport) for name in fixture.outcome_names]
        if not all(outcome_keys) or outcome_keys[0] == outcome_keys[1]:
            return None
        home = self._single(self.key(event.identity.home_name, sport), outcome_keys)
        away = self._single(self.key(event.identity.away_name, sport), outcome_keys)
        if home is None or away is None or home == away:
            return None
        return home, away

    @staticmethod
    def _single(key: str, outcome_keys: List[str]) -> Optional[int]:
        indexes = [index for index, outcome in enumerate(outcome_keys) if key and outcome == key]
        return indexes[0] if len(indexes) == 1 else None

    def _start_too_far(self, event: Any, fixture: Any) -> bool:
        starts = event.identity.starts_utc
        if starts is None or not fixture.start_time_exact or fixture.start_time_utc is None:
            return False
        return abs((fixture.start_time_utc - starts).total_seconds()) > self.max_start_delta_seconds

    def get_stats(self) -> Dict[str, int]:
        return dict(self.stats)
