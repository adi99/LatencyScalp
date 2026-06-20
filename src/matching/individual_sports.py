"""Helpers for title/ticker participant matching."""

import hashlib
import re
import unicodedata
from typing import List, Optional, Tuple


TENNIS_CANONICAL_SPORT = "KXTENNIS"

TENNIS_SERIES = {
    "KXTENNIS",
    "KXTENNISGAME",
    "KXTENNISSET",
    "KXATPMATCH",
    "KXWTAMATCH",
    "KXATPTOUR",
    "KXWTATOUR",
    "KXUSOPENTENNIS",
    "KXWIMBLEDON",
    "KXFRENCHOPEN",
    "KXAUSTRALIANOPEN",
}

TENNIS_SERIES_PREFIXES = (
    "KXTENNIS",
    "KXATP",
    "KXWTA",
    "KXUSO",
    "KXWIMBLEDON",
    "KXFRENCH",
    "KXAUSTRALIAN",
)

SPORT_SERIES_PREFIX_GROUPS = {
    "KXTENNIS": TENNIS_SERIES_PREFIXES,
    "KXUFC": ("KXUFC", "KXMMA", "KXDWCS"),
    "KXBOXING": ("KXBOXING", "KXFLOYD", "KXFURY", "KXPAUL"),
    "KXGOLF": (
        "KXGOLF",
        "KXPGA",
        "KXLIV",
        "KXMASTERS",
        "KXRYDER",
        "KXTHEOPEN",
        "KXUSOPEN",
        "KXPRESCUP",
        "KXTGL",
        "KXDPWORLDTOUR",
    ),
    "KXRUGBY": ("KXRUGBY", "KXNRL", "KXSIXNATIONS", "KXGREYCUP"),
    "KXESPORTS": (
        "KXESPORTS",
        "KXCS2",
        "KXCSGO",
        "KXLOL",
        "KXLEAGUE",
        "KXDOTA",
        "KXVALORANT",
        "KXVAL",
        "KXROCKETLEAGUE",
        "KXOW",
        "KXOVERWATCH",
        "KXCOD",
        "KXR6",
        "KXPUBG",
    ),
    "KXCRICKET": (
        "KXCRICKET",
        "KXIPL",
        "KXT20",
        "KXODI",
        "KXTESTMATCH",
        "KXCOUNTYCHAMP",
        "KXWPL",
        "KXWT20",
    ),
    "KXIPL": ("KXIPL",),
    "KXNBA": (
        "KXNBA",
        "KXWNBA",
        "KXNCAAMB",
        "KXNCAAWB",
        "KXEUROLEAGUE",
        "KXBBL",
        "KXNBL",
        "KXKBL",
        "KXVTB",
        "KXACB",
        "KXCBAGAME",
    ),
    "KXNFL": ("KXNFL", "KXNCAAF", "KXUFL", "KXAFLGAME"),
    "KXMLB": ("KXMLB", "KXNPB", "KXKBO", "KXNCAABASEBALL", "KXWBC"),
    "KXNHL": ("KXNHL", "KXAHL", "KXKHL", "KXIIHF", "KXNCAAHOCKEY"),
    "KXEPLGAME": (
        "KXEPL",
        "KXLALIGA",
        "KXBUNDESLIGA",
        "KXSERIEA",
        "KXMLS",
        "KXUCL",
        "KXUEL",
        "KXUECL",
        "KXUEFA",
        "KXWCGAME",
        "KXWC",
        "KXFIFA",
        "KXLIGUE1",
        "KXLIGAMX",
        "KXNWSL",
        "KXBRASILEIRO",
        "KXEREDIVISIE",
        "KXINTLFRIENDLY",
    ),
    "KXMOTORSPORT": ("KXF1", "KXNASCAR", "KXINDYCAR", "KXMOTOGP"),
    "KXLACROSSE": ("KXLAX", "KXPLL", "KXNCAALAX"),
    "KXCHESS": ("KXCHESS", "KXFIDE", "KXNORWAYCHESS", "KXSPEEDCHESS"),
    "KXDARTS": ("KXDARTS", "KXPREMDARTS"),
    "KXOTHER": ("KXCYCLING", "KXSAILGP", "KXSUMO", "KXWSOP"),
}

TITLE_MATCH_SPORTS = set(SPORT_SERIES_PREFIX_GROUPS)


def is_tennis_series(series_ticker: Optional[str]) -> bool:
    """Return True when a Kalshi series ticker is tennis-related."""
    if not series_ticker:
        return False

    series = str(series_ticker).upper()
    if series in TENNIS_SERIES:
        return True

    if "TENNIS" in series:
        return True

    return series.startswith(TENNIS_SERIES_PREFIXES)


def is_tennis_sport(sport: Optional[str]) -> bool:
    """Return True when a normalized sport should use tennis player matching."""
    return is_tennis_series(sport)


def series_matches_sport(normalized_sport: Optional[str], series_ticker: Optional[str]) -> bool:
    """Return True when a Kalshi series belongs to the normalized sport family."""
    if not normalized_sport or not series_ticker:
        return False

    sport = str(normalized_sport).upper()
    series = str(series_ticker).upper()

    if sport == series:
        return True

    for canonical, prefixes in SPORT_SERIES_PREFIX_GROUPS.items():
        if sport == canonical or sport.startswith(prefixes):
            return series.startswith(prefixes)

    return False


def canonical_sports_for_series(series_ticker: Optional[str]) -> List[str]:
    """Return canonical sport keys that should alias this Kalshi series in Tier 1 lookups."""
    if not series_ticker:
        return []

    series = str(series_ticker).upper()
    canonicals: List[str] = []

    for canonical, prefixes in SPORT_SERIES_PREFIX_GROUPS.items():
        if series == canonical or series.startswith(prefixes):
            if canonical not in canonicals:
                canonicals.append(canonical)

    return canonicals


def supports_title_participant_matching(sport: Optional[str]) -> bool:
    """Return True when this sport family can use title/ticker participant matching."""
    if not sport:
        return False

    sport_upper = str(sport).upper()
    if sport_upper in TITLE_MATCH_SPORTS:
        return True

    return any(sport_upper.startswith(prefixes) for prefixes in SPORT_SERIES_PREFIX_GROUPS.values())


def normalize_person_name(name: str) -> str:
    """Normalize a player/person name for robust fuzzy matching."""
    if not name:
        return ""

    text = unicodedata.normalize("NFKD", str(name))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = text.lower()
    text = re.sub(r"\([^)]*\)", " ", text)
    text = re.sub(r"\[[^]]*\]", " ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def legacy_player_cache_code(name: str) -> Optional[str]:
    """Legacy participant cache code kept for backward-compatible cache hits."""
    normalized = normalize_person_name(name)
    if not normalized:
        return None

    compact = re.sub(r"[^A-Z0-9]", "", normalized.upper())
    if not compact:
        return None

    return f"PLYR_{compact[:24]}"


def player_cache_code(name: str) -> Optional[str]:
    """
    Build a deterministic local code for a tennis player.

    This is not a Kalshi ticker suffix. It is only used inside cache and side
    assignment after the title matcher has proven which ticker belongs to the
    player.
    """
    normalized = normalize_person_name(name)
    if not normalized:
        return None

    compact = re.sub(r"[^A-Z0-9]", "", normalized.upper())
    if not compact:
        return None

    digest = hashlib.sha256(compact.encode("utf-8")).hexdigest()[:8].upper()
    return f"PLYR_{compact}_{digest}"


def participant_code_aliases(name: str) -> Tuple[str, ...]:
    """Return current and legacy participant codes for cache lookup."""
    codes: List[str] = []
    for code in (player_cache_code(name), legacy_player_cache_code(name)):
        if code and code not in codes:
            codes.append(code)
    return tuple(codes)


def participant_cache_code(name: str) -> Optional[str]:
    """Build a deterministic local code for a dynamic participant."""
    return player_cache_code(name)
