"""Sport vocabulary shared by Pinnodds, Kalshi, and the matchers.

Both feeds are reduced to one sport name per game: Pinnodds by its public
``sport_id`` and Kalshi by series ticker. SportsMeld matches the eight sports
it supports. Esports, which it does not, is matched locally
(``esports_matcher.py``); Pinnodds files every esports title under one sport
id, so the title is read from the league name and each title is its own sport.
"""

import re
from typing import Any, Dict, Iterable, Optional

# Pinnodds dropping-odds sport_id -> SportsMeld sport. Pinnodds sports that no
# matcher supports (MMA, boxing, golf) are left out and filtered by the
# normalizer.
PINNODDS_SPORTSMELD_SPORTS: Dict[int, str] = {
    1: "soccer",
    2: "tennis",
    3: "basketball",
    4: "ice_hockey",
    5: "american_football",
    6: "baseball",
    7: "rugby",
    14: "volleyball",
}

ESPORTS_SPORT_ID = 11
ESPORTS = "esports"

# Every Pinnodds sport the bot can trade, by the name SPORTS_TO_MONITOR uses.
PINNODDS_SPORTS: Dict[int, str] = {**PINNODDS_SPORTSMELD_SPORTS, ESPORTS_SPORT_ID: ESPORTS}

# Esports is opt-in: few Kalshi esports markets trade enough, and every market
# needs its own payout-rule review.
DEFAULT_SPORTS_TO_MONITOR = ",".join(PINNODDS_SPORTSMELD_SPORTS.values())

# Esports title -> how Pinnacle's league name starts ("CS2 - CCT South America
# Challengers"). Compared case-insensitively against the part before " - ".
ESPORTS_TITLES: Dict[str, tuple] = {
    "esports_cs2": ("cs2", "counter-strike 2", "counter-strike", "cs:go", "csgo"),
    "esports_dota2": ("dota 2", "dota2"),
    "esports_lol": ("league of legends", "lol"),
    "esports_valorant": ("valorant",),
}
_TITLE_BY_PREFIX = {prefix: sport for sport, prefixes in ESPORTS_TITLES.items() for prefix in prefixes}

# Title words Kalshi appends to a team's name in its own title's markets
# ("DENDELE CS" for Pinnacle's "DENDELE"). Ignored only as the last word of a
# longer name, and only in that title's games.
ESPORTS_TITLE_TAGS: Dict[str, frozenset] = {
    "esports_cs2": frozenset({"cs", "cs2", "csgo"}),
    "esports_dota2": frozenset({"dota", "dota2"}),
    "esports_lol": frozenset({"lol"}),
    "esports_valorant": frozenset({"val", "valorant"}),
}

# Sports matched by the local esports matcher rather than SportsMeld.
LOCALLY_MATCHED_SPORTS = frozenset(ESPORTS_TITLES)

# Kalshi series that list head-to-head game winners, by sport. Spread, total,
# prop, map and futures series are deliberately absent: only a match-winner
# market can be priced from a Pinnacle moneyline. KXNBA, KXWNBA, KXNHL and KXMLB
# are championship futures ("Will Washington win the 2027 Pro Basketball
# Finals?"), not games, so they are not listed either. College basketball
# (KXCBB, KXCBBGAME, KXNCAAMBGAME, KXNCAAWBGAME) is left out too: it lists
# hundreds of games a day, each thinly traded (about 2,600 contracts a market
# against 20,000+ for tennis), so its order books cost more to follow than
# they are likely to earn.
_HEAD_TO_HEAD_SERIES_BY_SPORT: Dict[str, tuple] = {
    "american_football": (
        "KXNFL", "KXNFLGAME", "KXCFB", "KXCFBGAME", "KXNCAAFGAME", "KXUFLGAME",
    ),
    "basketball": (
        "KXNBAGAME", "KXWNBAGAME", "KXEUROLEAGUEGAME",
    ),
    "baseball": ("KXMLBGAME", "KXNPBGAME", "KXKBOGAME"),
    "ice_hockey": ("KXNHLGAME", "KXAHLGAME", "KXKHLGAME", "KXIIHFGAME"),
    "soccer": (
        "KXEPLGAME", "KXUCLGAME", "KXUEFAGAME", "KXLALIGAGAME",
        "KXBUNDESLIGAGAME", "KXSERIEAGAME", "KXLIGUE1GAME", "KXMLSGAME",
    ),
    "tennis": (
        "KXTENNIS", "KXTENNISGAME", "KXATPMATCH", "KXWTAMATCH",
        "KXATPCHALLENGERMATCH", "KXWTACHALLENGERMATCH", "KXITFMATCH",
        "KXITFWMATCH", "KXDAVISCUPMATCH", "KXUNITEDCUPMATCH",
    ),
    "rugby": (
        "KXRUGBY", "KXRUGBYNRLMATCH", "KXRUGBYGPREMMATCH", "KXRUGBYFRA14MATCH",
        "KXRUGBYESLMATCH", "KXSIXNATIONSMATCH", "KXRUGBYMLRMATCH",
    ),
    "volleyball": ("KXVOLLEYBALLMATCH", "KXNCAAWVMATCH"),
    # Kalshi's esports "GAME" series are whole matches ("… CS2 match"), not maps.
    "esports_cs2": ("KXCS2GAME",),
    "esports_dota2": ("KXDOTA2GAME",),
    "esports_lol": ("KXLOLGAME",),
    "esports_valorant": ("KXVALORANTGAME",),
}

HEAD_TO_HEAD_SERIES: Dict[str, str] = {
    series: sport
    for sport, series_tickers in _HEAD_TO_HEAD_SERIES_BY_SPORT.items()
    for series in series_tickers
}


# Kalshi game series that list women's games only, and series that may list
# women's games alongside men's (international and mixed-tour series). Every
# other series lists senior men's games, and none lists youth or reserve games.
WOMEN_SERIES = frozenset({
    "KXWNBAGAME", "KXWTAMATCH", "KXWTACHALLENGERMATCH", "KXITFWMATCH", "KXNCAAWVMATCH",
})
MIXED_SERIES = frozenset({
    "KXTENNIS", "KXTENNISGAME", "KXUNITEDCUPMATCH", "KXVOLLEYBALLMATCH", "KXIIHFGAME",
    "KXRUGBY", "KXSIXNATIONSMATCH",
})

YOUTH = "youth"
RESERVE = "reserve"
WOMEN = "women"
# Words that mark a competition or team as not the senior men's side. Youth
# and reserve sides carry their senior club's name ("Aston Villa" in the UEFA
# Youth League), so a name match alone cannot tell them apart.
_LEVEL_PATTERNS = (
    (YOUTH, re.compile(
        r"\bu[-\s]?(?:1[4-9]|2[0-3])\b|\bunder[-\s]?(?:1[4-9]|2[0-3])\b|\byouth\b|\bjuniors?\b"
        r"|\bacademy\b|\bprimavera\b|\bboys\b|\bgirls\b|\bpremier league 2\b", re.IGNORECASE)),
    (RESERVE, re.compile(r"\breserves?\b|\bii\b|\bamateurs?\b", re.IGNORECASE)),
    (WOMEN, re.compile(
        r"\bwomen'?s?\b|\bladies\b|\bfemenin[oa]?\b|\bf[ée]minine?s?\b|\bfrauen\b|\bdamen\b|\(w\)",
        re.IGNORECASE)),
)


def competition_levels(*texts: Any) -> frozenset:
    """Non-senior or women's markers in league or team names: youth, reserve, women."""
    found = set()
    for text in texts:
        if isinstance(text, str) and text:
            found.update(level for level, pattern in _LEVEL_PATTERNS if pattern.search(text))
    return frozenset(found)


def competition_conflict(
    sport: Optional[str],
    league: Any,
    pinnacle_names: Iterable[Any],
    series_ticker: Optional[str],
    kalshi_names: Iterable[Any],
) -> Optional[str]:
    """Why a Pinnacle game cannot be this Kalshi game's competition, or None.

    Kalshi lists no youth or reserve games, and women's games only in the
    women's and mixed series. A Pinnacle team name's markers must also appear
    in Kalshi's own outcome names ("NAVI Junior" matches "NAVI Junior", but
    "Chelsea (W)" never matches "Chelsea"). Esports league names follow each
    title's own conventions, so only team names are compared there.
    """
    series = (series_ticker or "").upper()
    pinnacle_team = competition_levels(*pinnacle_names)
    kalshi_team = competition_levels(*kalshi_names)
    if pinnacle_team != kalshi_team:
        return "team_level_mismatch"
    if sport in LOCALLY_MATCHED_SPORTS:
        return None
    levels = competition_levels(league) | pinnacle_team
    if levels & {YOUTH, RESERVE} and not kalshi_team & {YOUTH, RESERVE}:
        return "youth_or_reserve_competition"
    if WOMEN in levels and series not in WOMEN_SERIES | MIXED_SERIES:
        return "women_competition"
    return None


def sport_for_series(series_ticker: Optional[str]) -> Optional[str]:
    """Return the sport for a Kalshi game-winner series, if any."""
    return HEAD_TO_HEAD_SERIES.get((series_ticker or "").upper())


def series_sports(monitored: Iterable[str]) -> frozenset:
    """Kalshi series sports for SPORTS_TO_MONITOR names.

    Every name is a series sport except ``esports``, which stands for each
    esports title.
    """
    sports = set()
    for name in monitored:
        name = str(name).strip().lower()
        if name == ESPORTS:
            sports.update(ESPORTS_TITLES)
        elif name:
            sports.add(name)
    return frozenset(sports)


def esports_title(league: Any) -> Optional[str]:
    """The esports title of a Pinnacle league name, or None when it is not a supported one.

    Pinnacle writes the title first: "CS2 - CCT South America Challengers",
    "Dota 2 - PGL Wallachia". A league without a recognised title is not
    guessed at.
    """
    if not isinstance(league, str):
        return None
    prefix = re.split(r"\s+-\s+", league.strip(), maxsplit=1)[0].strip().casefold()
    return _TITLE_BY_PREFIX.get(prefix)


def matching_sport(sport: Optional[str], event: Dict[str, Any]) -> Optional[str]:
    """The sport a game is matched under: the esports title for esports, else the sport itself.

    Pinnodds drop alerts name the league ``league``; its REST boards and event
    details name it ``league_name``.
    """
    if sport == ESPORTS:
        return esports_title(event.get("league") or event.get("league_name"))
    return sport
