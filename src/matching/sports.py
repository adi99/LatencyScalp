"""Sport vocabulary shared by Pinnodds, Kalshi, and SportsMeld.

SportsMeld matches names within one sport, so both feeds are reduced to its
sport names: Pinnodds by its public ``sport_id`` and Kalshi by series ticker.
"""

from typing import Dict, Optional

# Pinnodds dropping-odds sport_id -> SportsMeld sport. Pinnodds sports that
# SportsMeld does not support (MMA, boxing, esports, golf) are left out and
# are filtered by the normalizer.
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

DEFAULT_SPORTS_TO_MONITOR = ",".join(PINNODDS_SPORTSMELD_SPORTS.values())

# Kalshi series that list head-to-head game winners, by SportsMeld sport.
# Spread, total, prop, and futures series are deliberately absent: only a
# game-winner market can be priced from a Pinnacle moneyline.
_HEAD_TO_HEAD_SERIES_BY_SPORT: Dict[str, tuple] = {
    "american_football": (
        "KXNFL", "KXNFLGAME", "KXCFB", "KXCFBGAME", "KXNCAAFGAME", "KXUFLGAME",
    ),
    "basketball": (
        "KXNBA", "KXNBAGAME", "KXWNBA", "KXWNBAGAME", "KXEUROLEAGUEGAME",
        "KXCBB", "KXCBBGAME", "KXNCAAMBGAME", "KXNCAAWBGAME",
    ),
    "baseball": ("KXMLB", "KXMLBGAME", "KXNPBGAME", "KXKBOGAME"),
    "ice_hockey": ("KXNHL", "KXNHLGAME", "KXAHLGAME", "KXKHLGAME", "KXIIHFGAME"),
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
}

HEAD_TO_HEAD_SERIES: Dict[str, str] = {
    series: sport
    for sport, series_tickers in _HEAD_TO_HEAD_SERIES_BY_SPORT.items()
    for series in series_tickers
}


def sport_for_series(series_ticker: Optional[str]) -> Optional[str]:
    """Return the SportsMeld sport for a Kalshi game-winner series, if any."""
    return HEAD_TO_HEAD_SERIES.get((series_ticker or "").upper())
