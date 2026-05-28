"""Pinnodds sport subscription normalization.

Official API documentation: https://pinnodds.com/docs

Pinnodds' documented SSE and kit endpoints use "dropping-odds sport ids",
which are stable public IDs that differ from Pinnacle's internal sport IDs.

Sport ID Mapping (from official docs):
- 1: Soccer (Pinnacle internal: 29)
- 2: Tennis (Pinnacle internal: 33)
- 3: Basketball (Pinnacle internal: 4)
- 4: Hockey (Pinnacle internal: 19)
- 5: Football (Pinnacle internal: 15)
- 6: Baseball (Pinnacle internal: 3)
- 7: Rugby Union + League (Pinnacle internal: 27, 26)
- 8: MMA (UFC, Bellator, ONE, etc.)
- 9: Boxing
- 10: Other (Volleyball, Handball)
- 11: Esports (Dota 2, CS2, etc.)
- 12: Golf (PGA, DP World Tour, LIV)
"""

from typing import Any, Iterable


PINNODDS_SPORT_IDS: dict[str, int] = {
    "SOCCER": 1,
    "FOOTBALLSOCCER": 1,
    "EPL": 1,
    "PREMIERLEAGUE": 1,
    "KXEPLGAME": 1,
    "TENNIS": 2,
    "KXTENNIS": 2,
    "BASKETBALL": 3,
    "NBA": 3,
    "KXNBA": 3,
    "HOCKEY": 4,
    "ICEHOCKEY": 4,
    "NHL": 4,
    "KXNHL": 4,
    "FOOTBALL": 5,
    "AMERICANFOOTBALL": 5,
    "NFL": 5,
    "KXNFL": 5,
    "BASEBALL": 6,
    "MLB": 6,
    "KXMLB": 6,
    "RUGBY": 7,
    "RUGBYUNION": 7,
    "RUGBYLEAGUE": 7,
    "MMA": 8,
    "UFC": 8,
    "KXUFC": 8,
    "BOXING": 9,
    "KXBOXING": 9,
    "VOLLEYBALL": 10,
    "HANDBALL": 10,
    "ESPORTS": 11,
    "ESPORT": 11,
    "CS2": 11,
    "LOL": 11,
    "DOTA2": 11,
    "GOLF": 12,
    "KXGOLF": 12,
}


def _normalize_token(value: Any) -> str:
    return "".join(ch for ch in str(value).strip().upper() if ch.isalnum())


def resolve_pinnodds_sports(sports: Iterable[Any]) -> list[int]:
    """
    Convert configured sport names/series/IDs to Pinnodds public sport IDs.

    Examples:
        NFL -> 5
        KXNFL -> 5
        nba -> 3
        "6" -> 6
    """
    resolved: list[int] = []
    unknown: list[str] = []

    for sport in sports:
        token = _normalize_token(sport)
        if not token:
            continue

        sport_id = PINNODDS_SPORT_IDS.get(token)
        if sport_id is None and token.isdigit():
            sport_id = int(token)

        if sport_id is None:
            unknown.append(str(sport))
            continue

        if sport_id not in resolved:
            resolved.append(sport_id)

    if unknown:
        known = ", ".join(sorted(PINNODDS_SPORT_IDS)[:20])
        raise ValueError(
            "Unknown Pinnodds sport subscription value(s): "
            f"{', '.join(unknown)}. Use a Pinnodds dropping-odds sport id "
            f"or a known alias. Known examples: {known}"
        )

    if not resolved:
        raise ValueError("At least one Pinnodds sport must be configured")

    return resolved
