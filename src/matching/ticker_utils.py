"""Kalshi ticker parsing helpers shared by the market index and matcher."""

from datetime import datetime
from typing import Optional
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

_KALSHI_MONTHS = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}


def extract_ticker_suffix(ticker: str) -> Optional[str]:
    """
    Extract the outcome suffix from a market ticker.

    Ticker format: KXNBAGAME-26MAY11GSWMEM-GSW. The suffix is the part after
    the last hyphen ("TIE" for the draw market of a 3-way event).
    """
    parts = (ticker or "").split("-")
    if len(parts) < 3:
        return None

    suffix = parts[-1]
    if not suffix or not suffix.isalnum():
        return None
    return suffix


def parse_game_date_from_event_ticker(event_ticker: str) -> Optional[str]:
    """
    Parse the Kalshi event ticker date token into an ET game date (YYYY-MM-DD).

    Kalshi encodes the scheduled game date in the event ticker using YYMMMDD,
    optionally followed by a HHMM start time.

    Examples:
        KXNBAGAME-26MAY11GSWLAL -> 2026-05-11
        KXMLBGAME-26JUL041840NYYBOS -> 2026-07-04
    """
    parts = (event_ticker or "").split("-")
    if len(parts) < 2:
        return None

    date_segment = parts[1]
    if len(date_segment) < 7:
        return None

    date_token = date_segment[:7]
    year_suffix = date_token[:2]
    month_token = date_token[2:5].upper()
    day_token = date_token[5:7]

    if not year_suffix.isdigit() or not day_token.isdigit():
        return None

    month = _KALSHI_MONTHS.get(month_token)
    if month is None:
        return None

    try:
        parsed = datetime(2000 + int(year_suffix), month, int(day_token))
    except ValueError:
        return None

    return parsed.strftime("%Y-%m-%d")


def parse_event_start_time_et(event_ticker: str) -> Optional[datetime]:
    """
    Parse an optional HHMM start time encoded in a Kalshi event ticker.

    Returns a timezone-aware Eastern Time datetime on the ticker's game date,
    or None when the ticker does not include a start-time component.
    """
    parts = (event_ticker or "").split("-")
    if len(parts) < 2:
        return None

    date_segment = parts[1]
    if len(date_segment) < 11 or not date_segment[7:11].isdigit():
        return None

    game_date = parse_game_date_from_event_ticker(event_ticker)
    if not game_date:
        return None

    year, month, day = (int(part) for part in game_date.split("-"))
    hour = int(date_segment[7:9])
    minute = int(date_segment[9:11])

    try:
        return datetime(year, month, day, hour, minute, tzinfo=ET)
    except ValueError:
        return None
