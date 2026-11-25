"""The latest Pinnacle fair value of each mapped Kalshi market, re-priced on demand.

The dashboard's Live edge view shows how close every market is to an entry.
Each strategy evaluation records the market's fair value and the decision it
reached; a snapshot then prices that fair value against the *current* Kalshi
book with the bot's own fee-adjusted exit edge, so the gap is live even
between alerts. The fair value itself only changes on a Pinnacle alert, so its
age is reported and an old one is marked stale: an edge priced from an old
Pinnacle price may not exist.

Recording is a dictionary update on the evaluation path; all pricing happens
when a snapshot is requested (the dashboard polls every two seconds).
"""

import math
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

# (fair probability, ask cents, bid cents, ticker) -> net edge after spread and fees, or None
EdgeFunction = Callable[[float, int, int, str], Optional[float]]
# ticker -> (best YES bid cents, best YES ask cents, book age seconds)
QuoteFunction = Callable[[str], Tuple[Optional[int], Optional[int], Optional[float]]]

NEAR_THRESHOLD_CENTS = 2.0


def _finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


class LiveEdgeBoard:
    """Bounded record of the markets the strategy evaluated recently."""

    def __init__(self, *, max_markets: int = 300, max_age_seconds: float = 3600.0,
                 clock: Callable[[], float] = time.time):
        self.max_markets = max_markets
        self.max_age_seconds = max_age_seconds
        self._clock = clock
        self._markets: Dict[str, Dict[str, Any]] = {}

    def observe(self, calculation: Dict[str, Any], decision: str, reason: Optional[str],
                sport: Optional[str] = None) -> None:
        """Record one strategy evaluation of a YES market.

        Evaluations without a fair value (for example a market missing from
        the index) only update the decision of a market already on the board.
        """
        ticker = calculation.get("ticker")
        if not isinstance(ticker, str) or not ticker:
            return
        now = self._clock()
        fair = calculation.get("fair_probability_yes")
        row = self._markets.get(ticker)
        if _finite(fair) and 0 < fair < 1:
            age = calculation.get("pinnacle_reference_age_seconds")
            row = {
                **(row or {}),
                "ticker": ticker,
                "team": calculation.get("team_name") or (row or {}).get("team"),
                "sport": sport or (row or {}).get("sport"),
                "fair_probability": float(fair),
                "pinnacle_source_time": now - age if _finite(age) and age >= 0 else None,
            }
        elif row is None:
            return
        row.update(decision=decision, reason=reason, evaluated_at=now)
        self._markets.pop(ticker, None)
        self._markets[ticker] = row  # most recently evaluated last
        while len(self._markets) > self.max_markets:
            self._markets.pop(next(iter(self._markets)))

    def snapshot(self, *, quote: QuoteFunction, edge: EdgeFunction, min_edge: float,
                 max_spread_cents: float, max_reference_age_seconds: float,
                 title: Optional[Callable[[str], Optional[str]]] = None) -> List[Dict[str, Any]]:
        """Every recent market, priced against its current book, best net edge first."""
        now = self._clock()
        for ticker in [t for t, row in self._markets.items()
                       if now - row["evaluated_at"] > self.max_age_seconds]:
            del self._markets[ticker]
        rows = []
        for ticker, row in self._markets.items():
            try:
                bid, ask, book_age = quote(ticker)
            except Exception:
                bid = ask = book_age = None
            quoted = _finite(bid) and _finite(ask) and 0 < bid < ask < 100
            fair = row["fair_probability"]
            net = None
            if quoted:
                try:
                    net = edge(fair, int(ask), int(bid), ticker)
                except Exception:
                    net = None
            source_time = row.get("pinnacle_source_time")
            age = now - source_time if source_time is not None else None
            stale = age is None or age > max_reference_age_seconds
            spread = ask - bid if quoted else None
            if net is None:
                status = "no_quote"
            elif stale:
                status = "stale"
            elif spread > max_spread_cents:
                status = "wide"
            elif net >= min_edge:
                status = "entry"
            elif (min_edge - net) * 100 <= NEAR_THRESHOLD_CENTS:
                status = "near"
            else:
                status = "far"
            rows.append({
                "ticker": ticker,
                "title": title(ticker) if title else None,
                "team": row.get("team"),
                "sport": row.get("sport"),
                "fair_cents": round(fair * 100, 2),
                "bid_cents": int(bid) if quoted else None,
                "ask_cents": int(ask) if quoted else None,
                "spread_cents": spread,
                "gap_cents": round(fair * 100 - ask, 2) if quoted else None,
                "net_edge_cents": round(net * 100, 2) if net is not None else None,
                "to_threshold_cents": round((min_edge - net) * 100, 2) if net is not None else None,
                "pinnacle_age_seconds": round(age, 1) if age is not None else None,
                "book_age_seconds": round(book_age, 1) if _finite(book_age) else None,
                "status": status,
                "last_decision": row.get("decision"),
                "last_reason": row.get("reason"),
                "evaluated_at": row["evaluated_at"],
            })
        rows.sort(key=lambda r: (r["net_edge_cents"] is None, -(r["net_edge_cents"] or 0)))
        return rows
