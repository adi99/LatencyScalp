"""Measure how far Pinnacle's no-vig probability moved between drop alerts.

A Pinnodds ``/odds-drop`` alert gives ``nvp``, the no-vig fair price after the
drop, but not the no-vig price before it (https://pinnodds.com/docs). A price
can drop because Pinnacle widened its margin rather than changed its opinion;
then ``nvp`` barely moves. Remembering each selection's last ``nvp`` lets the
next alert on that selection show whether the fair price itself moved.
"""

import math
from collections import OrderedDict
from typing import Any, Mapping, Optional


def nvp_probability(drop: Any) -> Optional[float]:
    """Implied probability ``1 / nvp`` of a drop alert, or None when unusable."""
    if not isinstance(drop, Mapping):
        return None
    value = drop.get("nvp")
    if value is None or isinstance(value, bool):
        return None
    try:
        nvp = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(nvp) or nvp <= 1:
        return None
    return 1 / nvp


class NvpMoveTracker:
    """Remember each selection's last no-vig probability across alerts.

    ``observe`` returns the signed move in probability points since the
    previous alert on the same event outcome (positive when the outcome
    became more likely), or None when there is no earlier alert to compare,
    such as the first alert on a selection. Re-processing the same alert
    (for example a retried cached alert) reports the move it originally made
    instead of zero.
    """

    def __init__(self, max_selections: int = 10000):
        self.max_selections = max_selections
        self._last: "OrderedDict[tuple, dict]" = OrderedDict()

    def observe(self, message: Optional[Mapping[str, Any]]) -> Optional[float]:
        message = message or {}
        drop = message.get("pinnodds_drop")
        probability = nvp_probability(drop)
        event_id = message.get("event_id") or message.get("id")
        outcome = str(drop.get("outcome") or "").strip().lower() if probability is not None else ""
        if probability is None or not event_id or not outcome:
            return None

        key = (str(event_id), outcome)
        alert_id = message.get("alert_id") or drop.get("alert_id")
        entry = self._last.get(key)
        if entry is not None and alert_id is not None and entry["alert_id"] == alert_id:
            previous = entry["previous"]
        else:
            previous = entry["probability"] if entry is not None else None
            self._last[key] = {"alert_id": alert_id, "probability": probability, "previous": previous}
            self._last.move_to_end(key)
            while len(self._last) > self.max_selections:
                self._last.popitem(last=False)
        return None if previous is None else probability - previous
