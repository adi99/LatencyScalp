"""
SportsMeld pricing plans and the API limits each one provides.

The bot paces and sizes every SportsMeld request by the limits of the plan the
operator holds (chosen next to the API key in the dashboard, or
``SPORTSMELD_PLAN``), never by separate settings. A Custom plan's limits are
set by SportsMeld's administrator and entered alongside it.

https://sportsmeld.arbitragex.pro/docs (Plans)
"""

from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass(frozen=True)
class SportsMeldPlan:
    """The API limits of one plan."""

    name: str
    # Requests per second across all endpoints.
    requests_per_second: float
    # Sources (feeds) per POST /api/match-events request.
    max_sources: int
    # Events per source per POST /api/match-events request.
    max_events_per_source: int


PLANS: Dict[str, SportsMeldPlan] = {
    "bettor": SportsMeldPlan("Bettor", requests_per_second=3, max_sources=2, max_events_per_source=50),
    "scout": SportsMeldPlan("Scout", requests_per_second=15, max_sources=5, max_events_per_source=500),
}
CUSTOM = "custom"
PLAN_CHOICES = [*PLANS, CUSTOM]
DEFAULT_PLAN = "bettor"

# Bounds for a Custom plan's limits (SportsMeld allows up to 200 sources and
# 5,000 events per source; at least two sources are needed to match anything).
CUSTOM_BOUNDS = {
    "requests_per_second": (0.1, 1000.0),
    "max_sources": (2, 200),
    "max_events_per_source": (1, 5000),
}


def resolve_plan(
    plan: Any,
    *,
    requests_per_second: Any = None,
    max_sources: Any = None,
    max_events_per_source: Any = None,
) -> SportsMeldPlan:
    """The limits of ``plan`` (``bettor``, ``scout`` or ``custom`` with its limits).

    Raises:
        ValueError: An unknown plan, or a Custom plan with a missing or
            out-of-range limit.
    """
    key = str(plan or "").strip().lower()
    if key in PLANS:
        return PLANS[key]
    if key != CUSTOM:
        raise ValueError(f"SportsMeld plan must be one of {', '.join(PLAN_CHOICES)}")
    values = {
        "requests_per_second": requests_per_second,
        "max_sources": max_sources,
        "max_events_per_source": max_events_per_source,
    }
    limits: Dict[str, Any] = {}
    for name, raw in values.items():
        low, high = CUSTOM_BOUNDS[name]
        try:
            number = float(str(raw).strip())
        except (TypeError, ValueError):
            raise ValueError(f"A Custom SportsMeld plan needs {name.replace('_', ' ')}") from None
        if not low <= number <= high or (name != "requests_per_second" and number != int(number)):
            raise ValueError(f"Custom SportsMeld {name.replace('_', ' ')} must be between {low:g} and {high:g}")
        limits[name] = number if name == "requests_per_second" else int(number)
    return SportsMeldPlan("Custom", **limits)


def plan_summary(plan: SportsMeldPlan) -> str:
    return (f"{plan.name}: {plan.requests_per_second:g} requests/second, {plan.max_sources} sources "
            f"and {plan.max_events_per_source} events per source per request")


def describe_plans() -> Dict[str, Optional[Dict[str, Any]]]:
    """Plan table for the dashboard (Custom limits are entered by the operator)."""
    table: Dict[str, Optional[Dict[str, Any]]] = {
        key: {"name": plan.name, "requests_per_second": plan.requests_per_second,
              "max_sources": plan.max_sources, "max_events_per_source": plan.max_events_per_source}
        for key, plan in PLANS.items()
    }
    table[CUSTOM] = None
    return table
