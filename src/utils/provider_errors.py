"""Plain-language causes for Pinnodds, SportsMeld and Kalshi errors.

Codes and meanings come from the providers' own references:

- Pinnodds: https://pinnodds.com/docs#errors (``/llms-full.txt`` "Errors" and
  "Rate Limits"). REST errors are JSON ``{"error": code}``; stream errors are
  SSE-framed ``data: {"type":"error","error":code,"message":...}``.
- SportsMeld: https://sportsmeld.arbitragex.pro/docs#rate-limits ("Rate limits
  & errors"). Errors are FastAPI ``{"detail": ...}``; 429 adds ``error``,
  ``limit_type`` and ``retry_after``.
- Kalshi: WebSocket error codes from
  https://docs.kalshi.com/getting_started/quick_start_websockets#error-handling;
  REST failures by HTTP status.

``explain`` turns a status, code and detail into ``{provider, status, code,
title, cause, action, docs}``: what happened, why, and what the operator can
do about it. Unknown statuses still get a generic explanation, never a guess.
"""

from __future__ import annotations

import re
import time
from typing import Any, Dict, Optional

# Provider bodies and network errors can echo a URL or header; never let a key
# reach the dashboard.
_SECRETS = re.compile(
    r"(?i)((?:key|token|apikey|api_key)=)(?!<)[^&\s\"']+"
    r"|(bearer\s+|apikey\s+)(?!<)[^\s\"']+"
    r"|sportsmeld_[A-Za-z0-9_\-]+"
)


def _redact(text: str) -> str:
    return _SECRETS.sub(lambda m: (m.group(1) or m.group(2) or "") + "[redacted]", text)

PROVIDER_NAMES = {"pinnodds": "Pinnodds", "sportsmeld": "SportsMeld", "kalshi": "Kalshi"}

PINNODDS_DOCS = "https://pinnodds.com/docs#errors"
SPORTSMELD_DOCS = "https://sportsmeld.arbitragex.pro/docs#rate-limits"
PINNODDS_PANEL = "https://pinnodds.com/panel"

# (title, cause, action)
_PINNODDS_CODES = {
    "missing_key": (
        "Pinnodds API key missing",
        "The request reached Pinnodds without an API key.",
        "Save the Pinnodds API key under Connections, then restart the engine.",
    ),
    "invalid_key": (
        "Pinnodds API key not recognised",
        "Pinnodds has no account for this key. It may be mistyped, revoked, or a key for a different service.",
        "Copy the key again from pinnodds.com/panel and save it under Connections. "
        "SportsMeld and betfair-odds keys are separate.",
    ),
    "unauthorized": (
        "Pinnodds refused the live stream",
        "The stream accepted neither the API key nor a stream token.",
        "Check the Pinnodds API key under Connections; it must be the key of a plan that includes SSE.",
    ),
    "plan_lacks_sse": (
        "Pinnodds plan has no live stream",
        "The key is valid, but its plan does not include the SSE drop stream the bot trades from. "
        "Trial and Pro are REST-only.",
        f"Upgrade to Stream, Pro + SSE or Scale at {PINNODDS_PANEL}. "
        "A free 3-day demo with SSE is available on request from Pinnodds.",
    ),
    "rate_limited": (
        "Pinnodds rate limit reached",
        "The key used up its REST allowance for the current window. Stream allows 20 requests a minute "
        "and 100 a day; Pro + SSE 10 a second; Scale 30 a second. The daily cap survives restarts.",
        "Wait for the Retry-After time. If it happens often, check that PINNODDS_PLAN matches the plan "
        "you pay for, or move to a plan with more REST requests.",
    ),
    "prematch_disabled": (
        "Pinnodds prematch feed is off",
        "A prematch endpoint was called while Pinnodds' prematch service is switched off.",
        "Nothing to change: the bot trades in-play only. Report it if it persists.",
    ),
    "stream_silent": (
        "Pinnodds stream went silent",
        "The live stream sent no bytes at all, not even keep-alives, for longer than "
        "PINNODDS_STREAM_IDLE_SECONDS. The connection most likely dropped without closing "
        "(network change, sleep/resume, NAT timeout).",
        "Nothing to do if it reconnects. If it repeats, check this computer's network; "
        "another process using the same key can also take the stream (one connection per key).",
    ),
    "evicted": (
        "Pinnodds closed the live stream",
        "Pinnodds allows one stream per API key (and caps connections per IP and per server). "
        "If the details say 'evicted by newer connection', another bot, dashboard test or script "
        "using this key took the stream over, and the feed stops instead of fighting it.",
        "Stop the other connection that uses this key, then restart the engine. For an IP or "
        "server limit, the bot reconnects by itself.",
    ),
    "expired": (
        "Pinnodds plan expired",
        "Pinnodds refused the live stream because the key's plan has expired.",
        f"Renew the plan at {PINNODDS_PANEL}, then restart the engine.",
    ),
    "upstream_degraded": (
        "Pinnodds live feed degraded",
        "Pinnodds' /health reports its live feed is not current (reason in the details): its upstream "
        "from Pinnacle is quiet, slow or has fallen back from the WebSocket. Alerts can look fresh while "
        "this is true, so new entries are blocked.",
        "Nothing to change on your side; entries resume when /health reports healthy again.",
    ),
    "plan_expired": (
        "Pinnodds plan expired",
        "The key's plan has passed its expiry date. Pinnodds plans do not renew automatically.",
        f"Renew the plan at {PINNODDS_PANEL} (crypto payment), then restart the engine.",
    ),
}

_SPORTSMELD_STATUSES = {
    400: (
        "SportsMeld rejected the request",
        "A business rule was broken: unsupported sport, more names, sources or events than the plan "
        "allows, duplicate source names, or fewer than 2 sources.",
        "Check that the SportsMeld plan selected under Connections is the plan the token holds; the bot "
        "sizes its requests to that plan.",
    ),
    401: (
        "SportsMeld token not accepted",
        "The token is missing, invalid or expired.",
        "Save the SportsMeld token (it starts with sportsmeld_) under Connections. It is separate from "
        "the Pinnodds key. A renewed token replaces the old one immediately.",
    ),
    403: (
        "SportsMeld token not permitted",
        "The token is valid but not allowed to do this: it has no active plan, or its plan does not "
        "include event matching.",
        "Ask the SportsMeld administrator to activate a plan with event matching on this token. "
        "There is no self-serve checkout.",
    ),
    422: (
        "SportsMeld rejected the request format",
        "The request failed schema validation: a name was empty, too long (over 500 characters) or the "
        "wrong type.",
        "Usually a bad name from a feed. The bot skips that request; report it if it repeats.",
    ),
    429: (
        "SportsMeld rate limit reached",
        "More requests per second were sent than the token's plan allows (Bettor 3, Scout 15, Custom as set).",
        "The bot waits for Retry-After and retries. If it happens often, select the plan the token "
        "actually holds under Connections so the bot paces correctly.",
    ),
    500: (
        "SportsMeld internal error",
        "SportsMeld failed while handling the request.",
        "The bot retries with backoff. Report it to SportsMeld if it persists.",
    ),
    503: (
        "SportsMeld unavailable",
        "SportsMeld is in maintenance mode or still starting.",
        "Nothing to change: queued games are matched once it is back.",
    ),
}

_GENERIC = (
    "unexpected response",
    "The provider answered with HTTP {status}, which its documentation does not list.",
    "Try again later; check the provider's status if it continues.",
)

_NETWORK = (
    "unreachable",
    "No answer: the network, DNS or the provider's server did not respond in time.",
    "Check this computer's internet connection. The bot keeps retrying.",
)


def _entry(provider: str, status: Optional[int], code: Optional[str], detail: Optional[str],
           texts: tuple, docs: str) -> Dict[str, Any]:
    title, cause, action = texts
    name = PROVIDER_NAMES[provider]
    if not title.startswith(name):
        title = f"{name} {title}"
    return {
        "provider": provider,
        "status": status,
        "code": code,
        "title": title,
        "cause": cause.format(status=status),
        "action": action,
        "detail": _redact(detail or "")[:300] or None,
        "docs": docs,
    }


def explain_pinnodds(status: Optional[int], code: Optional[str] = None,
                     detail: Optional[str] = None) -> Dict[str, Any]:
    """Explain a Pinnodds failure. ``status`` None means no HTTP answer at all."""
    if code in _PINNODDS_CODES:
        return _entry("pinnodds", status, code, detail, _PINNODDS_CODES[code], PINNODDS_DOCS)
    if status is None:
        return _entry("pinnodds", None, code or "network", detail, _NETWORK, PINNODDS_DOCS)
    # Documented statuses whose body did not carry a code.
    by_status = {401: "invalid_key", 403: "plan_lacks_sse", 429: "rate_limited", 503: "prematch_disabled"}
    if status in by_status:
        return _entry("pinnodds", status, by_status[status], detail,
                      _PINNODDS_CODES[by_status[status]], PINNODDS_DOCS)
    return _entry("pinnodds", status, code, detail, _GENERIC, PINNODDS_DOCS)


def explain_sportsmeld(status: Optional[int], detail: Optional[str] = None,
                       code: Optional[str] = None) -> Dict[str, Any]:
    """Explain a SportsMeld failure. ``status`` None means no HTTP answer at all."""
    if status is None:
        return _entry("sportsmeld", None, code or "network", detail, _NETWORK, SPORTSMELD_DOCS)
    texts = _SPORTSMELD_STATUSES.get(status)
    if texts is None and status >= 500:
        texts = _SPORTSMELD_STATUSES[500]
    entry = _entry("sportsmeld", status, code, detail, texts or _GENERIC, SPORTSMELD_DOCS)
    text = (detail or "").lower()
    # The documented details narrow the cause where SportsMeld gives one.
    if status == 401 and "authentication required" in text:
        entry["cause"] = "No token was sent with the request."
    elif status == 403 and "no active plan" in text:
        entry["cause"] = "The token is valid but has no active plan yet; new tokens start inactive."
    elif status == 403 and ("event" in text or "permission" in text):
        entry["cause"] = "The token's plan does not include event matching, which the bot needs."
    return entry


# --- Kalshi ------------------------------------------------------------------------------------
# WebSocket errors: https://docs.kalshi.com/getting_started/quick_start_websockets#error-handling
# {"id": n, "type": "error", "msg": {"code": n, "msg": "..."}}. "User error? Y" codes mean the
# bot sent a command Kalshi could not accept; N codes are on Kalshi's side.

KALSHI_WS_DOCS = "https://docs.kalshi.com/getting_started/quick_start_websockets#error-handling"
KALSHI_RATE_DOCS = "https://docs.kalshi.com/getting_started/rate_limits"
_BOT_COMMAND = ("The bot sent a WebSocket command Kalshi could not accept, so that subscription "
                "is not running and its markets get no order-book updates.")
_REPORT = "Restart the engine; if it repeats, report it with the log (it is a bot bug, not a setting)."

_KALSHI_WS_CODES = {
    1: ("Kalshi could not read a command", "Unable to process message: the command was not valid "
        "JSON or a field had the wrong type. " + _BOT_COMMAND, _REPORT),
    2: ("Kalshi command missing parameters", "Params required. " + _BOT_COMMAND, _REPORT),
    3: ("Kalshi subscribe without channels", "Channels required. " + _BOT_COMMAND, _REPORT),
    4: ("Kalshi unsubscribe without IDs", "Subscription IDs required. " + _BOT_COMMAND, _REPORT),
    5: ("Kalshi unknown command", "Unknown command. " + _BOT_COMMAND, _REPORT),
    7: ("Kalshi unknown subscription", "The command named a subscription that is not active on "
        "this connection, usually right after a reconnect.",
        "Nothing to do if it stops after the engine resubscribes; report it if it repeats."),
    8: ("Kalshi unknown channel", "Unknown channel name. " + _BOT_COMMAND, _REPORT),
    9: ("Kalshi channel needs authentication", "Authentication required: the channel needs a "
        "signed-in connection or access this API key was not granted.",
        "Check the Kalshi API key ID and private key under Connections, and that the key has "
        "trading access."),
    10: ("Kalshi channel error", "An internal Kalshi error started or stopped a subscription.",
         "Kalshi-side. The engine resubscribes; if it persists, contact support@kalshi.com."),
    11: ("Kalshi rejected a parameter", "Invalid parameter, such as a malformed market ticker. "
         + _BOT_COMMAND, _REPORT),
    12: ("Kalshi update needs one subscription", "Exactly one subscription ID is required. "
         + _BOT_COMMAND, _REPORT),
    13: ("Kalshi unsupported action", "Unsupported action. " + _BOT_COMMAND, _REPORT),
    14: ("Kalshi command needs a market", "Market ticker required. " + _BOT_COMMAND, _REPORT),
    15: ("Kalshi update needs an action", "Action required. " + _BOT_COMMAND, _REPORT),
    18: ("Kalshi command timed out", "Kalshi timed out routing a command to an existing subscription.",
         "Kalshi-side. The engine retries; if books stay stale, restart the engine."),
    19: ("Kalshi shard setting invalid", "shard_factor must be > 0. " + _BOT_COMMAND, _REPORT),
    20: ("Kalshi shard setting invalid", "shard_factor is required when shard_key is set. "
         + _BOT_COMMAND, _REPORT),
    21: ("Kalshi shard setting invalid", "shard_key must be >= 0 and < shard_factor. "
         + _BOT_COMMAND, _REPORT),
    22: ("Kalshi shard setting invalid", "shard_factor must be <= 100. " + _BOT_COMMAND, _REPORT),
    25: ("Kalshi subscription overflowed", "The subscription's buffer overflowed during a burst of "
          "messages: the connection read too slowly or subscribed to too much data. Updates were lost, "
          "so affected order books are resynced.",
          "Monitor fewer sports in SPORTS_TO_MONITOR, or run the bot on a faster, steadier connection "
          "and a less busy computer."),
    26: ("Kalshi subscription market limit reached", "Subscription market limit exceeded: adding these "
         "markets would exceed the per-subscription market limit, so they get no order-book updates.",
         "Monitor fewer sports in SPORTS_TO_MONITOR so fewer markets are followed at once."),
    27: ("Kalshi command rate limit reached", "Too many requests: the subscription exceeded its command "
         "rate limit, for example many snapshot resyncs in a short time.",
         "Usually passes on its own. If it repeats, check the log for sequence gaps or reconnects "
         "causing repeated resyncs."),
}
# REST: Kalshi's HTTP statuses (the WebSocket page above lists only WebSocket codes).
_KALSHI_HTTP = {
    400: ("Kalshi rejected the request", "Kalshi refused a request as invalid, for example an order "
          "price, size or market it does not accept.",
          "Usually one order; the bot skips it. If every order fails, check the market is open."),
    401: ("Kalshi authentication failed", "Kalshi did not accept the API key ID and signature. The key "
          "may be wrong, revoked, or this computer's "
          "clock is off, which invalidates signed requests.",
          "Check the Kalshi key ID and private key under Connections, and sync the system clock."),
    403: ("Kalshi refused access", "The key is valid but not allowed to do this, for example trading "
          "is not enabled for the account or the subaccount does not belong to it.",
          "Check the account's API permissions and KALSHI_SUBACCOUNT on kalshi.com."),
    404: ("Kalshi could not find it", "The market, order or event no longer exists, or the ticker is wrong.",
          "Usually a market that closed or settled; nothing to do."),
    409: ("Kalshi reported a conflict", "The request conflicts with the current state, such as an "
          "order that is already cancelled or filled.", "Reconciliation resolves it; nothing to do."),
    429: ("Kalshi rate limit reached", "The account used up its request budget for its tier. "
          "Order-heavy bursts use the write budget fastest.",
          "The bot backs off and retries. If it is frequent, lower trading activity or ask Kalshi about "
          "a higher tier."),
    500: ("Kalshi server error", "Kalshi failed while handling the request.",
          "Kalshi-side; the bot retries. Uncertain orders are settled by reconciliation."),
    503: ("Kalshi unavailable", "Kalshi is down for maintenance or overloaded.",
          "Kalshi-side; the bot retries and entries pause until it is back."),
}


def explain_kalshi(status: Optional[int], code: Optional[str] = None,
                   detail: Optional[str] = None) -> Dict[str, Any]:
    """A Kalshi failure: a WebSocket error ``code`` (1-27), or a REST ``status``."""
    ws_code = None
    if code is not None and not isinstance(code, bool):
        try:
            ws_code = int(code)
        except (TypeError, ValueError):
            ws_code = None
    if ws_code is not None:
        texts = _KALSHI_WS_CODES.get(ws_code, (
            f"Kalshi WebSocket error {ws_code}",
            f"Kalshi sent WebSocket error code {ws_code}, which its error table does not list.",
            "Check the details; report it if it repeats."))
        return _entry("kalshi", status, str(ws_code), detail, texts, KALSHI_WS_DOCS)
    if status is None:
        return _entry("kalshi", None, code or "network", detail, _NETWORK, KALSHI_WS_DOCS)
    texts = _KALSHI_HTTP.get(status) or (_KALSHI_HTTP[500] if status >= 500 else _GENERIC)
    return _entry("kalshi", status, code, detail, texts,
                  KALSHI_RATE_DOCS if status == 429 else KALSHI_WS_DOCS)


def explain(provider: str, status: Optional[int], code: Optional[str] = None,
            detail: Optional[str] = None) -> Dict[str, Any]:
    if provider == "pinnodds":
        return explain_pinnodds(status, code, detail)
    if provider == "sportsmeld":
        return explain_sportsmeld(status, detail, code)
    if provider == "kalshi":
        return explain_kalshi(status, code, detail)
    raise ValueError(f"unknown provider {provider!r}")


class ProviderErrorLog:
    """The latest error per operation of one provider ("stream", "health", ...).

    A success clears only its own operation, so a healthy /health check does not
    hide a refused stream.
    """

    def __init__(self, provider: str, clock=time.time):
        self.provider = provider
        self._clock = clock
        self._by_where: Dict[str, Dict[str, Any]] = {}
        self.count = 0

    def record(self, where: str, status: Optional[int], code: Optional[str] = None,
               detail: Optional[str] = None) -> None:
        entry = explain(self.provider, status, code, detail)
        entry["where"] = where
        entry["at"] = self._clock()
        self._by_where[where] = entry
        self.count += 1

    def clear(self, where: str) -> None:
        self._by_where.pop(where, None)

    def active(self) -> list:
        """Current errors, newest first."""
        return sorted((dict(entry) for entry in self._by_where.values()),
                      key=lambda entry: entry["at"], reverse=True)
