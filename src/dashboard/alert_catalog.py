"""Every alert the engine or supervisor raises: a title, a severity and what to do.

Severity says how fast someone should act:
- urgent: money or positions may be at risk now; act within minutes.
- warning: trading is degraded or blocked; look within the hour.
- info: worth knowing; no action needed unless it persists.

The runbook text travels with each delivered alert, so the person paged at
night does not have to diagnose an unfamiliar code from scratch. Alerts never
carry details (balances, keys, provider payloads): only the code and this text.

Per-alert rules (deliver or mute, and how long an alert must last before it is
sent) live in ``data/alert-rules.json``, edited from Setup → Alerts. The
defaults deliver every alert at once, as before rules existed; the recommended
rules hold warnings for 5 minutes and info alerts for 15, so brief blips do
not page anyone.
"""
import json
import os
import uuid
from pathlib import Path

SEVERITIES = ('urgent', 'warning', 'info')
RECOMMENDED_DELAY_SECONDS = {'urgent': 0, 'warning': 300, 'info': 900}
MAX_DELAY_SECONDS = 86400

CATALOG = {
    'reconciliation_mismatch': ('Ledger and Kalshi disagree', 'urgent',
        'Pause entries. Compare Trades → Positions with the Kalshi portfolio. Do not restart with exposure the ledger '
        'does not show; let reconciliation finish, then resume only once positions match.'),
    'position_without_exit_management': ('A position has no exit monitoring', 'urgent',
        'The position can hit neither stop-loss nor timeout. Use Exit on the position in Home, or a safe shutdown, '
        'and check the engine log for the exit monitor error.'),
    'urgent_exit_unresolved': ('A stop-loss or timeout exit is not completing', 'urgent',
        'The bid may be missing or too thin. Check the market on Kalshi; if no bid returns, consider selling manually '
        'on Kalshi. Entries on that market stay blocked until it resolves.'),
    'urgent_exit_exposure_limit': ('Too much exposure is stuck in unfinished exits', 'urgent',
        'All entries are blocked. Work through the urgent exits on Home; sell manually on Kalshi if liquidity does not return.'),
    'unknown_or_conflicting_fill': ('A fill did not match any order', 'urgent',
        'Pause entries and compare recent fills with the Kalshi fill history. Another bot or a manual trade on the same '
        'account can cause this; use a dedicated subaccount.'),
    'websocket_sequence_gap': ('Kalshi order book missed updates', 'warning',
        'Books resync automatically. If it repeats, check the network and the Kalshi status page.'),
    'pinnodds_stream_silent': ('No data from Pinnodds', 'warning',
        'No new entries can be priced. Check the Pinnodds connection test and status; the stream reconnects on its own.'),
    'pinnacle_limit_field_missing': ('Pinnodds alerts lack the stake limit', 'warning',
        'PINNACLE_MIN_LIMIT rejects every alert without it. Set PINNACLE_MIN_LIMIT to 0 until Pinnodds sends the field.'),
    'pinnodds_access_denied': ('Pinnodds refused the API key or plan', 'urgent',
        'The odds feed has stopped. Check the key and plan in Setup → Connections and with Pinnodds, then restart the engine.'),
    'pinnodds_upstream_degraded': ('Pinnodds reports degraded data', 'warning',
        'Entries pause until Pinnodds is healthy again. No action unless it lasts; check Pinnodds status.'),
    'pinnodds_health_expired': ('Pinnodds health evidence expired', 'warning',
        'Entries pause until a health check succeeds. Check the Pinnodds connection and REST allowance.'),
    'pinnodds_health_unknown': ('Pinnodds health not yet known', 'info',
        'Normal right after startup. If it lasts, check the Pinnodds connection test.'),
    'pinnodds_health_degraded': ('Pinnodds health degraded', 'warning',
        'Entries pause until Pinnodds is healthy again. Check Pinnodds status if it lasts.'),
    'repeated_authentication_errors': ('Repeated authentication failures', 'urgent',
        'A key was rejected several times. Test every connection in Setup → Connections and replace the failing key.'),
    'order_rejection_spike': ('Kalshi is rejecting orders', 'warning',
        'Check Trades → Orders for the rejection reason (balance, market closed, rate limit) and fix its cause.'),
    'daily_loss_utilization': ('80% of the daily loss limit used', 'warning',
        'Entries stop at the limit. Review today\'s exits in Trades → History before deciding whether to keep trading.'),
    'pipeline_latency': ('The bot is processing alerts slowly', 'warning',
        'Slow decisions lose races. Check CPU load and other programs on this machine; consider a closer VPS.'),
    'order_ack_latency': ('Kalshi is acknowledging orders slowly', 'warning',
        'Check the network path to Kalshi and the Kalshi status page. Entries may lose races while it lasts.'),
    'kalshi_ws_dispatch_delay': ('Kalshi messages are queuing locally', 'warning',
        'The machine is not keeping up with the order book stream. Reduce load or use a faster machine.'),
    'state_persistence_failure': ('The ledger could not be written', 'urgent',
        'Trading state may be lost on restart. Check free disk space and file permissions for the data folder; '
        'do not restart until it is fixed.'),
    'execution_quality_suspended': ('Entries paused for poor execution', 'warning',
        'Review Analytics → Advanced (latency, markouts). Clear the suspension only after the cause is fixed.'),
    'portfolio_loss_cooldown': ('Cooling down after consecutive losses', 'info',
        'Entries resume automatically when the cooldown ends. Review the losing exits meanwhile.'),
    'unresolved_exposure_utilization': ('Unresolved exposure near its limit', 'warning',
        'Positions and pending orders are close to the cap. Let exits complete; check for stuck orders.'),
    'settlement_exposure_utilization': ('Exposure held to settlement near its limit', 'warning',
        'Positions that could not be sold are piling up. Check the markets for liquidity and consider manual exits.'),
    'disk_space_exhaustion': ('Disk space is running out', 'urgent',
        'Free space on the affected volume. The engine log lists the ledger or log directory.'),
    'disk_space_check_failed': ('Disk space could not be checked', 'warning',
        'Check that the ledger and log volumes are mounted and accessible to the engine.'),
    'unresolved_shutdown_exposure': ('Shutting down with open exposure', 'urgent',
        'The engine is exit-only and still holds positions or orders. Let it finish; do not force-kill it.'),
    'engine_unreachable': ('The trading engine is not responding', 'urgent',
        'Open Home for crash details (end of the engine log). Restart only after checking for open positions on Kalshi.'),
}


def describe(code):
    """(title, severity, runbook) for a code; unknown codes are warnings with generic advice."""
    if code in CATALOG:
        return CATALOG[code]
    return (str(code).replace('_', ' ').capitalize(), 'warning',
            'Not in the alert catalog. Check the engine log for this code and Home → Review readiness.')


class AlertRules:
    """Per-alert delivery rules, read from a JSON file that may change at any time."""

    def __init__(self, path):
        self.path = Path(path)
        self._stamp = None
        self._rules = {}

    def all(self):
        try:
            stat = self.path.stat()
        except OSError:
            self._stamp, self._rules = None, {}
            return {}
        stamp = (stat.st_mtime_ns, stat.st_size)
        if stamp != self._stamp:
            try:
                self._rules = validate(json.loads(self.path.read_text(encoding='utf-8')).get('rules', {}))
            except (OSError, ValueError, TypeError, AttributeError):
                self._rules = {}  # an unreadable file never mutes anything
            self._stamp = stamp
        return dict(self._rules)

    def rule(self, code):
        """(deliver, delay_seconds) for a code; deliver at once when no rule is saved."""
        saved = self.all().get(code, {})
        return saved.get('deliver', True), saved.get('delay_seconds', 0)

    def save(self, rules):
        rules = validate(rules)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
        try:
            with temporary.open('x', encoding='utf-8') as handle:
                json.dump({'version': 1, 'rules': rules}, handle, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
        finally:
            temporary.unlink(missing_ok=True)
        return rules


def validate(rules):
    if not isinstance(rules, dict) or len(rules) > 200:
        raise ValueError('Expected rules by alert code')
    result = {}
    for code, rule in rules.items():
        if not isinstance(code, str) or not code or len(code) > 80 or not isinstance(rule, dict) or set(rule) - {'deliver', 'delay_seconds'}:
            raise ValueError('Each rule is {"deliver": true/false, "delay_seconds": 0..86400}')
        deliver, delay = rule.get('deliver', True), rule.get('delay_seconds', 0)
        if not isinstance(deliver, bool) or isinstance(delay, bool) or not isinstance(delay, int) or not 0 <= delay <= MAX_DELAY_SECONDS:
            raise ValueError(f'Invalid rule for {code}: deliver must be true or false, delay 0 to {MAX_DELAY_SECONDS} seconds')
        result[code] = {'deliver': deliver, 'delay_seconds': delay}
    return result


def recommended():
    """Rules that hold warnings 5 minutes and info alerts 15 before sending; urgent alerts go at once."""
    return {code: {'deliver': True, 'delay_seconds': RECOMMENDED_DELAY_SECONDS[severity]}
            for code, (_title, severity, _runbook) in CATALOG.items()}


def message(event):
    """Human-readable text for chat and push channels: title, severity, what to do."""
    title, severity, runbook = describe(event['code'])
    if event['state'] == 'resolved':
        return f"✅ Resolved: {title}\nCode: {event['code']}"
    icon = {'urgent': '🔴', 'warning': '🟠', 'info': 'ℹ️'}[severity]
    return f"{icon} {severity.upper()}: {title}\nWhat to do: {runbook}\nCode: {event['code']}"
