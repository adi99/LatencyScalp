"""Run the normal shadow engine with bounded Trial-account MCP drop polling.

Production configuration and SSE code are unchanged. All Pinnodds requests in
this process share one rolling-window/session budget, including REST snapshots
and health checks. Real venue order methods are fenced before startup.
"""
import argparse
import asyncio
from collections import Counter, deque
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sys
import time
from types import MethodType, SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.pinnodds_mcp_probe import PinnoddsMCP
from scripts.paper_mcp_diagnostic import payload


class RequestBudget:
    def __init__(self, cap, per_minute=18, *, clock=time.monotonic):
        self.cap, self.per_minute, self.clock = cap, per_minute, clock
        self.requests = deque()
        self.total = 0
        self.categories = Counter()
        self.denials = Counter()
        self.retry_at = 0.0
        self.rate_limited = False
        self.plan = SimpleNamespace(name='Trial bounded shadow polling', check_interval_seconds=30,
            min_check_gap_seconds=10, min_evidence_ttl_seconds=35)

    def try_acquire(self, *, health=False, category=None):
        now = self.clock()
        while self.requests and self.requests[0] <= now - 60:
            self.requests.popleft()
        if self.total >= self.cap or self.rate_limited:
            self.denials['session_budget'] += 1
            return False
        if now < self.retry_at or len(self.requests) >= self.per_minute - (0 if health else 1):
            self.denials['rolling_minute'] += 1
            return False
        self.requests.append(now)
        self.total += 1
        self.categories[category or ('health' if health else 'snapshot_or_verification')] += 1
        return True

    def used(self):
        return {'session': self.total, 'cap': self.cap, 'remaining': max(0, self.cap - self.total),
                'minute': len(self.requests)}

    @property
    def denied(self):
        return sum(self.denials.values())

    @property
    def blocked_for(self):
        return max(0, self.retry_at - self.clock())

    def note_rate_limited(self, seconds):
        # This is a finite test. Stop rather than spend the remaining allowance
        # trying to recover a window possibly consumed by another process.
        self.rate_limited = True
        self.retry_at = self.clock() + max(0, seconds)

    def report(self):
        return {**self.used(), 'categories': dict(self.categories), 'denials': dict(self.denials),
                'rate_limited': self.rate_limited}


def adapt_drop(row, *, received_at, request_seconds):
    """Translate transport fields without renewing the original source age."""
    from src.pinnacle.sports import PINNODDS_SPORT_IDS
    sport = PINNODDS_SPORT_IDS.get(str(row.get('sport', '')).upper())
    age = row.get('age_s')
    if sport is None or isinstance(age, bool) or not isinstance(age, (int, float)) or not math.isfinite(age) or age < 0:
        return None
    return {**row, 'sport_id': sport, 'id': row.get('event_id'), 'sect': 'Moneyline',
        'outcome': row.get('side'), 'from_price': row.get('from'), 'to_price': row.get('to'),
        'age_s': age + request_seconds, 'received_at': received_at,
        'pinnodds_backfill': True, 'diagnostic_transport': 'mcp_poll'}


async def run(args):
    directory = args.output.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    os.environ.update(OPERATING_MODE='shadow', DEPLOYMENT_STAGE='shadow', INSTANCE_ROLE='writer',
        PINNODDS_PLAN_DETECTION='false', SHADOW_PAPER_TRADING='true', CONTROL_PLANE_ENABLED='false',
        DASHBOARD_START_PAUSED='false', LOG_FILE=str(directory / 'bot.log'),
        SHADOW_LEDGER_DATABASE_URL='sqlite+aiosqlite:///' + (directory / 'ledger.db').as_posix())
    client = PinnoddsMCP()
    await asyncio.to_thread(client.initialize)
    account = payload(await asyncio.to_thread(client.call, 'get_account_usage', {}))
    account.pop('api_key_prefix', None)
    limits = account.get('plan', {}).get('limits') or {}
    # Conservatively count the account request even if the provider's usage
    # already includes it. Earlier calls in this chat share the same allowance.
    cap = min(args.requests - 1, int(limits.get('perDay', 100)) - int(account.get('usage_today', 0)) - 1,
              int(limits.get('perHour', 100)) - int(account.get('usage_today', 0)) - 1)
    if cap < 2:
        raise RuntimeError('Not enough Pinnodds quota remains for a bounded shadow session')
    budget = RequestBudget(cap, min(18, max(2, int(limits.get('perMin', 20)) - 2)))

    from config import Config
    # Saved dashboard preferences may override environment fields. Force the
    # isolated execution mode again after they load, without saving preferences.
    Config.OPERATING_MODE, Config.DEPLOYMENT_STAGE = 'shadow', 'shadow'
    Config.INSTANCE_ROLE, Config.SUBMISSIONS_ENABLED, Config.PAPER_TRADING = 'writer', False, True
    Config.PINNODDS_PLAN_DETECTION, Config.CONTROL_PLANE_ENABLED = False, False
    Config.SHADOW_LEDGER_DATABASE_URL = Config.LEDGER_DATABASE_URL = os.environ['SHADOW_LEDGER_DATABASE_URL']
    Config.LOG_FILE = str(directory / 'bot.log')
    Config.PINNODDS_API_KEY = client._token
    Config.DASHBOARD_REVISION = ''  # This explicitly authorized shadow start is unpaused.
    from main import LatencyBot
    from src.pinnacle.health import PinnoddsHealthMonitor
    from src.dashboard import diagnostics
    from src.utils.logger import register_secrets
    register_secrets(client._token)
    diagnostics.reset()
    bot = LatencyBot()
    assert not bot.executor.submissions_enabled and bot.executor.paper_trading and bot.paper_exchange is not None

    async def forbidden_venue_write(*args, **kwargs):
        raise RuntimeError('Real venue mutation is fenced during the shadow polling test')
    for name in ('create_order', 'queue_order', 'flush_order_queue', 'cancel_order', 'cancel_all_resting_orders'):
        setattr(bot.kalshi_client, name, forbidden_venue_write)

    # Disable broad discovery so unrelated sport-board requests cannot consume
    # this small test budget. On-demand feed snapshots remain enabled and use
    # the exact production snapshot validation and bootstrap paths.
    bot.market_warmup = None
    bot.pinnodds_boards = []
    bot.pinnodds_structure_boards = {}
    bot.pinnodds_rest_budget = budget
    feed = bot.pinnodds_feed
    feed.rest_budget = budget
    feed.rest_snapshots_enabled = True
    feed.backfill_enabled = False
    bot.pinnodds_health = PinnoddsHealthMonitor(base_url='https://pinnodds.com', api_key=client._token,
        budget=budget, max_write_age_seconds=Config.PINNODDS_STALENESS_SECONDS,
        evidence_ttl_seconds=35, data_silence_seconds=feed.data_silence_seconds,
        silence_threshold_seconds=Config.PINNODDS_DATA_SILENCE_SECONDS, errors=bot.pinnodds_errors)

    report = dict(mode='shadow', source='Pinnodds MCP polling; production parser and strategy',
        started_at=datetime.now(timezone.utc).isoformat(), account=account, requests_requested=args.requests,
        session_request_cap=cap + 1, source_policy=Config.PINNODDS_PLAN,
        production_settings_changed=False, real_venue_writes_fenced=True,
        min_drop_pct=args.min_drop, poll_interval_seconds=args.interval,
        polling_started_at=None, counts={}, polls=[], checkpoints=[])
    counts, seen = Counter(), set()

    def save():
        report['budget'] = budget.report()
        report['counts'] = dict(counts)
        (directory / 'report.json').write_text(json.dumps(report, indent=2, default=str), encoding='utf-8')

    async def polling(self, sports):
        import aiohttp
        self.running = self.connected = True
        self.session = aiohttp.ClientSession()
        from src.pinnacle.sports import resolve_pinnodds_sports
        self._subscribed_sport_ids = set(resolve_pinnodds_sports(sports))
        report['polling_started_at'] = datetime.now(timezone.utc).isoformat()
        deadline = time.monotonic() + args.seconds
        next_status = time.monotonic()
        # The user explicitly authorized paper trading. Keep the normal
        # lifecycle, health, book, signal, mapping, fee and risk gates intact.
        bot.executor.resume_entries()
        while bot.running and time.monotonic() < deadline and budget.total < budget.cap and not budget.rate_limited:
            if budget.try_acquire(category='mcp_drop_poll'):
                begin = time.monotonic()
                try:
                    data = payload(await asyncio.to_thread(client.call, 'get_odds_drops', {
                        'mode': 'live', 'markets': ['moneyline'], 'periods': [0], 'min_drop_pct': args.min_drop,
                        'max_age_sec': 10, 'limit': 100, 'response_format': 'detailed'}))
                except Exception as error:
                    counts['poll_errors'] += 1
                    report['last_poll_error_type'] = type(error).__name__
                    budget.note_rate_limited(60)
                    save()
                    break
                duration = time.monotonic() - begin
                received = time.time()
                self.last_message_at = self.last_data_at = received
                rows = data.get('drops') or []
                poll_id = len(report['polls']) + 1
                (directory / f'poll-{poll_id:03}.json').write_text(json.dumps(data), encoding='utf-8')
                for row in sorted(rows, key=self._oldest_first):
                    counts['observations'] += 1
                    item = adapt_drop(row, received_at=received, request_seconds=duration)
                    if item is None:
                        counts['invalid_transport_row'] += 1
                        continue
                    if row.get('is_live') is not True:
                        counts['non_live'] += 1
                        continue
                    if item['age_s'] > Config.entry_reference_max_age():
                        counts['stale_at_entry_limit'] += 1
                        continue
                    key = self._drop_key(item)
                    if key in seen:
                        counts['duplicate'] += 1
                        continue
                    seen.add(key)
                    counts['fresh_unique_drops'] += 1
                    await self._process_item(item, received, time.monotonic_ns())
                report['polls'].append(dict(index=poll_id, received_at=received, seconds=duration, rows=len(rows)))
                save()
            if time.monotonic() >= next_status:
                status = await bot._control_plane_status()
                (directory / 'status.json').write_text(json.dumps(status, default=str, indent=2), encoding='utf-8')
                checkpoint = dict(at=datetime.now(timezone.utc).isoformat(), budget=budget.report(),
                    counts=dict(counts), trading_mode=bot.executor.trading_mode(),
                    positions=len(status.get('positions', [])), alerts=[a['code'] for a in status.get('alerts', [])])
                report['checkpoints'].append(checkpoint)
                save()
                print(json.dumps(checkpoint), flush=True)
                next_status = time.monotonic() + 30
            await asyncio.sleep(args.interval)
        report['stop_reason'] = ('provider_rate_limit_or_poll_error' if budget.rate_limited else
            'session_request_budget' if budget.total >= budget.cap else 'duration_or_engine_shutdown')
        # Preserve the final running state before the normal safe shutdown.
        report['feed'] = self.get_stats()
        try:
            final = await bot._control_plane_status()
            (directory / 'status-final.json').write_text(json.dumps(final, default=str, indent=2), encoding='utf-8')
        except Exception as error:
            report['status_error_type'] = type(error).__name__
        save()
        bot.request_shutdown()

    feed.run = MethodType(polling, feed)
    save()
    # Startup and shutdown are also bounded; the poll duration starts only
    # after real venue discovery/reconciliation completes.
    task = asyncio.create_task(bot.run())
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=args.seconds + 180)
    except asyncio.TimeoutError:
        report['stop_reason'] = 'startup_or_shutdown_deadline'
        bot.request_shutdown()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=45)
        except asyncio.TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    finally:
        report['failure'] = diagnostics.failure
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        save()
        print(json.dumps({'finished': True, 'budget': budget.report(), 'counts': dict(counts),
                          'failure': diagnostics.failure['reason'] if diagnostics.failure else None}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--requests', type=int, default=100)
    parser.add_argument('--seconds', type=float, default=360)
    parser.add_argument('--interval', type=float, default=3.5)
    parser.add_argument('--min-drop', type=float, default=1)
    args = parser.parse_args()
    if not 3 <= args.requests <= 100 or not 30 <= args.seconds <= 600 or not 3.5 <= args.interval <= 60:
        parser.error('Use 3–100 requests, 30–600 seconds, and an interval of at least 3.5 seconds')
    if not 1 <= args.min_drop <= 90:
        parser.error('Minimum drop must be between 1 and 90 percent')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
