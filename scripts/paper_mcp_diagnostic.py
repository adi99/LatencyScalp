"""Bounded MCP signal/coverage check, plus isolated production paper-exchange drills.

Live-drop observations and synthetic-book drills are reported separately. This
does not weaken the live engine's freshness, mapping, or payout-rule gates.
"""
import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.pinnodds_mcp_probe import PinnoddsMCP


def payload(result):
    if result.get('isError'):
        raise RuntimeError('Pinnodds MCP returned a tool error')
    for block in result.get('content', []):
        if block.get('type') == 'text':
            try:
                return json.JSONDecoder().raw_decode(block['text'])[0]
            except (ValueError, KeyError):
                continue
    raise ValueError('MCP response has no JSON payload')


def token(value):
    return ''.join(c for c in str(value).casefold() if c.isalnum())


async def paper_drills(directory):
    """Real executor and ledger, synthetic books, no network-capable order client."""
    from types import SimpleNamespace
    from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
    from src.storage.ledger import TransactionalLedger
    from src.strategy.executor import TradeExecutor
    from src.strategy.position_manager import PositionManager
    from src.utils.liquidity_filter import FeeCalculator

    class Book:
        def __init__(self):
            self.snapshot = {'yes': []}
        def get_orderbook_snapshot(self, _):
            return self.snapshot
        def is_ready(self, _):
            return True
        def get_age_seconds(self, _):
            return 0
        def set(self, bids=(), asks=()):
            self.snapshot = {'yes': [dict(price=p, size=s, type=kind)
                for kind, rows in [('bid', bids), ('ask', asks)] for p, s in rows]}

    book = Book()
    fees = FeeCalculator(fee_coefficient=.07)
    paper = PaperExchange(book, fee_calculator=fees, latency_seconds=lambda _: .01,
                          latency_jitter=0, confirmation_seconds=0)
    # No real venue object is available to receive an order, even on a bug.
    client = PaperTradingClient(SimpleNamespace(orderbook_manager=book), paper)
    manager = PositionManager(1000, 1000)
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + (directory / 'paper-ledger.db').as_posix())
    await ledger.initialize()
    executor = TradeExecutor(client, manager, ledger, submissions_enabled=False, paper_trading=True,
        metrics_file=str(directory / 'paper-metrics.json'))
    result = {'book_source': 'synthetic', 'real_venue_orders_possible': False, 'steps': []}

    async def submit(key, action, size, price):
        order_id = await executor.execute_trade(ticker='DIAGNOSTIC-GAME', side='yes', action=action,
            price=price, size=size, edge=.2 if action == 'buy' else 0,
            sizing_edge=.2 if action == 'buy' else None,
            client_order_id=key, pinnacle_price=.75 if action == 'buy' else 0,
            close_reason='stop_loss' if action == 'sell' else None)
        if order_id:
            queue = executor.exit_queue if action == 'sell' and executor.exit_queue is not None else executor.order_queue
            request = queue.get_nowait()
            try:
                await executor._process_order(request)
            finally:
                queue.task_done()
        for _ in range(30):
            await asyncio.sleep(.01)
        positions = await manager.get_all_positions()
        result['steps'].append({'action': action, 'requested': size, 'limit_cents': price,
            'order_admitted': bool(order_id), 'held_after': sum(p['size'] for p in positions),
            'urgent_remaining': sum((p.get('urgent_exit') or {}).get('remaining', 0) for p in positions)})

    try:
        book.set(bids=[(51, 100)], asks=[(52, 100)])
        await submit('entry', 'buy', 10, 52)
        await executor.persist_exit_requirement('DIAGNOSTIC-GAME', 'yes', 'stop_loss', 10)
        book.set(bids=[(48, 3), (47, 3), (45, 100)], asks=[(50, 100)])
        from src.strategy.urgent_exit import bounded_bid_plan
        limit, size = bounded_bid_plan(book, 'DIAGNOSTIC-GAME', 'yes', 48, 10, 2)
        await submit('partial-exit', 'sell', size, limit)
        book.set(bids=[], asks=[(50, 100)])
        await submit('empty-book-exit', 'sell', 4, 46)
        book.set(bids=[(54, 10)], asks=[(55, 100)])
        await submit('recovered-price-exit', 'sell', 4, 54)
        result['open_positions'] = len(await manager.get_all_positions())
        result['realized_net_dollars'] = str(await ledger.realized_pnl_total())
        result['completed_metric_slices'] = len(executor.metrics_tracker.trades)
        result['metrics_net_dollars'] = sum(t.pnl or 0 for t in executor.metrics_tracker.trades)
        await executor.metrics_tracker._maybe_write(force=True)
        result['passed'] = ([step['held_after'] for step in result['steps']] == [10, 4, 4, 0]
                            and result['steps'][1]['urgent_remaining'] == 4
                            and result['steps'][2]['urgent_remaining'] == 4)
        return result
    finally:
        await paper.close()
        await ledger.close()


async def run(args):
    from src.pinnacle.sse import PinnoddsSSEClient
    from src.pinnacle.sports import PINNODDS_SPORT_IDS
    from src.polymarket_venue.catalog import PolymarketCatalog, parse_games

    directory = args.output
    directory.mkdir(parents=True, exist_ok=False)
    client = PinnoddsMCP()
    await asyncio.to_thread(client.initialize)
    account = payload(await asyncio.to_thread(client.call, 'get_account_usage', {}))
    account.pop('api_key_prefix', None)
    daily_limit = (account.get('plan', {}).get('limits') or {}).get('perDay')
    if isinstance(daily_limit, (int, float)) and account.get('usage_today', 0) + args.polls + 2 > daily_limit:
        raise RuntimeError('Insufficient daily Pinnodds quota for the requested bounded diagnostic')
    status = payload(await asyncio.to_thread(client.call, 'get_feed_status', {}))
    report = {'started_at': datetime.now(timezone.utc).isoformat(), 'transport': 'Pinnodds MCP polling',
        'mode': 'paper diagnostic', 'account': account, 'provider_health': status,
        'misconfigured_mcp_env_name': client.misconfigured_env_name, 'polls': [],
        'live_market_trades': 0, 'live_market_pnl': None, 'issues': []}
    catalog = PolymarketCatalog(max_pages=10, lookahead_days=1)
    try:
        markets = await asyncio.wait_for(catalog.fetch_markets(), timeout=45)
        games = parse_games(markets)
        report['venue_catalog'] = {'venue': 'polymarket', 'markets': len(markets), 'games': len(games),
            'matching_policy': 'exact normalized team pair only; coverage diagnostic, not trading authorization'}
    except Exception as error:
        games = []
        report['venue_catalog'] = {'error_type': type(error).__name__}
    finally:
        if catalog._session:
            await catalog._session.close()

    counts = Counter()
    for index in range(args.polls):
        request_start = time.time()
        data = payload(await asyncio.to_thread(client.call, 'get_odds_drops', {
            'mode': 'live', 'markets': ['moneyline'], 'periods': [0],
            'max_age_sec': 600, 'limit': 25, 'response_format': 'detailed'}))
        received = time.time()
        rows = data.get('drops', [])
        feed = PinnoddsSSEClient(source_max_age_seconds=5, rest_snapshots_enabled=False)
        observations = []
        for row in rows:
            counts['rows'] += 1
            age = row.get('age_s')
            candidates = [g.event_id for g in games
                if {token(o.name) for o in g.outcomes if not o.is_draw} == {token(row.get('home')), token(row.get('away'))}]
            reason = ('prematch_rejected' if row.get('is_live') is not True else
                'stale_source' if not isinstance(age, (int, float)) or age + received - request_start > 5 else
                'no_exact_venue_match' if not candidates else 'requires_reviewed_mapping_rules_and_current_book')
            counts[reason] += 1
            # Verify that the raw MCP shape is not silently treated as SSE.
            raw = feed._adapt_to_pipeline_messages(dict(row))
            counts['raw_pipeline_messages'] += len(raw)
            sport_id = PINNODDS_SPORT_IDS.get(str(row.get('sport', '')).upper())
            observations.append({'event_id': row.get('event_id'), 'home': row.get('home'),
                'away': row.get('away'), 'sport_id': sport_id, 'age_s_at_response': age,
                'is_live': row.get('is_live'), 'decision': reason, 'exact_venue_candidates': candidates})
        (directory / f'drops-{index + 1}.json').write_text(json.dumps(data, indent=2), encoding='utf-8')
        report['polls'].append({'received_at': datetime.fromtimestamp(received, timezone.utc).isoformat(),
            'request_seconds': received - request_start, 'rows': observations})
        report['counts'] = dict(counts)
        (directory / 'report.json').write_text(json.dumps(report, indent=2, default=str), encoding='utf-8')
        print(json.dumps({'poll': index + 1, 'rows': len(rows), 'counts': dict(counts)}), flush=True)
        if index + 1 < args.polls:
            await asyncio.sleep(args.interval)
    report['counts'] = dict(counts)
    report['synthetic_paper_drills'] = await paper_drills(directory)
    report['issues'] = ['MCP is a polling interface, not a replacement for SSE latency evidence.']
    if client.misconfigured_env_name:
        report['issues'].append('Configured bearer_token_env_var contains a literal token instead of an environment-variable name.')
    if counts['prematch_rejected']:
        report['issues'].append('Live-mode results contain rows explicitly marked is_live=false; reject them per row.')
    if counts['raw_pipeline_messages'] == 0:
        report['issues'].append('Raw MCP rows did not produce any complete verified strategy input; they are not interchangeable with SSE alerts.')
    report['finished_at'] = datetime.now(timezone.utc).isoformat()
    (directory / 'report.json').write_text(json.dumps(report, indent=2, default=str), encoding='utf-8')
    print(json.dumps({'report': str(directory / 'report.json'), 'paper_drills_passed': report['synthetic_paper_drills']['passed']}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--polls', type=int, default=3)
    parser.add_argument('--interval', type=float, default=20)
    parser.add_argument('--drills-only', action='store_true', help='Offline synthetic-book execution drills only; no MCP calls')
    args = parser.parse_args()
    if not 1 <= args.polls <= 5 or not 10 <= args.interval <= 60:
        parser.error('Use 1–5 polls and a 10–60 second interval to bound Trial quota use')
    os.environ.update(OPERATING_MODE='shadow', DEPLOYMENT_STAGE='shadow', INSTANCE_ROLE='writer',
                      PINNODDS_PLAN_DETECTION='false')
    if args.drills_only:
        args.output.mkdir(parents=True, exist_ok=False)
        report = asyncio.run(paper_drills(args.output))
        (args.output / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
        print(json.dumps(report, indent=2))
        return
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
