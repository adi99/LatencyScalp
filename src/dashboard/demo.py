"""Explicit preview fixtures; this module never opens an account or ledger."""
import math
import time
from datetime import datetime, timezone


def demo_snapshot():
    now = time.time()
    stamp = lambda t: datetime.fromtimestamp(t, timezone.utc).isoformat()
    events = [('KXNBA-BOS-NYK', 'Basketball'), ('KXMLB-LAD-SD', 'Baseball'),
              ('KXTENNIS-SINNER-ALCARAZ', 'Tennis'), ('KXNFL-KC-BUF', 'American football')]
    positions, orders, trades = [], [], []
    for i, (ticker, sport) in enumerate(events):
        bid = round(53 + i*3 + math.sin(now/8+i), 2)
        positions.append({'id': ticker+':yes', 'ticker': ticker, 'side': 'yes', 'quantity': str(20+i*5),
            'cost': str((20+i*5)*.49), 'entry_price': '49', 'entry_fees': '.25', 'entry_time': stamp(now-18-i*5),
            'target': 65+i*2, 'sport': sport, 'mode': 'demo', 'bid': bid, 'unrealized_pnl': str(round((bid-49)*(20+i*5)/100-.5,2)),
            'quote_status': 'Fresh', 'pending_exit': i == 2})
    for i in range(12):
        ticker,sport = events[i%4]
        orders.append({'id': f'preview-order-{i}', 'exchange_id': f'preview-{i}', 'ticker': ticker, 'sport': sport,
            'side': 'yes', 'action': 'sell' if i%2 else 'buy', 'mode': 'demo', 'time': stamp(now-30-i*80),
            'price': str(49+i), 'quantity': '25', 'filled_quantity': '25' if i%4 else '10',
            'fees': '.42', 'status': 'filled' if i%4 else 'cancelled'})
        trades.append({'id': f'preview-fill-{i}', 'ticker': ticker, 'sport': sport, 'side': 'yes', 'mode': 'demo',
            'time': stamp(now-60-i*110), 'quantity': '25', 'exit_price': '61', 'entry_cost': str(round(12.25+i*.31,2)),
            'entry_fees': '.42', 'exit_fees': '.42', 'net_pnl': str(round(2.16-i*.31,2)),
            'entry_time': stamp(now-88-i*110), 'reason': ['convergence','break_even','timeout'][i%3],
            'status': 'Closed' if i%3 else 'Partial exit', 'accounting_available': True})
    return {'ledger_available': True, 'positions': positions, 'positions_total': 4, 'exposure': '53.90',
        'daily_pnl': '24.16', 'accounting_day': stamp(now)[:10], 'accounting_at': stamp(now),
        'orders': {'items': orders, 'total': 12, 'limit': 25, 'offset': 0},
        'trades': {'items': trades, 'total': 12, 'limit': 25, 'offset': 0},
        'engine_online': True, 'mode': 'demo', 'trading_mode': 'active', 'ready': True,
        'feeds': {'kalshi_connected': True, 'pinnodds_connected': True, 'books_synchronized': True, 'pinnodds_age_seconds': .4},
        'alerts': []}
