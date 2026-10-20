"""Explicit read-only connection checks; does not start a feed or submit orders."""
import asyncio
import json
from src.dashboard.preferences import Preferences, VENUE_CONNECTIONS
from src.dashboard.product import probe
from src.utils.logger import register_secrets


async def check_connections():
    store = Preferences()
    data = store.read()
    venues = data['values'].get('TRADING_VENUES', 'kalshi')
    results = []
    for alternatives in VENUE_CONNECTIONS[venues]:
        name = next((name for name in alternatives if name in data['credentials']), alternatives[0])
        try:
            values = store.credential(name)
            if not values:
                results.append({'connection': name, 'state': 'missing', 'next_action': 'Save this connection in Connections'})
                continue
            register_secrets(*values.values())
            result = await asyncio.wait_for(probe(name, {**data['values'], **values}), timeout=30)
            results.append({'connection': name, 'state': 'passed' if result.get('ok') else 'blocked',
                **({'sse': result.get('sse')} if name == 'pinnodds' else {}),
                'next_action': 'Inspect engine readiness after starting paused' if result.get('ok') else 'Check credentials and subscription in Connections'})
        except Exception:
            results.append({'connection': name, 'state': 'unknown', 'next_action': 'Check connectivity and credential availability in Connections'})
    return {'venues': venues, 'checks': results, 'live_books': 'Not tested; inspect the paused engine'}


if __name__ == '__main__':
    print(json.dumps(asyncio.run(check_connections())))
