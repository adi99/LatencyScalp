"""Read-only discovery of an existing Kalshi strategy account and order group."""
import asyncio

from aiohttp import ClientSession, ClientTimeout

from src.kalshi.auth import KalshiAuth


def account_fields(name):
    prefix = 'KALSHI_DEMO' if name == 'kalshi_demo' else 'KALSHI'
    return prefix + '_SUBACCOUNT', prefix + '_ORDER_GROUP_ID'


async def discover_account(name, credentials, preferred):
    prefix = 'KALSHI_DEMO' if name == 'kalshi_demo' else 'KALSHI_PROD'
    origin = 'https://external-api.demo.kalshi.co' if name == 'kalshi_demo' else 'https://external-api.kalshi.com'
    sub_field, group_field = account_fields(name)
    auth = await asyncio.to_thread(KalshiAuth, credentials[prefix + '_API_KEY_ID'], credentials[prefix + '_PRIVATE_KEY'])
    async with ClientSession(timeout=ClientTimeout(total=8)) as client:
        async def get(path, **params):
            path = '/trade-api/v2' + path
            async with client.get(origin + path, params=params,
                                  headers=auth.get_headers('GET', path), allow_redirects=False) as response:
                if response.status != 200:
                    raise ValueError(f'Kalshi account discovery returned HTTP {response.status}. Check key permissions and account access.')
                return await response.json()

        async with asyncio.timeout(15):
            data = await get('/portfolio/subaccounts/balances')
            rows = data.get('subaccount_balances')
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise ValueError('Kalshi returned an unexpected subaccount response.')
            accounts = sorted({row['subaccount_number'] for row in rows
                               if type(row.get('subaccount_number')) is int and 1 <= row['subaccount_number'] <= 63})
            chosen = preferred.get(sub_field)
            if chosen not in accounts:
                if len(accounts) != 1:
                    raise ValueError('No dedicated subaccount exists. Create one in Kalshi first.' if not accounts else
                                     'Multiple subaccounts found. Select the bot subaccount in Settings, save, then save this connection again.')
                chosen = accounts[0]
            data = await get('/portfolio/order_groups', subaccount=chosen)
            rows = data.get('order_groups')
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise ValueError('Kalshi returned an unexpected order-group response.')
            # This engine currently controls exchange shard zero only.
            groups = {row['id'] for row in rows if row.get('exchange_index', 0) == 0
                      and isinstance(row.get('id'), str) and row['id']
                      and row.get('is_auto_cancel_enabled') is True}
            group = preferred.get(group_field)
            if group not in groups:
                if len(groups) != 1:
                    raise ValueError(f'No enabled order group found for subaccount {chosen}. Create or enable a group in Kalshi first.' if not groups else
                                     f'Multiple order groups found for subaccount {chosen}. Enter the bot group in Settings, save, then save this connection again.')
                group = next(iter(groups))
            return {sub_field: chosen, group_field: group}
