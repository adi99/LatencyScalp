"""Authoritative shard identities; never infer routing from ticker spelling."""

from decimal import Decimal, InvalidOperation


def exchange_index(value):
    if type(value) is not int or value < 0:
        raise ValueError("Missing or invalid Kalshi exchange_index")
    return value


def shard_cash(balance):
    """Parse IndexedBalance dollars (the top-level balance is in cents)."""
    rows = balance.get('balance_breakdown')
    if not isinstance(rows, list):
        return None
    result = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('Invalid Kalshi shard balance row')
        index = exchange_index(row.get('exchange_index'))
        try:
            cash = Decimal(str(row['balance']))
        except (KeyError, InvalidOperation, ValueError):
            raise ValueError('Invalid Kalshi shard balance') from None
        if not cash.is_finite() or cash < 0 or index in result:
            raise ValueError('Invalid or duplicate Kalshi shard balance')
        result[index] = float(cash)
    return result


class ShardRouting:
    def remember_market_shard(self, market):
        ticker = market.get('ticker') or market.get('market_ticker')
        if not ticker or 'exchange_index' not in market:
            return
        index = exchange_index(market['exchange_index'])
        previous = self.market_shards.get(ticker)
        if previous is not None and previous != index:
            self.market_shards.pop(ticker, None)
            raise ValueError(f'Conflicting shard metadata for {ticker}')
        self.market_shards[ticker] = index

    async def resolve_exchange_index(self, ticker):
        if ticker not in self.market_shards:
            self.remember_market_shard(await self.get_market(ticker))
        if ticker not in self.market_shards:
            raise ValueError(f'No authoritative exchange_index for {ticker}')
        return self.market_shards[ticker]

    def restore_order_route(self, order):
        """Restore durable intent before reconciliation, including unknown sends."""
        self.remember_market_shard(order)
        if order.get('order_id'):
            self.orders_by_id[str(order['order_id'])] = dict(order)

    async def order_exchange_index(self, order_id):
        order = self.orders_by_id.get(str(order_id)) or await self.get_order(order_id)
        self.remember_market_shard(order)
        ticker = order.get('ticker') or order.get('market_ticker')
        if 'exchange_index' in order:
            return exchange_index(order['exchange_index'])
        if not ticker:
            raise ValueError(f'No routing metadata for order {order_id}')
        return await self.resolve_exchange_index(ticker)

    async def group_for_exchange(self, index):
        if not self.order_group_id:
            return None
        state = self.order_group_state or await self.get_order_group()
        if exchange_index(state.get('exchange_index')) != index:
            raise ValueError('Configured order group belongs to a different exchange shard')
        if not state.get('is_auto_cancel_enabled'):
            raise ValueError('Configured order group is triggered')
        return self.order_group_id
