import asyncio
import json

import pytest

from scripts.paper_mcp_diagnostic import paper_drills, payload


def test_mcp_json_payload_accepts_provider_truncation_trailer():
    result = {'content': [{'type': 'text', 'text': '{"drops":[]}\nshowing 25 of 82'}]}
    assert payload(result) == {'drops': []}
    with pytest.raises(RuntimeError):
        payload({'isError': True})


@pytest.mark.asyncio
async def test_paper_execution_drills_close_without_bookkeeping_warnings(tmp_path, caplog, capsys):
    report = await paper_drills(tmp_path)
    assert report['passed']
    assert [s['held_after'] for s in report['steps']] == [10, 4, 4, 0]
    assert report['completed_metric_slices'] == 3
    assert report['metrics_net_dollars'] == pytest.approx(float(report['realized_net_dollars']))
    assert 'not found in open trades' not in capsys.readouterr().out
    assert 'unknown client_order_id' not in caplog.text
    assert json.loads((tmp_path / 'paper-metrics.json').read_text())['open_trades'] == {}


@pytest.mark.asyncio
@pytest.mark.parametrize('reported_fill_count', [0, 1])
async def test_terminal_stream_finishes_before_http_response(reported_fill_count, caplog):
    from types import SimpleNamespace
    from src.storage.ledger import TransactionalLedger
    from src.strategy.executor import TradeExecutor
    from src.strategy.position_manager import PositionManager
    from tests.test_paper_exchange import Book, exchange, client, KX
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    book = Book()
    book.set(KX, asks=[(52, 10)], bids=[])
    paper, _, _ = exchange(book)
    paper_client = client(paper)
    manager = PositionManager(1000, 1000)
    await manager.add_position(KX, 'yes', 4, 50, .1)
    executor = TradeExecutor(paper_client, manager, ledger, submissions_enabled=False, paper_trading=True)
    original = paper_client.create_order

    async def delayed_response(**kwargs):
        response = await original(**kwargs)
        while executor._background_tasks:
            await asyncio.gather(*list(executor._background_tasks))
        response['order']['fill_count_fp'] = f'{reported_fill_count:.2f}'
        return response

    paper_client.create_order = delayed_response
    try:
        await executor.execute_trade(ticker=KX, side='yes', action='sell', price=48, size=4,
                                     edge=0, client_order_id='empty-exit')
        await executor._process_order(executor.exit_queue.get_nowait())
        assert 'unknown client_order_id' not in caplog.text
        assert 'empty-exit' not in executor.trade_metadata
        assert not await manager.get_pending_orders()
        assert (await manager.get_position(KX, 'yes'))['size'] == 4
        assert executor.fill_mismatch_count == reported_fill_count
        if reported_fill_count:
            assert executor._entries_blocked
    finally:
        await paper.close()
        await ledger.close()
