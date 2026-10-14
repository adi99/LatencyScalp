import json
from unittest.mock import AsyncMock
import pytest
from src.dashboard.alerts import WebhookAlerts
from src.dashboard.readiness import readiness
from src.pinnacle.shadow_experiment import DropExperiment
from src.dashboard.readiness import book_evidence
from types import SimpleNamespace
from unittest.mock import Mock


def test_book_evidence_reports_oldest_confirmation_and_missing_snapshots():
    manager = SimpleNamespace(snapshot_received={'fresh': True, 'stale': True, 'missing': False},
        get_age_seconds=lambda ticker: {'fresh': 1, 'stale': 12, 'missing': None}[ticker],
        is_ready=lambda ticker: ticker != 'missing')
    result = book_evidence(manager, 5, now=100)['kalshi']
    assert result == {'markets': 3, 'stale': 2, 'oldest_confirmed_at': 88, 'max_age_seconds': 5}


def test_book_evidence_routes_polymarket_and_keeps_venue_age_separate():
    from src.kalshi.websocket import KalshiOrderbookManager
    from src.polymarket_venue.market_stream import PolymarketBooks
    from src.polymarket_venue.orderbook_view import PolymarketOrderbookView
    from src.venues.composite import VenueOrderbookManager
    books = PolymarketBooks(clock=lambda: 10)
    books.apply({'event_type': 'book', 'asset_id': 'token', 'bids': [], 'asks': []})
    manager = VenueOrderbookManager(KalshiOrderbookManager(), PolymarketOrderbookView(books))
    evidence = book_evidence(manager, 2, now=100)
    assert evidence['kalshi']['markets'] == 0
    assert evidence['polymarket']['oldest_confirmed_at'] == 100
    assert evidence['polymarket']['stale'] == 0


@pytest.mark.asyncio
async def test_background_watchdog_sends_without_dashboard_clients(tmp_path, monkeypatch):
    import asyncio
    from src.dashboard import alerts as module
    service = SimpleNamespace(engine=AsyncMock(side_effect=ConnectionError()),
                              process_state=Mock(return_value={'state': 'failed'}))
    alerts = WebhookAlerts(tmp_path / 'alerts.json', 'https://alerts.example/hook')
    alerts.send = AsyncMock()
    async def stop(_):
        raise asyncio.CancelledError()
    monkeypatch.setattr(module.asyncio, 'sleep', stop)
    with pytest.raises(asyncio.CancelledError):
        await alerts.monitor(service)
    assert alerts.send.call_args.args[0]['code'] == 'engine_unreachable'


def test_readiness_distinguishes_attempt_from_success_and_missing_cash():
    rows = {row['code']: row for row in readiness({'feeds': {'pinnodds_health': {
        'state': 'expired', 'last_attempted_at': 200, 'last_successful_at': 100}},
        'risk': {'block_reason': 'uncertain', 'execution_quality_suspension_reason': 'slow acknowledgements'},
        'not_ready_reasons': ['trading_paused']})}
    assert rows['upstream_health']['evidence_at'] == 100
    assert rows['upstream_health']['last_attempted_at'] == 200
    assert rows['cash_kalshi']['state'] == 'unknown'
    assert rows['reconciliation']['state'] == 'blocked'
    assert rows['unresolved_orders']['state'] == 'blocked'
    assert rows['execution_quality']['state'] == 'blocked'
    assert rows['trading_paused']['action']
    assert readiness(None)[0]['evidence_at'] is None


@pytest.mark.asyncio
async def test_webhook_retry_survives_restart_and_deduplicates(tmp_path):
    path = tmp_path / 'alerts.json'
    alerts = WebhookAlerts(path, 'https://alerts.example/hook')
    alerts.observe({'disk_full'})
    alerts.observe({'disk_full'})
    assert len(alerts.state['pending']) == 1
    event_id = alerts.state['pending'][0]['id']
    alerts.send = AsyncMock(side_effect=TimeoutError())
    with pytest.raises(TimeoutError):
        await alerts.deliver()
    restarted = WebhookAlerts(path, 'https://alerts.example/hook')
    restarted.send = AsyncMock()
    await restarted.deliver()
    assert restarted.send.call_args.args[0]['id'] == event_id
    assert WebhookAlerts(path).state['pending'] == []
    restarted.observe(set())
    assert restarted.state['pending'][0]['state'] == 'resolved'
    restarted.observe({'disk_full'})
    assert restarted.state['pending'][-1]['id'] != event_id


@pytest.mark.parametrize('url', ['http://example.com', 'https://user:pass@example.com', 'https://example.com/#secret'])
def test_webhook_requires_https_without_embedded_credentials(tmp_path, url):
    with pytest.raises(ValueError):
        WebhookAlerts(tmp_path / 'alerts.json', url)


def test_shadow_threshold_comparison_is_not_realized_performance():
    experiment = DropExperiment()
    experiment.consume(json.dumps([{'from_price': 2, 'to_price': 1.96},
                                   {'from_price': 2, 'to_price': 1.8},
                                   {'from_price': 'NaN', 'to_price': 1.5}]))
    experiment.consume('bad json')
    report = experiment.report({'fill_count': 20})
    assert report['additional_signals'] == report['baseline_signals'] == 1
    assert report['invalid_records'] == 2
    assert report['additional_signal_realized_quality'] is None
    assert not report['promotion_allowed']
    assert report['processing_p95_ms'] >= 0
    with pytest.raises(ValueError):
        DropExperiment(.5)
    with pytest.raises(ConnectionError):
        experiment.consume('{"type":"error"}')


@pytest.mark.asyncio
async def test_webhook_transport_disallows_redirect_and_uses_event_identity(tmp_path, monkeypatch):
    from src.dashboard import alerts as module
    response = SimpleNamespace(status=302)
    class Context:
        def __init__(self, value): self.value = value
        async def __aenter__(self): return self.value
        async def __aexit__(self, *args): pass
    post = Mock(return_value=Context(response))
    monkeypatch.setattr(module, 'ClientSession', lambda **kwargs: Context(SimpleNamespace(post=post)))
    alerts = WebhookAlerts(tmp_path / 'alerts.json', 'https://alerts.example/hook', 'private-token')
    alerts.observe({'disk_full'})
    with pytest.raises(RuntimeError):
        await alerts.deliver()
    assert post.call_args.kwargs['allow_redirects'] is False
    assert post.call_args.kwargs['headers']['Authorization'] == 'Bearer private-token'
    assert len(alerts.state['pending']) == 1
    response.status = 204
    await alerts.deliver()
    assert not alerts.state['pending']


@pytest.mark.asyncio
@pytest.mark.parametrize('socket_timeout', [False, True])
async def test_shadow_sse_frames_multiline_data_and_fails_on_disconnect(monkeypatch, socket_timeout):
    import io
    from src.pinnacle import shadow_experiment as module
    class Context:
        def __init__(self, value): self.value = value
        async def __aenter__(self): return self.value
        async def __aexit__(self, *args): pass
    async def content():
        for line in [b': heartbeat\n', b'\n', b'data: [\n',
                     b'data: {"from_price":2,"to_price":1.96}]\n', b'\n']:
            yield line
        if socket_timeout:
            raise TimeoutError('transport timed out')
    get = Mock(return_value=Context(SimpleNamespace(status=200, content=content())))
    monkeypatch.setattr(module.aiohttp, 'ClientSession', lambda **kwargs: Context(SimpleNamespace(get=get)))
    experiment, recording = DropExperiment(), io.StringIO()
    experiment.started -= 30  # Time before collect() cannot turn a socket failure into success.
    with pytest.raises(TimeoutError if socket_timeout else ConnectionError):
        await module.collect(experiment, 'dedicated-key', 5, recording)
    assert experiment.additional_signals == 1
    assert json.loads(recording.getvalue())['payload'][0]['to_price'] == 1.96
    assert get.call_args.kwargs['params'] == {'min_drop': 1}
    assert get.call_args.kwargs['headers'] == {'x-api-key': 'dedicated-key'}


def test_release_drills_refuse_skipped_acceptance_tests(tmp_path, monkeypatch):
    from scripts import recovery_drills
    output = tmp_path / 'report.xml'
    def fake_run(*args, **kwargs):
        output.write_text('<testsuites><testsuite tests="4" skipped="1" /></testsuites>')
    monkeypatch.setattr(recovery_drills.subprocess, 'run', fake_run)
    with pytest.raises(RuntimeError, match='without skips'):
        recovery_drills.run(output)
