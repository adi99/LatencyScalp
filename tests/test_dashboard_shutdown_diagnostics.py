import json
import os
from unittest.mock import Mock

import pytest

from src.dashboard import diagnostics, runner
from src.dashboard.supervisor import Supervisor


@pytest.mark.parametrize('kind,code,reason', [
    ('exception', 1, 'RuntimeError: connection refused'),
    ('handled', 1, 'ValueError: malformed exchange response'),
    ('normal', 0, 'Safe shutdown requested by the operator.'),
    ('exit', 1, 'SystemExit: cannot initialize'),
    ('zero', 0, 'Engine finished normally.'),
    ('config', 1, 'Startup configuration: Missing feed key'),
])
def test_runner_preserves_shutdown_diagnostics(tmp_path, monkeypatch, kind, code, reason):
    monkeypatch.setattr(runner, 'ROOT', tmp_path)
    monkeypatch.setenv('LATENCYSCALP_PROCESS_INSTANCE', 'test-instance')
    monkeypatch.setenv('OPERATING_MODE', 'live')
    def run(*args, **kwargs):
        if kind == 'exception':
            raise RuntimeError('connection refused')
        if kind == 'handled':
            try:
                raise ValueError('malformed exchange response')
            except ValueError as error:
                diagnostics.record_failure(error)
        if kind == 'normal':
            diagnostics.record_stop('Safe shutdown requested by the operator.')
        if kind == 'exit':
            raise SystemExit('cannot initialize')
        if kind == 'zero':
            raise SystemExit()
        if kind == 'config':
            os.environ['LATENCYSCALP_STARTUP_ERRORS'] = json.dumps(['Missing feed key'])
            raise SystemExit(1)
    monkeypatch.setattr(runner.runpy, 'run_path', run)
    with pytest.raises(SystemExit) as error:
        runner.main()
    assert error.value.code == code
    state = json.loads((tmp_path/'data/engine-process.json').read_text())
    assert state['shutdown_reason'] == reason
    assert state['state'] == ('failed' if code else 'stopped')
    service = Supervisor(Mock(), 'token', 'http://127.0.0.1:9090', root=tmp_path)
    exposed = service.process_state()
    assert exposed['shutdown_reason'] == reason and exposed['exit_code'] == code
    assert not exposed['lock_held']


def test_diagnostics_redact_and_keep_first_cause(monkeypatch):
    from src.utils.logger import register_secrets
    diagnostics.reset()
    register_secrets('private-value-test')
    error = RuntimeError('private-value-test ?key=urlsecret x-portal-apikey: headersecret '
                         '-----BEGIN PRIVATE KEY-----\nmaterial\n-----END PRIVATE KEY-----')
    diagnostics.record_failure(error)
    diagnostics.record_failure(ValueError('cleanup failure'))
    rendered = json.dumps(diagnostics.failure)
    for secret in ('private-value-test', 'urlsecret', 'headersecret', 'material', 'cleanup failure'):
        assert secret not in rendered
    assert 'RuntimeError' in rendered
    diagnostics.reset()


def test_unreported_process_exit_is_visible(tmp_path):
    path = tmp_path/'data/engine-process.json'
    path.parent.mkdir()
    path.write_text(json.dumps({'state': 'running', 'instance': 'old', 'pid': 123}))
    service = Supervisor(Mock(), 'token', 'http://127.0.0.1:9090', root=tmp_path)
    state = service.process_state()
    assert state['state'] == 'failed'
    assert 'without a shutdown report' in state['shutdown_reason']
