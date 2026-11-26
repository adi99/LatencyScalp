"""Alert titles, severities, runbooks and per-alert rules."""
import pytest

from src.dashboard import alert_catalog
from src.dashboard.alert_catalog import AlertRules, describe, message


def test_every_engine_alert_code_has_a_runbook():
    import inspect
    import main
    source = inspect.getsource(main.LatencyBot)
    raised = set(__import__('re').findall(r'"([a-z_]+)"\s*,\s*[^)]*\)\s*$|alert\([^,]+,\s*[\'"]([a-z_]+)[\'"]', source, flags=0))
    codes = {code for pair in raised for code in pair if code}
    assert codes and codes <= set(alert_catalog.CATALOG), codes - set(alert_catalog.CATALOG)
    for code, (title, severity, runbook) in alert_catalog.CATALOG.items():
        assert title and severity in alert_catalog.SEVERITIES and len(runbook) > 40


def test_unknown_codes_still_get_a_title_and_advice():
    title, severity, runbook = describe('brand_new_problem')
    assert (title, severity) == ('Brand new problem', 'warning') and 'engine log' in runbook


def test_messages_lead_with_severity_title_and_what_to_do():
    text = message({'code': 'disk_space_exhaustion', 'state': 'critical'})
    assert text.startswith('🔴 URGENT: Disk space is running out\nWhat to do: Free space')
    assert message({'code': 'disk_space_exhaustion', 'state': 'resolved'}).startswith('✅ Resolved: Disk space')


def test_rules_are_validated_saved_and_a_broken_file_mutes_nothing(tmp_path):
    rules = AlertRules(tmp_path / 'rules.json')
    assert rules.rule('pipeline_latency') == (True, 0)
    rules.save({'pipeline_latency': {'deliver': True, 'delay_seconds': 300}, 'portfolio_loss_cooldown': {'deliver': False}})
    assert rules.rule('pipeline_latency') == (True, 300) and rules.rule('portfolio_loss_cooldown') == (False, 0)
    for bad in ({'x': {'deliver': 'yes'}}, {'x': {'delay_seconds': -1}}, {'x': {'delay_seconds': 90000}}, {'x': {'other': 1}}, []):
        with pytest.raises(ValueError):
            rules.save(bad)
    (tmp_path / 'rules.json').write_text('not json')
    assert rules.rule('portfolio_loss_cooldown') == (True, 0)
    recommended = alert_catalog.recommended()
    assert recommended['disk_space_exhaustion']['delay_seconds'] == 0 and recommended['pipeline_latency']['delay_seconds'] == 300
