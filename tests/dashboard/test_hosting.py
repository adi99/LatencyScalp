"""Hosted mode: allowed hosts and the one-time setup code."""
import re

import pytest

from src.dashboard import hosting


HOST = '203-0-113-7.sslip.io'


@pytest.fixture
def hosted_env(monkeypatch, tmp_path):
    monkeypatch.setenv('DASHBOARD_HOSTED', '1')
    monkeypatch.setenv('DASHBOARD_ALLOWED_HOSTS', HOST)
    monkeypatch.delenv('DASHBOARD_SETUP_CODE', raising=False)
    return tmp_path


def test_only_localhost_is_allowed_unless_hosted(monkeypatch):
    monkeypatch.delenv('DASHBOARD_HOSTED', raising=False)
    monkeypatch.setenv('DASHBOARD_ALLOWED_HOSTS', HOST)
    assert hosting.host_allowed('127.0.0.1:8080') and hosting.host_allowed('localhost')
    assert not hosting.host_allowed(HOST)  # the list is ignored outside hosted mode
    monkeypatch.setenv('DASHBOARD_HOSTED', '1')
    assert hosting.host_allowed(HOST) and hosting.host_allowed(HOST.upper() + ':443')
    assert not hosting.host_allowed('evil.example')


def test_setup_codes_are_random_private_and_forgiving_about_format(hosted_env):
    code = hosting.ensure_setup_code(hosted_env)
    assert re.fullmatch(r'([A-HJ-NP-Z2-9]{4}-){3}[A-HJ-NP-Z2-9]{4}', code)
    assert hosting.ensure_setup_code(hosted_env) == code  # stable until used
    assert hosting.setup_code_matches(hosted_env, code.lower().replace('-', ' '))
    assert not hosting.setup_code_matches(hosted_env, 'AAAA-AAAA-AAAA-AAAA')
    assert not hosting.setup_code_matches(hosted_env, None)
    hosting.clear_setup_code(hosted_env)
    assert hosting.setup_code(hosted_env) is None and not hosting.setup_code_matches(hosted_env, code)


def test_an_owner_supplied_code_wins_and_short_codes_never_match(hosted_env, monkeypatch):
    monkeypatch.setenv('DASHBOARD_SETUP_CODE', 'WXYZ-2345-WXYZ-2345')
    assert hosting.ensure_setup_code(hosted_env) == 'WXYZ-2345-WXYZ-2345'
    monkeypatch.setenv('DASHBOARD_SETUP_CODE', 'abc')
    assert not hosting.setup_code_matches(hosted_env, 'abc')
