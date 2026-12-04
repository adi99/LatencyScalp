"""Hosted mode: allowed hosts and the one-time setup code."""

import re

import pytest

from src.dashboard import hosting, hosted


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


# Hosted

def test_the_public_hostname_is_the_owners_domain_or_the_ip_on_sslip(monkeypatch):
    monkeypatch.setenv('PUBLIC_HOSTNAME', 'Bot.Example.com.')
    assert hosted.public_hostname() == 'bot.example.com'
    monkeypatch.setenv('PUBLIC_HOSTNAME', 'not a host')
    with pytest.raises(SystemExit):
        hosted.public_hostname()
    monkeypatch.delenv('PUBLIC_HOSTNAME')
    monkeypatch.delenv('PUBLIC_IP', raising=False)
    assert hosted.public_hostname(fetch=lambda url: '203.0.113.7\n') is None  # documentation range is not global
    assert hosted.public_hostname(fetch=lambda url: '8.8.4.4') == '8-8-4-4.sslip.io'
    answers = iter([OSError('down'), '1.1.1.1'])

    def flaky(url):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer
    assert hosted.public_hostname(fetch=flaky) == '1-1-1-1.sslip.io'
    monkeypatch.setenv('PUBLIC_IP', '9.9.9.9')
    assert hosted.public_hostname(fetch=lambda url: 1 / 0) == '9-9-9-9.sslip.io'


@pytest.mark.parametrize('invalid', ['<html>Proxy error</html>', '10.0.0.1', '224.0.0.1'])
def test_ip_discovery_skips_invalid_responses(monkeypatch, invalid):
    monkeypatch.delenv('PUBLIC_IP', raising=False)
    answers = iter([invalid, '1.1.1.1\n'])
    assert hosted.detect_public_ip(fetch=lambda _: next(answers)) == '1.1.1.1'
