"""Hosted container entry point: the public hostname."""
import pytest

from src.dashboard import hosted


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
