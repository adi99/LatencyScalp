import io
import logging

from src.utils.logger import (
    _ConsoleSafeFormatter,
    _CorrelationFormatter,
    redact_secrets,
    register_secrets,
)


def test_console_formatter_survives_cp1252_incompatible_symbols(monkeypatch):
    stream = io.TextIOWrapper(io.BytesIO(), encoding="cp1252")
    monkeypatch.setattr("src.utils.logger.sys.stdout", stream)
    formatter = _ConsoleSafeFormatter("%(message)s")
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "✓ ready", (), None)

    rendered = formatter.format(record)
    rendered.encode("cp1252")

    assert "ready" in rendered


def test_log_redaction_removes_registered_and_structured_secrets():
    register_secrets("exact-secret", "/run/secrets/private-key.pem")
    rendered = redact_secrets(
        "exact-secret /run/secrets/private-key.pem "
        "Authorization: Bearer abc123 api_key=key123 password=hunter2 "
        "postgresql+asyncpg://bot:database-password@db/ledger "
        "-----BEGIN RSA PRIVATE KEY-----material-----END RSA PRIVATE KEY-----"
    )
    for secret in (
        "exact-secret", "private-key.pem", "abc123", "key123", "hunter2",
        "database-password", "material",
    ):
        assert secret not in rendered
    assert rendered.count("[REDACTED]") >= 6
    assert "[REDACTED PRIVATE KEY]" in rendered


def test_correlation_formatter_redacts_context_and_message():
    register_secrets("context-token")
    formatter = _CorrelationFormatter("%(message)s")
    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1, "token=context-token", (), None
    )
    record.order_id = "context-token"
    rendered = formatter.format(record)
    assert "context-token" not in rendered
    assert "[REDACTED]" in rendered


def test_drain_waits_for_queued_records_to_be_written():
    from src.utils.logger import DiagnosticDispatcher
    written = []
    handler = logging.Handler()
    handler.handle = lambda record: written.append(record.getMessage())
    dispatcher = DiagnosticDispatcher()
    try:
        for i in range(50):
            dispatcher.submit(logging.LogRecord("t", logging.WARNING, __file__, i, f"m{i}", (), None), [handler])
        assert dispatcher.drain(timeout=5)
        assert len(written) == 50
    finally:
        dispatcher.close()
