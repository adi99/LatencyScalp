import io
import logging

from src.utils.logger import _ConsoleSafeFormatter


def test_console_formatter_survives_cp1252_incompatible_symbols(monkeypatch):
    stream = io.TextIOWrapper(io.BytesIO(), encoding="cp1252")
    monkeypatch.setattr("src.utils.logger.sys.stdout", stream)
    formatter = _ConsoleSafeFormatter("%(message)s")
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "✓ ready", (), None)

    rendered = formatter.format(record)
    rendered.encode("cp1252")

    assert "ready" in rendered
