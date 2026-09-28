"""Logging configuration."""

import logging
import json
import os
import re
import sys
from contextvars import ContextVar
from pathlib import Path
from typing import Optional


_log_context: ContextVar[dict] = ContextVar("log_context", default={})
CORRELATION_FIELDS = (
    "strategy_run_id", "client_order_id", "order_id", "fill_id", "event_id", "market_ticker"
)
_SECRET_VALUES: set[str] = set()
_REDACTION_PATTERNS = (
    re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)[^\s,;]+"),
    re.compile(r"(?i)((?:api[_-]?key|token|password|secret)\s*[:=]\s*)[^\s,;]+"),
    re.compile(r"(?i)(postgresql(?:\+asyncpg)?://[^:/\s]+:)[^@\s]+(@)"),
    re.compile(r"-----BEGIN [^-]+ PRIVATE KEY-----.*?-----END [^-]+ PRIVATE KEY-----", re.S),
)


def register_secrets(*values: Optional[str]) -> None:
    """Register runtime credentials and sensitive file paths for exact redaction."""
    _SECRET_VALUES.update(str(value) for value in values if value)


def redact_secrets(value: str) -> str:
    """Remove registered values and common credential forms from log output."""
    rendered = str(value)
    for secret in sorted(_SECRET_VALUES, key=len, reverse=True):
        rendered = rendered.replace(secret, "[REDACTED]")
    for pattern in _REDACTION_PATTERNS:
        rendered = pattern.sub(
            lambda match: (
                f"{match.group(1)}[REDACTED]{match.group(2)}"
                if pattern.groups == 2 else f"{match.group(1)}[REDACTED]"
                if pattern.groups == 1 else "[REDACTED PRIVATE KEY]"
            ),
            rendered,
        )
    return rendered


def set_log_context(**fields) -> None:
    """Set process/task correlation fields included by every project formatter."""
    current = dict(_log_context.get())
    current.update({key: value for key, value in fields.items() if value is not None})
    _log_context.set(current)


class _CorrelationFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        fields = dict(_log_context.get())
        fields.update({
            key: getattr(record, key) for key in CORRELATION_FIELDS
            if getattr(record, key, None) is not None
        })
        rendered = f"{message} | {json.dumps(fields, default=str, sort_keys=True)}" if fields else message
        return redact_secrets(rendered)


class _ConsoleSafeFormatter(_CorrelationFormatter):
    """Keep logging operational when a Windows console cannot encode Unicode."""

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
        return message.encode(encoding, errors="backslashreplace").decode(encoding)


def get_logger(
    name: str, log_file: Optional[str] = None, level: Optional[str] = None
) -> logging.Logger:
    """
    Get configured logger.
    
    Args:
        name: Logger name
        log_file: Optional log file path
        level: Log level. Defaults to the process-wide ``LOG_LEVEL`` value.
        
    Returns:
        Configured logger
    """
    logger = logging.getLogger(name)
    effective_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    
    # Only configure if not already configured
    if not logger.handlers:
        logger.setLevel(getattr(logging, effective_level, logging.INFO))
        
        # Console handler with color
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.DEBUG)
        
        # Format with colors
        console_format = _ConsoleSafeFormatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(console_format)
        logger.addHandler(console_handler)
        
        # File handler if specified
        if log_file:
            log_path = Path(log_file)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setLevel(logging.DEBUG)
            file_format = _CorrelationFormatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            file_handler.setFormatter(file_format)
            logger.addHandler(file_handler)
    
    return logger
