"""Logging configuration."""

import logging
import json
import re
import sys
import atexit
import copy
import os
import queue
import threading
import time
import math
from collections import OrderedDict
from contextvars import ContextVar
from pathlib import Path
from typing import Optional


_log_context: ContextVar[dict] = ContextVar("log_context", default={})
CORRELATION_FIELDS = (
    "strategy_run_id", "client_order_id", "order_id", "fill_id", "event_id", "market_ticker"
)
_SECRET_VALUES: set[str] = set()
_secret_lock = threading.Lock()
_REDACTION_PATTERNS = (
    re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)[^\s,;]+"),
    re.compile(r"(?i)((?:api[_-]?key|token|password|secret)\s*[:=]\s*)[^\s,;]+"),
    re.compile(r"(?i)(postgresql(?:\+asyncpg)?://[^:/\s]+:)[^@\s]+(@)"),
    re.compile(r"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----.*?-----END (?:[A-Z]+ )?PRIVATE KEY-----", re.S),
    re.compile(r"(?i)((?:x-portal-apikey|x-api-key|kalshi-access-key|kalshi-access-signature)\s*[:=]\s*)[^\s,;]+"),
    re.compile(r"(?i)([?&](?:key|token|api_key)=)[^\s&#]+"),
)


def register_secrets(*values: Optional[str]) -> None:
    """Register runtime credentials and sensitive file paths for exact redaction."""
    with _secret_lock:
        _SECRET_VALUES.update(str(value) for value in values if value)


def redact_secrets(value: str) -> str:
    """Remove registered values and common credential forms from log output."""
    rendered = str(value)
    with _secret_lock:
        secrets = sorted(_SECRET_VALUES, key=len, reverse=True)
    for secret in secrets:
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
        fields = dict(getattr(record, '_correlation_context', _log_context.get()))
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


class DiagnosticDispatcher:
    """Bounded best-effort diagnostics; never used for durable trading state."""

    def __init__(self, capacity=4096, sample_burst=10, sample_window=1.0):
        if capacity < 1 or sample_burst < 1 or not math.isfinite(sample_window) or sample_window <= 0:
            raise ValueError('Logging queue and sampling limits must be positive')
        self.queue = queue.Queue(maxsize=capacity)
        self.sample_burst, self.sample_window = sample_burst, sample_window
        self._sites = OrderedDict()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._counts = dict(enqueued=0, emitted=0, sampled=0, overflow=0, sink_errors=0,
                            after_shutdown=0)
        self._thread = threading.Thread(target=self._listen, name='diagnostic-logging', daemon=True)
        self._thread.start()

    def submit(self, record, handlers):
        with self._lock:
            if self._stop.is_set():
                self._counts['after_shutdown'] += 1
                return
            if record.levelno <= logging.INFO:
                # Bound repeated messages at each call site, including f-strings.
                key = (record.name, record.pathname, record.lineno, record.levelno)
                now = time.monotonic()
                start, count = self._sites.pop(key, (now, 0))
                if now - start >= self.sample_window:
                    start, count = now, 0
                self._sites[key] = (start, count + 1)
                if len(self._sites) > 2048:
                    self._sites.popitem(last=False)
                if count >= self.sample_burst:
                    self._counts['sampled'] += 1
                    return
            try:
                self.queue.put_nowait((record, handlers))
                self._counts['enqueued'] += 1
            except queue.Full:
                self._counts['overflow'] += 1

    def sink_error(self, record=None):
        with self._lock:
            self._counts['sink_errors'] += 1

    def _listen(self):
        while not self._stop.is_set() or not self.queue.empty():
            try:
                record, handlers = self.queue.get(timeout=.05)
            except queue.Empty:
                continue
            try:
                for handler in handlers:
                    try:
                        if record.levelno >= handler.level:
                            handler.handle(record)
                    except Exception:
                        self.sink_error()
                with self._lock:
                    self._counts['emitted'] += 1
            finally:
                self.queue.task_done()

    def stats(self):
        with self._lock:
            return {**self._counts, 'queued': self.queue.qsize(),
                    'capacity': self.queue.maxsize, 'listener_alive': self._thread.is_alive()}

    def drain(self, timeout=2.0):
        """Wait until every queued record has been written; False on timeout."""
        deadline = time.monotonic() + timeout
        with self.queue.all_tasks_done:
            while self.queue.unfinished_tasks:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self.queue.all_tasks_done.wait(remaining)
        return True

    def close(self, timeout=2.0):
        with self._lock:
            self._stop.set()
        self._thread.join(timeout)
        return not self._thread.is_alive()


class _DiagnosticQueueHandler(logging.Handler):
    def __init__(self, dispatcher, handlers):
        super().__init__()
        self.dispatcher, self.sinks = dispatcher, tuple(handlers)

    def emit(self, record):
        # Formatting, redaction, traceback rendering and I/O happen on the listener.
        snapshot = copy.copy(record)
        snapshot._correlation_context = dict(_log_context.get())
        if isinstance(record.args, dict):
            snapshot.args = dict(record.args)
        self.dispatcher.submit(snapshot, self.sinks)


_dispatcher = None
_dispatcher_lock = threading.Lock()
# Log files already attached to the project package logger ("src").
_package_log_files: set[str] = set()
PACKAGE_LOGGER = "src"


def _get_dispatcher():
    global _dispatcher
    with _dispatcher_lock:
        if _dispatcher is None:
            _dispatcher = DiagnosticDispatcher(
                capacity=int(os.getenv('LOG_QUEUE_CAPACITY', '4096')),
                sample_burst=int(os.getenv('LOG_SAMPLE_BURST', '10')),
                sample_window=float(os.getenv('LOG_SAMPLE_WINDOW_SECONDS', '1')),
            )
        return _dispatcher


def logging_stats():
    return _dispatcher.stats() if _dispatcher is not None else {}


def drain_logging(timeout=2.0):
    """Bounded wait for queued diagnostics to be written; True when none remain."""
    return _dispatcher.drain(timeout) if _dispatcher is not None else True


def shutdown_logging(timeout=2.0):
    """Bounded drain; call outside the event loop or through asyncio.to_thread."""
    return _dispatcher.close(timeout) if _dispatcher is not None else True


atexit.register(shutdown_logging)


def get_logger(name: str, log_file: Optional[str] = None, level: str = "INFO") -> logging.Logger:
    """
    Get configured logger.
    
    Args:
        name: Logger name
        log_file: Optional log file path
        level: Log level
        
    Returns:
        Configured logger
    """
    logger = logging.getLogger(name)
    
    # Only configure if not already configured
    if not logger.handlers:
        logger.setLevel(getattr(logging, level.upper()))
        
        # Console handler with color
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.DEBUG)
        
        # Format with colors
        console_format = _ConsoleSafeFormatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(console_format)
        sinks = [console_handler]
        
        # File handler if specified
        if log_file:
            log_path = Path(log_file)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            
            file_handler = logging.FileHandler(log_file, encoding="utf-8", delay=True)
            file_handler.setLevel(logging.DEBUG)
            file_format = _CorrelationFormatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            file_handler.setFormatter(file_format)
            sinks.append(file_handler)
        dispatcher = _get_dispatcher()
        for sink in sinks:
            sink.handleError = dispatcher.sink_error
        logger.addHandler(_DiagnosticQueueHandler(dispatcher, sinks))
        if log_file:
            _attach_package_log_file(log_file, dispatcher)
    
    return logger


def _attach_package_log_file(log_file: str, dispatcher: "DiagnosticDispatcher") -> None:
    """Send every ``src.*`` module's records to ``log_file`` as well.

    Module loggers (``get_logger(__name__)``) only write to stdout, and the
    supervised engine runs with stdout discarded, so without this the Kalshi
    client, feeds, matcher and storage never reached the log file. Their
    records propagate to the package logger, which writes them once here.
    """
    key = str(Path(log_file).resolve())
    with _dispatcher_lock:
        if key in _package_log_files:
            return
        _package_log_files.add(key)
    file_handler = logging.FileHandler(log_file, encoding="utf-8", delay=True)
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(_CorrelationFormatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    file_handler.handleError = dispatcher.sink_error
    logging.getLogger(PACKAGE_LOGGER).addHandler(_DiagnosticQueueHandler(dispatcher, [file_handler]))
