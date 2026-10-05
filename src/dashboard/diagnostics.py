"""Bounded, redacted diagnostics shared by the engine and supervised runner."""
import traceback

from src.utils.logger import redact_secrets

failure = None
stop_reason = None


def reset():
    global failure, stop_reason
    failure = stop_reason = None


def record_failure(error):
    global failure
    # Keep the original cause when cleanup itself also fails.
    if failure is None:
        failure = {
            'reason': redact_secrets(f'{type(error).__name__}: {error}')[:2500],
            'details': redact_secrets(''.join(traceback.format_exception(type(error), error, error.__traceback__)))[:12000],
        }


def record_stop(reason):
    global stop_reason
    if stop_reason is None:
        stop_reason = redact_secrets(reason)[:2500]
