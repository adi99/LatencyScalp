"""Supervised entry point. Keeps the process lock through full shutdown."""
import os
import json
import runpy
from .operations import ROOT, now
from .process import ProcessLock, write_state
from . import diagnostics
from src.utils.logger import redact_secrets, register_secrets


def main():
    lock = ProcessLock(ROOT / 'data' / 'engine.lock')
    # Retry briefly: a supervisor status probe may hold the lock momentarily.
    if not lock.acquire(timeout=2.0):
        lock.close()
        raise SystemExit(2)
    state = {'instance': os.environ['LATENCYSCALP_PROCESS_INSTANCE'], 'pid': os.getpid(),
             'state': 'running', 'started_at': now(), 'mode': os.environ['OPERATING_MODE']}
    path = ROOT / 'data' / 'engine-process.json'
    code = 1
    diagnostics.reset()
    register_secrets(*(value for key, value in os.environ.items()
                       if any(word in key.upper() for word in ('TOKEN', 'SECRET', 'PASSWORD', 'API_KEY', 'PRIVATE_KEY'))))
    os.environ.pop('LATENCYSCALP_STARTUP_ERRORS', None)
    try:
        write_state(path, state)
        runpy.run_path(str(ROOT / 'main.py'), run_name='__main__')
        code = 0
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)
        if isinstance(exc.code, str):
            diagnostics.record_failure(exc)
    except KeyboardInterrupt:
        code = 130
        diagnostics.record_stop('Engine interrupted from the console.')
    except BaseException as exc:
        diagnostics.record_failure(exc)
    finally:
        try:
            try:
                errors = json.loads(os.environ.pop('LATENCYSCALP_STARTUP_ERRORS', '[]'))
                errors = [redact_secrets(str(item))[:1000] for item in errors[:20]] if isinstance(errors, list) else []
            except ValueError:
                errors = []
            failure = diagnostics.failure
            if failure and code == 0:
                code = 1
            reason = ('Startup configuration: ' + '; '.join(errors)) if errors else (
                failure['reason'] if failure else diagnostics.stop_reason or (
                    'Engine finished normally.' if code == 0 else f'Engine exited with code {code}; no exception details were reported.'))
            write_state(path, {**state, 'state': 'stopped' if code == 0 else 'failed', 'exit_code': code,
                               'startup_errors': errors, 'ended_at': now(), 'shutdown_reason': reason[:2500],
                               'error_details': failure['details'] if failure else None})
        finally:
            lock.close()
    raise SystemExit(code)


if __name__ == '__main__':
    main()
