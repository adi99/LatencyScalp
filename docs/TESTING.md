# Testing

## Running tests

```bash
python -m pytest
```

Coverage as CI measures it:

```bash
python -m pytest --cov=. --cov-config=.coveragerc --cov-report=xml:coverage.xml
python scripts/coverage_quality.py coverage.xml --config-min 80 --main-min 80 --verify-badge coverage.svg --badge-tolerance 0.3
```

A local `.env` or saved dashboard settings can raise local coverage above CI's; confirm in a clean checkout before pushing.

## CI

Every push and pull request to `main` runs the suite on Python 3.13 without credentials or orders. It requires 80% coverage of `config.py` and `main.py`, 66% overall and 70% for new changes. The coverage badge is a checked-in file; regenerate it with `python scripts/coverage_quality.py coverage.xml --badge coverage.svg`.

## Layout

Tests mirror the source tree: `tests/<package>/test_<module>.py` tests `src/<package>/<module>.py`, with one class per behaviour (run one with `pytest tests/storage/test_ledger.py::TestUnsentOrderCleanup`). Shared builders live in `<module>_helpers.py`.

## Checks against real services

```bash
python scripts/check_connection.py
python scripts/check_kalshi_websocket.py
python scripts/check_sportsmeld.py
python scripts/verify_implementation.py
```

The first three need credentials and connect to the providers; review them before running against a production account. `verify_implementation.py` checks imports, configuration, documentation and an in-memory ledger.
