# Testing and coverage

How the project is verified in CI and how to reproduce the checks locally.

## CI

Every push and pull request to `main` runs the full test suite on Python 3.13 with line coverage, without trading credentials or exchange orders. CI requires at least 80% coverage for `config.py` and `main.py` and 66% for the repository (`tests/` and `scripts/` excluded), and 70% for new changes on Codecov. The run summary shows the pass rate and coverage, and JUnit, Cobertura and HTML coverage reports are kept for 30 days ([CI artifacts](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml), [Codecov](https://app.codecov.io/gh/adi99/LatencyScalp)).

The README's coverage badge is a checked-in file, because Codecov's badge endpoint returns `unknown` for a private repository. CI checks that it is within 0.3 points of the measured total. Regenerate it with `python scripts/coverage_quality.py coverage.xml --badge coverage.svg`.

## Test layout

Tests mirror the source tree: `tests/<package>/test_<module>.py` tests `src/<package>/<module>.py`. Each class covers one behaviour, so you can run one, for example `pytest tests/storage/test_ledger.py::TestUnsentOrderCleanup`. Large modules get a folder with one file per concern (`tests/main/`, `tests/strategy/executor/`, `tests/strategy/exit_monitor/`). Builders shared between test modules live in a `<module>_helpers.py` file, so test modules never import each other.

Add a test to the class for the behaviour it checks; a new behaviour gets a new class in its module's file.

## Running tests

```bash
python -m pytest
```

Coverage as CI measures it:

```bash
python -m pytest --cov=. --cov-config=.coveragerc --cov-report=xml:coverage.xml
python scripts/coverage_quality.py coverage.xml --config-min 80 --main-min 80 --verify-badge coverage.svg --badge-tolerance 0.3
```

Add `--cov-report=html` and open `htmlcov/index.html` for a browsable report. A local `.env` or saved dashboard settings exercise paths CI never sees, so local coverage can read higher than CI's; confirm in a clean checkout (for example a `git worktree` without `data/` or `.env`) before pushing.

Focused offline checks:

```bash
python -m pytest -q tests/test_pinnacle_sse_validation.py tests/matching/test_normalizer.py::TestPinnacleOddsParsing tests/test_kalshi_orderbook_sequence.py
python -m pytest -q tests/storage/test_ledger.py::TestTransactionalLedger
```

The second runs the crash-recovery matrix: it kills a child process after every write of a fill transaction, reopens the database, replays the fill and compares the result with an uninterrupted commit.

## Checks against real services

```bash
python scripts/check_connection.py
python scripts/check_kalshi_websocket.py
python scripts/check_sportsmeld.py
python scripts/verify_implementation.py
```

The first three need valid credentials and connect to the providers; review a script before running it against a production account. `verify_implementation.py` checks imports, configuration, documentation and an in-memory ledger; it does not measure feed latency or fills.