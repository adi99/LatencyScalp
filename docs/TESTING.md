# Testing and coverage

How the project is verified in CI and how to reproduce the checks locally.

## Verifiability

Every push and pull request to `main` runs the complete test suite on Python 3.13 with line coverage. CI enforces at least 80% coverage for `config.py` and `main.py` and a 66% repository floor. It publishes the exact pass rate and coverage in the GitHub Actions run summary, and retains JUnit XML, Cobertura XML, and browsable HTML coverage reports for 30 days. Codecov reports project and changed-line coverage on GitHub; the repository-native badge in the README shows the verified `main` result even though this repository is private.

The verification workflow requires no trading credentials and makes no exchange submissions.

## Test layout

Tests mirror the source tree: `tests/<package>/test_<module>.py` holds the tests for `src/<package>/<module>.py`. Each class in a module covers one behaviour (for example `TestTransactionalLedger` or `TestUnsentOrderCleanup` in `tests/storage/test_ledger.py`), so run one with `pytest tests/storage/test_ledger.py::TestUnsentOrderCleanup`. Large modules get a folder with one file per concern: `tests/main/`, `tests/strategy/executor/` and `tests/strategy/exit_monitor/`. Builders that other test modules also use live in a `<module>_helpers.py` file next to the tests, never in a test module, so test modules do not import each other. A single-file module whose tests fit in one file stays at the top of `tests/`.

Add a new test to the class for the behaviour it checks. A new behaviour gets a new class in its module's file, not a new file.

## Test Coverage

Current coverage is automatically measured and reported by [Codecov](https://app.codecov.io/gh/adi99/LatencyScalp) on every commit. CI verifies that the badge checked into the repository is within 0.3 percentage points of the measured total, avoiding the unauthenticated `unknown` response returned by Codecov's badge endpoint for a private repository. Measured coverage varies by about 0.1 points between Linux and Windows and between runs, so an exact match is not required. Regenerate the badge with `python scripts/coverage_quality.py coverage.xml --badge coverage.svg`.

**Coverage Details:**
- **Repository threshold**: 66% enforced by CI
- **Enforced component thresholds**: `config.py` 80%, `main.py` 80%
- **Next component target**: raise `src/` from 86% to above 90%
- **Patch coverage target**: 70% for new changes
- **Excluded from metrics**: `tests/` and `scripts/` directories

**View detailed coverage:**
- [Codecov Dashboard](https://codecov.io/gh/adi99/LatencyScalp) - Interactive coverage visualization
- [CI Artifacts](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml) - Download HTML coverage reports from recent runs (30-day retention)

To generate coverage locally:

```bash
python -m pytest --cov=. --cov-report=html
# Open htmlcov/index.html in your browser
```

To run CI's component gate locally:

```bash
python -m pytest --cov=. --cov-config=.coveragerc --cov-report=xml:coverage.xml
python scripts/coverage_quality.py coverage.xml --config-min 80 --main-min 80 --verify-badge coverage.svg --badge-tolerance 0.3
```

A saved dashboard configuration or `.env` on a developer machine exercises code paths that CI never sees, so local coverage can read higher than CI measures and pass locally while CI fails. Cover such paths with explicit tests, and confirm in a clean checkout (for example a `git worktree` with no `data/` or `.env`) before pushing.

Run the automated test suite:

```bash
python -m pytest
```

Useful focused checks include:

```bash
python scripts/check_connection.py
python scripts/check_kalshi_websocket.py
python scripts/check_sportsmeld.py
python scripts/verify_implementation.py
```

Some scripts require valid credentials and make external API connections. Review a script before running it against a production account.

`verify_implementation.py` checks local imports, configuration, current documentation,
and an isolated in-memory ledger. It does not measure live feed latency or exchange fills.
For offline feed and venue regressions, run:

```bash
python -m pytest -q tests/test_pinnacle_sse_validation.py tests/matching/test_normalizer.py::TestPinnacleOddsParsing tests/test_kalshi_orderbook_sequence.py tests/polymarket_venue/test_observer.py::TestPolymarketObserver
```
