"""Offline release acceptance drills. No credentials, exchange calls or real account data."""
import argparse
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
DRILLS = [
    'tests/polymarket_venue/test_trading.py::TestPolymarketUncertainAndRiskKey',
    'tests/storage/test_ledger.py::TestTransactionalLedger',
    'tests/storage/test_ledger.py::TestPostCommitFillRecovery',
    'tests/strategy/executor/test_reconciliation.py::TestTerminalOrderReconciliation',
    'tests/polymarket_venue/test_trading.py::TestPolymarketTradingRecovery',
    'tests/polymarket_venue/test_trading.py::TestPolymarketRestartRecovery',
    'tests/strategy/executor/test_reconciliation.py::TestContinuousReconciliation',
    'tests/storage/test_ledger.py::TestUnsentOrderCleanup',
    'tests/strategy/executor/test_state_and_shutdown.py::TestAccountBankroll',
    'tests/pinnacle/test_health.py::TestPinnoddsHealth',
    'tests/storage/test_ledger.py::TestRecoveryDrills',
    'tests/test_kill_switch.py',
    'tests/strategy/exit_monitor/test_exit_orders.py::TestExitIsolation',
    'tests/dashboard/test_process.py::TestDashboardShutdownDiagnostics',
]


def run(output):
    output = Path(output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    # Removing an old report prevents an interrupted run from accepting old success.
    output.unlink(missing_ok=True)
    subprocess.run([sys.executable, '-m', 'pytest', '-q', *DRILLS, f'--junitxml={output}'],
                   cwd=ROOT, check=True)
    suites = ET.parse(output).getroot().iter('testsuite')
    tests = 0
    for suite in suites:
        tests += int(suite.get('tests', 0))
        if any(int(suite.get(key, 0)) for key in ('failures', 'errors', 'skipped')):
            raise RuntimeError('Recovery drills must pass without skips')
    if tests == 0:
        raise RuntimeError('No recovery drills ran')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=ROOT / '.pytest-tmp' / 'recovery-drills.xml')
    run(parser.parse_args().output)
