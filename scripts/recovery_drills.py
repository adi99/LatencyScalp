"""Offline release acceptance drills. No credentials, exchange calls or real account data."""
import argparse
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
DRILLS = [
    'tests/test_polymarket_uncertain_and_risk_key.py',
    'tests/test_transactional_ledger.py',
    'tests/test_post_commit_fill_recovery.py',
    'tests/test_terminal_order_reconciliation.py',
    'tests/test_polymarket_trading_recovery.py',
    'tests/test_polymarket_restart_recovery.py',
    'tests/test_continuous_reconciliation.py',
    'tests/test_unsent_order_cleanup.py',
    'tests/test_account_bankroll.py',
    'tests/test_pinnodds_health.py',
    'tests/test_recovery_drills.py',
    'tests/test_kill_switch.py',
    'tests/test_exit_isolation.py',
    'tests/test_dashboard_shutdown_diagnostics.py',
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
