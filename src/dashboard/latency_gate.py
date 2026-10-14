"""Local measured baseline for supervised live starts and resumes."""
import hashlib
import json
import time
from .process import write_state
from src.deployment.latency_gates import LatencyBudgets, number
from src.deployment.rollout import LatencyValidationPolicy, DeploymentStage


class DashboardLatencyGate:
    def __init__(self, root, preferences, clock=time.time):
        self.root, self.preferences, self.clock = root, preferences, clock
        self.path = root / 'data' / 'latency-baseline.json'
        self.clock_path = root / 'data' / 'clock-sync.json'

    def identity(self):
        settings = self.preferences.public()
        if settings['invalid_overrides'] or settings['environment_errors']:
            raise ValueError('Resolve invalid settings before capturing a baseline')
        return hashlib.sha256(json.dumps({'revision': settings['revision'], 'values': settings['values']},
                                        sort_keys=True).encode()).hexdigest()

    def read_clock(self):
        try:
            value = json.loads(self.clock_path.read_text())
            if not isinstance(value, dict):
                raise ValueError()
            return value
        except (OSError, ValueError):
            raise ValueError('Fresh clock evidence is required in data/clock-sync.json') from None

    def validate_sample(self, snapshot):
        report = snapshot.get('latency_timing') or {}
        mode = report.get('mode')
        if mode not in ('demo', 'live'):
            raise ValueError('A demo or live run with real fills is required; shadow cannot prove execution latency')
        stage = DeploymentStage.DEMO if mode == 'demo' else DeploymentStage.PRODUCTION
        if not LatencyValidationPolicy(min_signals=20, min_fill_samples=20).accepts(report, stage):
            raise ValueError('Baseline needs at least 20 signals/fills with complete, reconciled execution evidence')
        venues = self.preferences.public()['values']['TRADING_VENUES']
        expected = {'kalshi', 'polymarket'} if venues == 'both' else {venues}
        if set(report.get('venues') or {}) != expected:
            raise ValueError('Baseline venue coverage does not match saved trading venues')
        if mode == 'demo' and expected != {'kalshi'}:
            raise ValueError('Demo evidence cannot qualify Polymarket')

    def capture(self, snapshot, revision):
        if revision != self.preferences.revision() or snapshot.get('dashboard_revision') != revision:
            raise ValueError('Save and load the current settings before capturing a baseline')
        identity = self.identity()
        self.validate_sample(snapshot)
        # Retain only timing/quality evidence, never positions, orders or credentials.
        sample = {key: snapshot.get(key) for key in ('latency_timing', 'execution_quality')}
        sample['clock_sync'] = self.read_clock()
        budgets = LatencyBudgets.calibrate(sample, now=self.clock())
        if identity != self.identity():
            raise ValueError('Settings changed during baseline capture; retry')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        write_state(self.path, {'captured_at': self.clock(), 'identity': identity,
                               'budgets': budgets.to_dict(), 'sample': sample})
        return self.status()

    def status(self):
        try:
            saved = json.loads(self.path.read_text())
            captured = saved['captured_at']
            if not number(captured) or not 0 <= self.clock() - captured < 86400:
                raise ValueError('Baseline expired; capture a new measured baseline (valid for 24 hours)')
            if saved['identity'] != self.identity():
                raise ValueError('Settings changed; capture a baseline for the current configuration')
            sample = saved['sample']
            self.validate_sample(sample)
            budgets = LatencyBudgets(**saved['budgets'])
            if budgets.minimum_samples < 20:
                raise ValueError('At least 20 baseline samples are required')
            sample['clock_sync'] = self.read_clock()
            failures = budgets.failures(sample, now=self.clock())
            if failures:
                raise ValueError('; '.join(failures))
            return {'ready': True, 'reasons': [], 'captured_at': captured,
                    'baseline_run_id': budgets.baseline_run_id}
        except FileNotFoundError:
            reason = 'No measured baseline saved. Capture a qualifying demo or existing live run below.'
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            reason = str(exc) if isinstance(exc, ValueError) else 'Baseline evidence is unreadable or invalid; recapture it'
        return {'ready': False, 'reasons': [reason]}

    def require(self):
        result = self.status()
        if not result['ready']:
            raise RuntimeError('Live latency gate: ' + '; '.join(result['reasons']))
