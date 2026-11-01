"""Local measured baseline for supervised live starts and resumes."""
import hashlib
import json
import time
from .process import write_state
from src.deployment.latency_gates import LatencyBudgets, number
from src.deployment.rollout import LatencyValidationPolicy, DeploymentStage

BASELINE_TTL_SECONDS = 86400
# The live engine's evidence windows: its tracker keeps 512 signals and its
# execution-quality engine EXECUTION_QUALITY_WINDOW_SIZE samples of each kind.
RECORDED_SIGNAL_LIMIT = 512
MARKOUT_HORIZONS_MS = (100, 1000, 5000, 30000)


def recorded_snapshot(reader, *, window_size=500):
    """Rebuild the gate's engine evidence from the newest live run in the ledger.

    Uses the same windows as a running engine, so the result is what that run's
    /status reported when its last sample was taken. Read-only.
    """
    from contextlib import closing
    from src.strategy.execution_quality import _distribution
    from src.strategy.execution_samples import GAP_KIND
    from src.strategy.latency_report import build_latency_report
    from .queries import obj
    with closing(reader.connect()) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'execution_samples', 'latency_signals', 'latency_observations'} <= tables:
            raise ValueError('No recorded run evidence: run live with this engine version first')
        latest = db.execute('SELECT run_id FROM execution_samples ORDER BY sequence DESC LIMIT 1').fetchone()
        if latest is None:
            raise ValueError('No recorded run evidence: run live with this engine version first')
        run_id = latest[0]
        samples = [(row['kind'], obj(row['details'])) for row in db.execute(
            'SELECT kind, details FROM execution_samples WHERE run_id=? ORDER BY sequence', (run_id,))]
        open_positions = db.execute('SELECT COUNT(*) FROM position_cost_lots').fetchone()[0]
        pending_orders = db.execute('SELECT COUNT(*) FROM capital_reservations').fetchone()[0]
        signals = [{'signal_id': row['signal_id'], 'context': obj(row['context'])} for row in db.execute(
            'SELECT signal_id, context FROM latency_signals WHERE run_id=? ORDER BY created_at DESC LIMIT ?',
            (run_id, RECORDED_SIGNAL_LIMIT))]
        ids = [row['signal_id'] for row in signals]
        events = [obj(row[0]) for row in db.execute(
            f"SELECT details FROM latency_observations WHERE signal_id IN ({','.join('?' for _ in ids)}) ORDER BY sequence",
            ids)] if ids else []
    if any(kind == GAP_KIND for kind, _ in samples):
        raise ValueError(f'Recorded run {run_id} lost execution samples; it cannot qualify a baseline')
    runs = {(d.get('mode'), d.get('dashboard_revision'), d.get('trading_venues')) for _, d in samples}
    if len(runs) != 1:
        raise ValueError(f'Recorded run {run_id} has inconsistent mode, settings or venues')
    (mode, revision, _), = runs
    report = build_latency_report(signals, events)
    report.update(run_id=run_id, run_ids=[run_id], mode=mode,
                  modes=sorted({row['context'].get('mode') or 'unknown' for row in signals}),
                  # Each persisted observation carries the tracker's incompleteness flag.
                  evidence_incomplete=any(e.get('telemetry_incomplete') for e in events),
                  dropped_events=0, persistence_failures=0)
    def values(kind, field):
        return [d[field] for k, d in samples if k == kind][-window_size:]
    markouts = {}
    for horizon in MARKOUT_HORIZONS_MS:
        rows = [d for k, d in samples if k == 'markout' and d.get('horizon_ms') == horizon][-window_size:]
        markouts[str(horizon)] = {**_distribution(d['markout_cents'] for d in rows),
                                  'adverse_selection_rate': sum(bool(d.get('adverse')) for d in rows) / len(rows) if rows else 0.0}
    quality = {'ack_latency_ms': _distribution(values('ack', 'latency_ms')),
               'net_execution_open_positions': open_positions,
               'net_execution_pending_orders': pending_orders,
               'cancellation_latency_ms': _distribution(values('cancel', 'latency_ms')),
               'markouts_cents': markouts}
    from src.strategy.net_execution import summarize_exits
    quality['net_execution_by_venue'] = summarize_exits(
        [d for k, d in samples if k == 'realized_exit'][-window_size:])
    observed = [d.get('observed_at') for _, d in samples if number(d.get('observed_at'))]
    return {'latency_timing': report, 'execution_quality': quality, 'dashboard_revision': revision,
            'trading_venues': next(iter(runs))[2],
            'evidence_at': max(observed) if observed else None, 'recorded_run_id': run_id}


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
        if mode != 'live':
            raise ValueError('A live run with real fills is required; paper trading cannot prove execution latency')
        if not LatencyValidationPolicy(min_signals=20, min_fill_samples=20).accepts(report, DeploymentStage.PRODUCTION):
            raise ValueError('Baseline needs at least 20 signals/fills with complete, reconciled execution evidence')
        venues = self.preferences.public()['values']['TRADING_VENUES']
        if snapshot.get('trading_venues') != venues:
            raise ValueError('Baseline trading venues do not match saved trading venues')
        expected = {'kalshi', 'polymarket'} if venues == 'both' else {venues}
        if set(report.get('venues') or {}) != expected:
            raise ValueError('Baseline venue coverage does not match saved trading venues')

    def capture(self, snapshot, revision):
        if revision != self.preferences.revision() or snapshot.get('dashboard_revision') != revision:
            raise ValueError('Save and load the current settings before capturing a baseline')
        # A running engine's evidence is current; a recorded run's dates from its last sample.
        evidence_at = snapshot.get('evidence_at', self.clock())
        if not number(evidence_at) or not 0 <= self.clock() - evidence_at < BASELINE_TTL_SECONDS:
            raise ValueError('Recorded run evidence is older than 24 hours; run live again')
        identity = self.identity()
        self.validate_sample(snapshot)
        # Retain only timing/quality evidence, never positions, orders or credentials.
        sample = {key: snapshot.get(key) for key in ('latency_timing', 'execution_quality', 'trading_venues')}
        sample['clock_sync'] = self.read_clock()
        budgets = LatencyBudgets.calibrate(sample, now=self.clock())
        if identity != self.identity():
            raise ValueError('Settings changed during baseline capture; retry')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        write_state(self.path, {'captured_at': self.clock(), 'evidence_at': evidence_at, 'identity': identity,
                               'budgets': budgets.to_dict(), 'sample': sample})
        return self.status()

    def status(self):
        try:
            saved = json.loads(self.path.read_text())
            captured = saved['captured_at']
            # Expiry counts from the evidence, which a recorded capture dates earlier.
            evidence_at = saved.get('evidence_at', captured)
            if not number(evidence_at) or not 0 <= self.clock() - evidence_at < BASELINE_TTL_SECONDS:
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
            reason = 'No measured baseline saved. Start live at the tiny stage to collect one, then capture it below.'
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            reason = str(exc) if isinstance(exc, ValueError) else 'Baseline evidence is unreadable or invalid; recapture it'
        return {'ready': False, 'reasons': [reason]}

    def require(self):
        result = self.status()
        if not result['ready']:
            raise RuntimeError('Live latency gate: ' + '; '.join(result['reasons']))
