"""Measured deployment budgets. Clock evidence comes from an external time monitor."""
from dataclasses import asdict, dataclass
import math
import time


def number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


@dataclass(frozen=True)
class LatencyBudgets:
    signal_age_ms: float
    queue_ms: float
    acknowledgement_ms: float
    cancellation_ms: float
    opportunity_ms: float
    baseline_run_id: str
    minimum_samples: int = 20
    max_clock_offset_ms: float = 50.0
    clock_evidence_ttl_seconds: float = 60.0
    markout_horizon_ms: int = 1000

    def __post_init__(self):
        for name in ('signal_age_ms', 'queue_ms', 'acknowledgement_ms', 'cancellation_ms',
                     'opportunity_ms', 'max_clock_offset_ms', 'clock_evidence_ttl_seconds'):
            if not number(getattr(self, name)) or getattr(self, name) <= 0:
                raise ValueError(f'{name} must be finite and positive')
        if not isinstance(self.minimum_samples, int) or isinstance(self.minimum_samples, bool) or self.minimum_samples < 1:
            raise ValueError('minimum_samples must be a positive integer')
        if (not isinstance(self.baseline_run_id, str) or not self.baseline_run_id.strip() or
                not isinstance(self.markout_horizon_ms, int) or self.markout_horizon_ms <= 0):
            raise ValueError('A baseline run and markout horizon are required')
        if self.signal_age_ms + self.queue_ms + self.acknowledgement_ms > self.opportunity_ms:
            raise ValueError('Entry latency budgets exceed the opportunity budget')
        if self.cancellation_ms > self.opportunity_ms:
            raise ValueError('Cancellation budget exceeds the opportunity budget')

    def failures(self, snapshot, *, now=None, shadow=False):
        now = time.time() if now is None else now
        report = snapshot.get('latency_timing') or {}
        timing = report.get('latency_ms') or {}
        quality = snapshot.get('execution_quality') or {}
        failures = []
        def check(label, distribution, limit, count_key='samples'):
            count, p95 = distribution.get(count_key), distribution.get('p95')
            if not number(count) or count < self.minimum_samples or not number(p95) or p95 < 0:
                failures.append(f'{label}: insufficient valid samples')
            elif p95 > limit:
                failures.append(f'{label}: p95 {p95:g} ms exceeds {limit:g} ms')
        # Millisecond dispatch stamp avoids alerted's whole-second rounding.
        check('signal age', timing.get('dispatch_to_decision') or {}, self.signal_age_ms)
        if not shadow:
            check('queue delay', timing.get('queue_to_http') or {}, self.queue_ms)
            check('acknowledgement', quality.get('ack_latency_ms') or {}, self.acknowledgement_ms, 'count')
            check('cancellation', quality.get('cancellation_latency_ms') or {}, self.cancellation_ms, 'count')
            markout = (quality.get('markouts_cents') or {}).get(str(self.markout_horizon_ms)) or {}
            count, mean = markout.get('count'), markout.get('mean')
            if not number(count) or count < self.minimum_samples or not number(mean) or mean <= 0:
                failures.append('markouts: insufficient samples or nonpositive mean')
            from src.strategy.net_execution import profitability_failures
            failures.extend(profitability_failures(snapshot, self.minimum_samples))
        clock = snapshot.get('clock_sync') or {}
        observed, offset = clock.get('observed_at'), clock.get('offset_ms')
        if (clock.get('synchronized') is not True or not clock.get('source') or
                not number(observed) or not 0 <= now - observed <= self.clock_evidence_ttl_seconds or
                not number(offset) or abs(offset) > self.max_clock_offset_ms):
            failures.append('clock synchronization: missing, stale or outside offset budget')
        if (report.get('clock_skew_samples') or {}).get('dispatch_to_decision', 0):
            failures.append('signal age: cross-clock skew observed')
        return failures

    @classmethod
    def calibrate(cls, snapshot, *, minimum_samples=20, headroom=1.25, now=None):
        """Reserve half the median observed opportunity lifetime; never auto-relax it."""
        if not number(headroom) or not 1 <= headroom <= 2:
            raise ValueError('Headroom must be between one and two')
        report = snapshot.get('latency_timing') or {}
        if (report.get('incomplete_signals') or report.get('evidence_incomplete') or
                report.get('dropped_events') or report.get('persistence_failures')):
            raise ValueError('Baseline evidence is incomplete')
        timing = report.get('latency_ms') or {}
        quality = snapshot.get('execution_quality') or {}
        run_ids = report.get('run_ids') or [report.get('run_id')]
        if len(run_ids) != 1 or not run_ids[0]:
            raise ValueError('Calibration requires one identified baseline run')
        gap = timing.get('alert_to_gap_closed') or {}
        if not number(gap.get('samples')) or gap['samples'] < minimum_samples or not number(gap.get('p50')):
            raise ValueError('Insufficient observed opportunity lifetimes')
        opportunity = gap['p50'] * .5
        def measured(distribution, count_key='samples'):
            if (not number(distribution.get(count_key)) or distribution[count_key] < minimum_samples or
                    not number(distribution.get('p95')) or distribution['p95'] <= 0):
                raise ValueError('Insufficient baseline latency samples')
            return distribution['p95'] * headroom
        result = cls(
            signal_age_ms=measured(timing.get('dispatch_to_decision') or {}),
            queue_ms=measured(timing.get('queue_to_http') or {}),
            acknowledgement_ms=measured(quality.get('ack_latency_ms') or {}, 'count'),
            cancellation_ms=measured(quality.get('cancellation_latency_ms') or {}, 'count'),
            opportunity_ms=opportunity, baseline_run_id=run_ids[0], minimum_samples=minimum_samples,
        )
        failures = result.failures(snapshot, now=now)
        if failures:
            raise ValueError('; '.join(failures))
        return result

    def to_dict(self):
        return asdict(self)
