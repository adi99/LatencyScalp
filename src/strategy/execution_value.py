"""Conservative taker scalp estimates, not a calibrated profitability forecast."""
import math


def verification_cohort(context):
    context = context or {}
    if context.get('verification_cohort') in ('price', 'incident', 'mixed', 'unverified_or_unavailable'):
        return context['verification_cohort']
    verification = context.get('betfair_odds_verification') or {}
    kind = verification.get('verification_kind')
    return kind if verification.get('verified') and kind in ('price', 'incident') else 'unverified_or_unavailable'


def estimate(*, ask, bid, fair, size, horizon, fill_probability,
             convergence_probability, decay_per_second, buffer_cents, fee_calculator, ticker):
    values = (ask, bid, fair, size, horizon, fill_probability,
              convergence_probability, decay_per_second, buffer_cents)
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) for v in values):
        return None
    if not (0 < bid < ask < 100 and 0 < fair < 1 and size > 0 and horizon >= 0
            and 0 < fill_probability <= 1 and 0 <= convergence_probability <= 1
            and decay_per_second >= 0 and buffer_cents >= 0):
        return None
    survival = convergence_probability * math.exp(-decay_per_second * horizon)
    # Model the future executable bid conditional on our entry filling.
    # Its starting point is today's bid, so spread is already paid once.
    exit_price = min(99.99, max(.01, bid + max(0, fair * 100 - ask) * survival))
    gross = (exit_price - ask) / 100
    after_fees = fee_calculator.calculate_profit_after_fees(
        edge=gross, price=ask, size=size, side="yes", exit_price=exit_price, ticker=ticker)
    net = after_fees - size * buffer_cents / 100
    if not math.isfinite(net):
        return None
    return dict(model="conditional_bid_v1", calibration="configured_assumptions",
                size=size, horizon_seconds=horizon, fill_probability=fill_probability,
                convergence_probability=survival, expected_exit_bid_cents=exit_price,
                round_trip_fees_dollars=gross * size - after_fees,
                risk_buffer_dollars=size * buffer_cents / 100,
                conditional_net_dollars=net, net_per_share=net / size,
                expected_net_dollars=fill_probability * net)
