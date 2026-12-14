"""Conservative taker scalp estimates, not a calibrated profitability forecast."""
import math


def verification_cohort(context):
    context = context or {}
    if context.get('verification_cohort') in ('price', 'incident', 'mixed', 'unverified_or_unavailable'):
        return context['verification_cohort']
    evidence = context.get('price_evidence') or {}
    if evidence.get('verified') is True and evidence.get('source') in ('pinnodds_rest', 'pinnodds_sse'):
        return 'price'
    verification = context.get('betfair_odds_verification') or {}
    kind = verification.get('verification_kind')
    return kind if verification.get('verified') and kind in ('price', 'incident') else 'unverified_or_unavailable'


def estimate(*, ask, bid, fair, size, horizon, fill_probability,
             convergence_probability, decay_per_second, buffer_cents, fee_calculator, ticker,
             reversal_probability=.25, reversal_loss_cents=5.0, failed_exit_probability=.02,
             observed_net_per_share=None):
    values = (ask, bid, fair, size, horizon, fill_probability,
              convergence_probability, decay_per_second, buffer_cents,
              reversal_probability, reversal_loss_cents, failed_exit_probability)
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) for v in values):
        return None
    if not (0 < bid < ask < 100 and 0 < fair < 1 and size > 0 and horizon >= 0
            and 0 < fill_probability <= 1 and 0 <= convergence_probability <= 1
            and decay_per_second >= 0 and buffer_cents >= 0
            and 0 <= reversal_probability <= 1 and reversal_loss_cents >= 0
            and 0 <= failed_exit_probability <= 1
            and reversal_probability + failed_exit_probability <= 1):
        return None
    if observed_net_per_share is not None and (
            isinstance(observed_net_per_share, bool) or not isinstance(observed_net_per_share, (int, float))
            or not math.isfinite(observed_net_per_share)):
        return None
    survival = convergence_probability * math.exp(-decay_per_second * horizon)
    # All branches are CONDITIONAL ON FILLING, rather than on seeing an alert.
    # Failure assumes no liquidation proceeds (the whole premium is at risk).
    # Charge rounded fees in each branch, not a fee at the mean exit price.
    ordinary = 1 - reversal_probability - failed_exit_probability
    branches = (
        ('convergence', ordinary * survival, min(99.99, bid + max(0, fair * 100 - ask))),
        ('unchanged', ordinary * (1 - survival), bid),
        ('reversal', reversal_probability, max(.01, bid - reversal_loss_cents)),
        ('failed_exit', failed_exit_probability, 0.0),
    )
    scenarios, net, fees, exit_price = [], 0.0, 0.0, 0.0
    for name, probability, price in branches:
        gross = (price - ask) / 100 * size
        # Failed liquidation pays the entry fee only, even with a fee floor.
        after_fees = fee_calculator.calculate_profit_after_fees(
            edge=(price - ask) / 100, price=ask, size=size, side='yes', exit_price=price,
            ticker=ticker, exit_order=name != 'failed_exit')
        scenarios.append(dict(outcome=name, probability_given_fill=probability,
                              exit_bid_cents=price, net_dollars=after_fees))
        net += probability * after_fees
        fees += probability * (gross - after_fees)
        exit_price += probability * price
    net -= size * buffer_cents / 100
    # Observed, fully closed fills can tighten a prior, never make it more
    # optimistic. Callers supply a conservative bound after both actual fees.
    if observed_net_per_share is not None:
        net = min(net, size * observed_net_per_share)
    if not math.isfinite(net):
        return None
    # Match the fee-adjusted edge precision at the admission boundary.
    net_per_share = round(net / size, 12)
    return dict(model="conditional_scenarios_v2", calibration="observed_cap" if observed_net_per_share is not None else "configured_assumptions",
                size=size, horizon_seconds=horizon, fill_probability=fill_probability,
                convergence_probability=survival, expected_exit_bid_cents=exit_price,
                scenarios=scenarios, observed_net_per_share=observed_net_per_share,
                round_trip_fees_dollars=fees,
                risk_buffer_dollars=size * buffer_cents / 100,
                conditional_net_dollars=net, net_per_share=net_per_share,
                expected_net_dollars=fill_probability * net)
