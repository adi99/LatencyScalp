from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer


def test_liquidity_score_uses_live_volume_and_size_fields():
    scorer = OpportunityScorer(min_edge_threshold=0.01, min_total_score=0.0)
    market = {
        "ticker": "TEST-MARKET",
        "volume_24h": 50000,
        "status": "open",
    }
    orderbook = {
        "yes": [
            {"price": 50, "type": "bid", "size": 100},
            {"price": 51, "type": "ask", "size": 100},
            {"price": 49, "type": "bid", "size": 25},
        ],
        "no": [
            {"price": 49, "type": "bid", "size": 100},
            {"price": 50, "type": "ask", "size": 100},
            {"price": 48, "type": "bid", "size": 25},
        ],
    }

    opportunity = scorer.score_opportunity(
        ticker="TEST-MARKET",
        side="yes",
        action="buy",
        price=50,
        size=10,
        edge=0.05,
        market=market,
        orderbook=orderbook,
        expected_value=5.0,
    )

    assert opportunity is not None
    assert opportunity.liquidity_score >= 0.85


def test_pop_best_opportunities_removes_highest_ranked_only():
    scorer = OpportunityScorer(min_edge_threshold=0.01, min_total_score=0.0)
    low = Opportunity(
        ticker="LOW",
        side="yes",
        action="buy",
        price=50,
        size=1,
        edge=0.02,
        edge_score=0.1,
    )
    high = Opportunity(
        ticker="HIGH",
        side="yes",
        action="buy",
        price=50,
        size=1,
        edge=0.08,
        edge_score=0.9,
    )
    scorer.add_opportunity(low)
    scorer.add_opportunity(high)

    popped = scorer.pop_best_opportunities(limit=1)

    assert popped == [high]
    assert scorer.get_best_opportunities(limit=10) == [low]


def test_spread_is_read_from_the_requested_side():
    """The YES spread comes from the YES levels, not the NO ones."""
    scorer = OpportunityScorer(min_edge_threshold=0.02, min_total_score=0.3)
    orderbook = {
        'yes': [
            {'type': 'bid', 'price': 48, 'size': 100},
            {'type': 'ask', 'price': 52, 'size': 100},  # YES spread = 4 cents
        ],
        'no': [
            {'type': 'bid', 'price': 46, 'size': 100},
            {'type': 'ask', 'price': 54, 'size': 100},  # NO spread = 8 cents
        ],
    }
    assert scorer._get_bid_ask_spread(orderbook, 'yes') == 0.04
