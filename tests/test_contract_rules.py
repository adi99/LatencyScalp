import json
from copy import deepcopy

import pytest

from src.matching.contract_rules import ContractRuleBook, DIMENSIONS, digest, source_identity
from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from tests.polymarket_venue.observer_helpers import two_way


def review(event, metadata, ticker='PM-a'):
    profile = dict(period='full_game', overtime='included', draw='not_possible',
                   retirement='not_applicable', postponement='void_after_24_hours', cancellation='void')
    return dict(pinnacle_event_id=str(event['id']), ticker=ticker, reviewed_at=100, expires_at=1000,
                pinnacle_identity_sha256=digest(source_identity(event)),
                venue_rules_sha256=digest(metadata['settlement_rules']),
                pinnacle_reference='https://example.test/pinnacle-rules',
                venue_reference='https://example.test/venue-rules',
                pinnacle_rules=profile, venue_rules=deepcopy(profile))


def fixture(tmp_path):
    event = dict(id='1', sport_id=3, home='A', away='B', starts='2026-10-27T12:00:00Z', period=0, outcome_count=2)
    metadata = dict(settlement_rules=dict(description='Full game winner, overtime included.'))
    row = review(event, metadata)
    path = tmp_path / 'rules.json'
    path.write_text(json.dumps(dict(version=1, reviews=[row])))
    return ContractRuleBook(path, clock=lambda: 200), event, metadata, row, path


def test_compatibility_requires_explicit_review_and_current_documents(tmp_path):
    book, event, metadata, row, path = fixture(tmp_path)
    assert book.check(event, 'PM-a', metadata)['verified']
    assert not book.check(event, 'PM-b', metadata)['verified']
    assert not book.check({**event, 'starts': 'another day'}, 'PM-a', metadata)['verified']
    assert not book.check(event, 'PM-a', {'settlement_rules': {'description': 'Regulation only'}})['verified']
    path.unlink()
    assert not book.check(event, 'PM-a', metadata)['verified']


@pytest.mark.parametrize('dimension', DIMENSIONS)
def test_each_rule_dimension_must_match(tmp_path, dimension):
    book, event, metadata, row, path = fixture(tmp_path)
    row['venue_rules'][dimension] = 'different payout treatment'
    path.write_text(json.dumps(dict(version=1, reviews=[row])))
    assert book.check(event, 'PM-a', metadata)['reason'] == 'contract_rules_mismatch'


@pytest.mark.parametrize('kind', ['expired', 'future', 'unknown', 'missing_dimension', 'duplicate', 'malformed'])
def test_unknown_stale_and_malformed_reviews_never_qualify(tmp_path, kind):
    book, event, metadata, row, path = fixture(tmp_path)
    if kind == 'expired': row['expires_at'] = 150
    if kind == 'future': row['reviewed_at'] = 250
    if kind == 'unknown': row['pinnacle_rules']['overtime'] = 'unknown'
    if kind == 'missing_dimension': row['venue_rules'].pop('retirement')
    path.write_text('bad json' if kind == 'malformed' else json.dumps(
        dict(version=1, reviews=[row, row] if kind == 'duplicate' else [row])))
    assert not book.check(event, 'PM-a', metadata)['verified']


def test_independent_price_source_needs_its_own_rule_compatibility(tmp_path):
    book, event, metadata, row, path = fixture(tmp_path)
    assert not book.check(event, 'PM-a', metadata)['betfair_compatible']
    row.update(betfair_rules=deepcopy(row['pinnacle_rules']), betfair_reference='https://example.test/betfair')
    path.write_text(json.dumps(dict(version=1, reviews=[row])))
    assert book.check(event, 'PM-a', metadata)['betfair_compatible']


def test_catalog_preserves_rules_for_review_and_change_detection():
    game = parse_games([two_way(description='Includes overtime', resolutionSource='official result')])[0]
    index = PolymarketMarketIndex()
    ticker = index.register(game, game.outcomes[0], event_ticker='PMEV-1')
    assert index.get_market_metadata(ticker)['settlement_rules']['description'] == 'Includes overtime'


def test_draft_tool_never_auto_approves_unknown_terms_or_overwrites_a_review(tmp_path):
    from scripts.contract_rules import main
    _, event, metadata, _, _ = fixture(tmp_path)
    event_file, market_file, output = [tmp_path / name for name in ('event.json', 'market.json', 'draft.json')]
    event_file.write_text(json.dumps(event))
    market_file.write_text(json.dumps(metadata))
    args = ['--event', str(event_file), '--market', str(market_file), '--ticker', 'PM-a']
    assert main(['draft', *args, '--output', str(output)]) == 0
    assert main(['check', *args, '--reviews', str(output)]) == 1
    with pytest.raises(FileExistsError):
        main(['draft', *args, '--output', str(output)])
