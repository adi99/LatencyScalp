"""Esports alias editing for the dashboard Match review page."""
import pytest

from src.dashboard import match_review
from src.matching.esports_matcher import TeamAliases


def test_aliases_start_a_group_extend_it_and_never_join_two_teams(tmp_path):
    path = tmp_path / 'aliases.json'
    assert match_review.read_groups(path) == []
    assert match_review.add_alias(path, ['Natus Vincere', 'NAVI']) == [['Natus Vincere', 'NAVI']]
    # A third spelling joins the group it shares a name with; a repeat adds nothing.
    assert match_review.add_alias(path, ['NAVI', 'NAVI.GG']) == [['Natus Vincere', 'NAVI', 'NAVI.GG']]
    assert match_review.add_alias(path, ['NAVI', 'Natus Vincere']) == [['Natus Vincere', 'NAVI', 'NAVI.GG']]
    match_review.add_alias(path, ['Ninjas In Pyjamas', 'NIP'])
    with pytest.raises(ValueError, match='different alias groups'):
        match_review.add_alias(path, ['NAVI', 'NIP'])
    # The engine's own loader accepts what was written.
    aliases = TeamAliases(path)
    assert aliases.canonical('nip') == aliases.canonical('ninjasinpyjamas')


@pytest.mark.parametrize('names,error', [
    (['only one'], '2 to 10'), (['G2 Esports', 'G2'], 'already match'), (['DENDELE CS', 'DENDELE'], 'already match'),
    (['ok', '!!!'], 'letters or digits'), (['a' * 101, 'b'], '2 to 10'), ('NAVI', '2 to 10'),
])
def test_invalid_or_unnecessary_aliases_are_refused(tmp_path, names, error):
    with pytest.raises(ValueError, match=error):
        match_review.add_alias(tmp_path / 'aliases.json', names)


def test_an_invalid_file_is_reported_not_overwritten_and_groups_can_be_removed(tmp_path):
    path = tmp_path / 'aliases.json'
    path.write_text('{"version": 2}')
    with pytest.raises(ValueError, match='invalid'):
        match_review.add_alias(path, ['NAVI', 'Natus Vincere'])
    assert path.read_text() == '{"version": 2}'
    path.unlink()
    match_review.add_alias(path, ['NAVI', 'Natus Vincere'])
    with pytest.raises(ValueError, match='Reload'):
        match_review.remove_alias(path, ['Other', 'Group'])
    assert match_review.remove_alias(path, ['NAVI', 'Natus Vincere']) == []


def test_the_alias_path_follows_the_engine_setting(tmp_path, monkeypatch):
    monkeypatch.delenv('ESPORTS_TEAM_ALIASES_FILE', raising=False)
    assert match_review.alias_path(tmp_path) == tmp_path / 'data' / 'esports-team-aliases.json'
    monkeypatch.setenv('ESPORTS_TEAM_ALIASES_FILE', str(tmp_path / 'elsewhere.json'))
    assert match_review.alias_path('/ignored') == tmp_path / 'elsewhere.json'
