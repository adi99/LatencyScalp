"""Removing command and audit history from Operations."""
import uuid

import pytest
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard.operations import MAX_REMOVE_IDS, Journal
from src.dashboard.server import create_app
from tests.dashboard_session import admin_store, confirm, login
from tests.test_dashboard import reader  # noqa: F401  (fixture)

PASSWORD = 'correct horse battery'


def _command(journal, action='pause', state=None):
    command_id = str(uuid.uuid4())
    journal.submit({'id': command_id, 'action': action, 'mode': 'shadow', 'revision': ''}, 'session:test')
    if state:
        journal.update(command_id, state, 'done')
    return command_id


# --- Journal -----------------------------------------------------------------

def test_finished_commands_are_removed_and_active_ones_kept(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    done = _command(journal, 'start', 'completed')
    failed = _command(journal, 'start', 'failed')
    queued = _command(journal)
    assert journal.remove_commands([done, queued]) == (1, 1)
    assert {c['id'] for c in journal.commands()} == {failed, queued}
    assert journal.remove_commands() == (1, 1)
    assert [c['id'] for c in journal.commands()] == [queued]


def test_a_removed_command_id_cannot_run_again(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    done = _command(journal, 'start', 'completed')
    journal.remove_commands([done])
    with pytest.raises(ValueError, match='removed command'):
        journal.submit({'id': done, 'action': 'start', 'mode': 'shadow', 'revision': ''}, 'session:test')
    # Still refused after a restart: the tombstone is durable.
    with pytest.raises(ValueError, match='removed command'):
        Journal(tmp_path / 'ops.db').submit({'id': done, 'action': 'start', 'mode': 'shadow', 'revision': ''}, 'x')


def test_audit_rows_are_removed_by_id_or_all(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    for i in range(5):
        journal.audit('session:test', f'event-{i}', 'accepted')
    ids = [row['id'] for row in journal.activity()['items']]
    assert journal.remove_audit(ids[:2]) == 2
    assert journal.activity()['total'] == 3
    assert journal.remove_audit([999999]) == 0
    assert journal.remove_audit() == 3
    assert journal.activity()['total'] == 0


@pytest.mark.parametrize('ids', [[], ['x'] * (MAX_REMOVE_IDS + 1), [1], ['a' * 65], 'abc'])
def test_command_selection_is_validated(tmp_path, ids):
    with pytest.raises(ValueError):
        Journal(tmp_path / 'ops.db').remove_commands(ids)


@pytest.mark.parametrize('ids', [[], ['1'], [True], [1.0]])
def test_audit_selection_is_validated(tmp_path, ids):
    with pytest.raises(ValueError):
        Journal(tmp_path / 'ops.db').remove_audit(ids)


# --- API ---------------------------------------------------------------------

@pytest.fixture
def journal(tmp_path):
    return Journal(tmp_path / 'ops.db')


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)


def _app(reader, journal):
    return create_app(reader, admin_store(PASSWORD), journal=journal, control_url='http://127.0.0.1:1', interval=60)


@pytest.mark.asyncio
async def test_removing_history_needs_a_session_and_the_password_again(reader, journal):
    done = _command(journal, 'start', 'completed')
    async with TestClient(TestServer(_app(reader, journal))) as client:
        assert (await client.post('/api/history/commands/remove', json={'all': True})).status == 401
        await login(client, PASSWORD)
        assert (await client.post('/api/history/commands/remove', json={'all': True})).status == 428
        assert [c['id'] for c in journal.commands()] == [done]
        await confirm(client, PASSWORD)
        response = await client.post('/api/history/commands/remove', json={'ids': [done]})
        assert response.status == 200 and await response.json() == {'removed': 1, 'kept': 0}
        assert journal.commands() == []


@pytest.mark.asyncio
async def test_remove_all_audit_leaves_a_record_of_the_removal(reader, journal):
    for i in range(3):
        journal.audit('session:test', f'event-{i}', 'accepted')
    async with TestClient(TestServer(_app(reader, journal))) as client:
        await login(client, PASSWORD)
        await confirm(client, PASSWORD)
        response = await client.post('/api/history/audit/remove', json={'all': True})
        assert response.status == 200 and (await response.json())['removed'] >= 3
    rows = [(row['action'], row['outcome']) for row in journal.activity()['items']]
    assert rows == [('history.audit.remove', 'accepted')]


@pytest.mark.asyncio
async def test_queued_commands_survive_remove_all(reader, journal):
    queued = _command(journal)
    async with TestClient(TestServer(_app(reader, journal))) as client:
        await login(client, PASSWORD)
        await confirm(client, PASSWORD)
        response = await client.post('/api/history/commands/remove', json={'all': True})
        assert await response.json() == {'removed': 0, 'kept': 1}
    assert [c['id'] for c in journal.commands()] == [queued]


@pytest.mark.asyncio
@pytest.mark.parametrize('body', [{}, {'all': False}, {'ids': [1], 'all': True}, {'ids': 'all'}, ['all']])
async def test_malformed_removal_requests_change_nothing(reader, journal, body):
    done = _command(journal, 'start', 'completed')
    async with TestClient(TestServer(_app(reader, journal))) as client:
        await login(client, PASSWORD)
        await confirm(client, PASSWORD)
        assert (await client.post('/api/history/commands/remove', json=body)).status == 400
    assert [c['id'] for c in journal.commands()] == [done]


# --- Incidents -----------------------------------------------------------------

def _observe(journal, *rows):
    journal.observe_incidents([{'venue': venue, 'code': code, 'state': state, 'effect': 'Entries blocked'}
                               for venue, code, state in rows])


def _age(journal, venue, code, seconds):
    """Make an effect look last observed ``seconds`` ago."""
    from contextlib import closing
    from datetime import datetime, timedelta, timezone
    stamp = (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
    with closing(journal.connect()) as db:
        db.execute('UPDATE incident_state SET observed_at=? WHERE venue=? AND code=?', (stamp, venue, code))
        db.commit()


def test_only_stale_current_effects_are_removed(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    _observe(journal, ('kalshi', 'feed_stale', 'blocked'), ('polymarket', 'book_stale', 'blocked'),
             ('engine', 'connection', 'blocked'))
    _age(journal, 'kalshi', 'feed_stale', 60)
    _age(journal, 'polymarket', 'book_stale', 60)
    # Selected: the stale one goes, the ongoing one (observed just now) stays.
    assert journal.remove_incident_state([['kalshi', 'feed_stale'], ['kalshi', 'feed_stale'],
                                          ['engine', 'connection']]) == (1, 1)
    # Remove all: every stale effect goes, ongoing ones stay.
    assert journal.remove_incident_state() == (1, 1)
    assert [r['code'] for r in journal.incidents()['current']] == ['connection']


def test_an_effect_becomes_removable_once_it_stops_being_observed(tmp_path):
    from datetime import datetime, timedelta, timezone
    journal = Journal(tmp_path / 'ops.db')
    _observe(journal, ('engine', 'connection', 'blocked'))
    assert journal.remove_incident_state() == (0, 1)
    later = lambda: datetime.now(timezone.utc) + timedelta(seconds=16)  # noqa: E731
    assert journal.remove_incident_state(clock=later) == (1, 0)
    assert journal.incidents()['current'] == []


def test_recorded_transitions_are_removed_by_id_or_all(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    _observe(journal, ('kalshi', 'feed_stale', 'blocked'))
    _observe(journal, ('kalshi', 'feed_stale', 'healthy'))
    _observe(journal, ('kalshi', 'feed_stale', 'blocked'))
    ids = [row['id'] for row in journal.incidents()['events']]
    assert journal.remove_incident_events(ids[:1]) == 1
    assert journal.incidents()['retained_events'] == 2
    assert journal.remove_incident_events() == 2
    assert journal.incidents()['events'] == []
    assert len(journal.incidents()['current']) == 1  # Current effects are separate


@pytest.mark.parametrize('keys', [[], [['kalshi']], [['kalshi', 1]], ['kalshi:feed'], [['', 'code']]])
def test_effect_selection_is_validated(tmp_path, keys):
    with pytest.raises(ValueError):
        Journal(tmp_path / 'ops.db').remove_incident_state(keys)


@pytest.mark.asyncio
async def test_incident_removal_needs_the_password_and_is_audited(reader, journal):
    _observe(journal, ('kalshi', 'feed_stale', 'blocked'), ('polymarket', 'book_stale', 'blocked'))
    _age(journal, 'kalshi', 'feed_stale', 60)
    async with TestClient(TestServer(_app(reader, journal))) as client:
        await login(client, PASSWORD)
        assert (await client.post('/api/history/incident-effects/remove', json={'all': True})).status == 428
        assert {r['code'] for r in journal.incidents()['current']} >= {'feed_stale', 'book_stale'}
        await confirm(client, PASSWORD)
        response = await client.post('/api/history/incident-effects/remove',
                                     json={'ids': [['kalshi', 'feed_stale'], ['polymarket', 'book_stale']]})
        assert await response.json() == {'removed': 1, 'kept': 1}  # book_stale is still ongoing
        assert any(r['code'] == 'book_stale' for r in journal.incidents()['current'])
        assert not any(r['code'] == 'feed_stale' for r in journal.incidents()['current'])
        await confirm(client, PASSWORD)
        response = await client.post('/api/history/incidents/remove', json={'all': True})
        # The live monitor also records engine observations, so count at least ours.
        assert (await response.json())['removed'] >= 1
    assert not any(r['code'] == 'feed_stale' for r in journal.incidents()['events'])
    actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
    assert ('history.incident-effects.remove', 'accepted') in actions
    assert ('history.incidents.remove', 'accepted') in actions
