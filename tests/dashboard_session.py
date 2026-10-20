"""Sign a test client in the way the dashboard page does: cookie plus session key header."""
from src.dashboard.admin import Account, AdminStore
from src.dashboard.server import SESSION_KEY_HEADER

USERNAME = 'admin'


class MemoryVault:
    def __init__(self):
        self.values = {}

    def get_password(self, service, name):
        return self.values.get((service, name))

    def set_password(self, service, name, value):
        self.values[(service, name)] = value


def admin_store(password, username=USERNAME):
    """An admin account held in memory. Test passwords skip the strength rules."""
    store = AdminStore(MemoryVault())
    store.save(Account.create(username, password))
    return store


async def login(client, password, username=USERNAME, **kwargs):
    response = await client.post('/api/session', json={'username': username, 'password': password}, **kwargs)
    if response.status == 200:
        client.session.headers[SESSION_KEY_HEADER] = (await response.json())['key']
    return response


async def confirm(client, password):
    """Re-enter the password, as the page does before a sensitive action."""
    response = await client.post('/api/session/confirm', json={'password': password})
    assert response.status == 200, response.status
    return response
