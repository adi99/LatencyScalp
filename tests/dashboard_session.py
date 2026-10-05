"""Log a test client in the way the dashboard page does: cookie plus session key header."""
from src.dashboard.server import SESSION_KEY_HEADER


async def login(client, token, **kwargs):
    response = await client.post('/api/session', json={'token': token}, **kwargs)
    if response.status == 200:
        client.session.headers[SESSION_KEY_HEADER] = (await response.json())['key']
    return response
