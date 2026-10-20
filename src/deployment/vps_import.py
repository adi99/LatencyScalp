"""Import explicitly selected connections from stdin; never print secret material."""
import json
import hashlib
import sys
from src.dashboard.preferences import Preferences, CONNECTIONS


def import_connections(payload):
    if set(payload) - {'connections', 'settings'} or not isinstance(payload.get('connections'), dict):
        raise ValueError('Expected connections and optional settings')
    store = Preferences()
    marker = store.path.parent / 'vps-credential-import.json'
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    previous = json.loads(marker.read_text()) if marker.exists() else None
    if previous and previous['digest'] != digest and store.read()['credentials']:
        raise ValueError('Interrupted import has different input; use the original export to resume')
    if store.read()['credentials'] and not previous:
        raise ValueError('Initial credential import requires an empty store; rotate connections in the dashboard')
    store.path.parent.mkdir(parents=True, exist_ok=True)
    if not previous or not store.read()['credentials']:
        from src.dashboard.process import write_state
        write_state(marker, {'digest': digest})
    for name, item in payload['connections'].items():
        if name not in CONNECTIONS or set(item) - {'values', 'private_key_pem'}:
            raise ValueError('Unknown connection or field')
        if name not in store.read()['credentials']:
            store.save_credential(name, item['values'], store.revision(), item.get('private_key_pem'))
    settings = dict(payload.get('settings', {}), SECRET_PROVIDER='file')
    store.save(settings, store.revision())


if __name__ == '__main__':
    import_connections(json.load(sys.stdin))
