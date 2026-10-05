"""Validated local preferences. Secrets are referenced, never stored in this file."""
import json
import math
import os
import uuid
from pathlib import Path
from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS

ROOT = Path(__file__).resolve().parents[2]
PATH = ROOT / 'data' / 'dashboard-settings.json'
SERVICE = 'latencyscalp-dashboard'
SPORTS = list(PINNODDS_SPORTSMELD_SPORTS.values())
# label, default, minimum, maximum, integer
FIELDS = {
    'KALSHI_SUBACCOUNT': ('Kalshi subaccount (0 = primary; 1–63 requires group ID)', 0, 0, 63, True),
    'KALSHI_DEMO_SUBACCOUNT': ('Kalshi demo subaccount (0 = primary; 1–63 requires group ID)', 0, 0, 63, True),
    'MIN_EDGE_THRESHOLD': ('Minimum net edge (probability)', .05, 0, 1, False),
    'MAX_POSITION_SIZE': ('Maximum position (contracts)', 100, 1, 100000, True),
    'MAX_TOTAL_EXPOSURE': ('Total exposure limit ($)', 1000, 1, 1000000, True),
    'MAX_DAILY_LOSS': ('Daily loss limit ($)', 500, .01, 1000000, False),
    'MAX_EVENT_EXPOSURE': ('Event exposure limit ($)', 300, .01, 1000000, False),
    'MAX_SPORT_EXPOSURE': ('Sport exposure limit ($)', 800, .01, 1000000, False),
    'MAX_HOLD_TIME_SECONDS': ('Maximum hold (seconds)', 60, 1, 86400, False),
    'MAX_LOSS_CENTS': ('Stop loss (cents)', 5, 1, 99, True),
    'PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS': ('REST verification timeout (seconds)', 1, .1, 30, False),
}
CONNECTIONS = {
    'pinnodds': ['PINNODDS_API_KEY'],
    'sportsmeld': ['SPORTSMELD_API_KEY'],
    'betfair': ['BETFAIR_ODDS_API_KEY'],
    'kalshi_production': ['KALSHI_PROD_API_KEY_ID', 'KALSHI_PROD_PRIVATE_KEY'],
    'kalshi_demo': ['KALSHI_DEMO_API_KEY_ID', 'KALSHI_DEMO_PRIVATE_KEY'],
}
CHOICES = {
    'SECRET_PROVIDER': ('Credential provider (production requires file or keyring)', 'environment', ['environment', 'file', 'keyring']),
    'BETFAIR_ODDS_VERIFICATION_MODE': ('Betfair verification', 'observe', ['off', 'observe', 'enforce']),
    'PINNODDS_REST_VERIFICATION_ENABLED': ('Pinnodds REST verification', '', ['', 'true', 'false']),
}


def validate(values):
    if not isinstance(values, dict) or set(values) - (set(FIELDS) | set(CHOICES) | {'SPORTS_TO_MONITOR', 'KALSHI_ORDER_GROUP_ID', 'KALSHI_DEMO_ORDER_GROUP_ID'}):
        raise ValueError('Unknown settings')
    result = {}
    for name, value in values.items():
        if name in ('KALSHI_ORDER_GROUP_ID', 'KALSHI_DEMO_ORDER_GROUP_ID'):
            if not isinstance(value, str) or len(value) > 128 or any(not (c.isalnum() or c in '-_') for c in value):
                raise ValueError('Enter a valid existing Kalshi order group ID')
            result[name] = value
        elif name == 'SPORTS_TO_MONITOR':
            if not isinstance(value, list) or not value or any(not isinstance(s, str) or s not in SPORTS for s in value):
                raise ValueError('Select at least one supported sport')
            result[name] = list(dict.fromkeys(value))
        elif name in CHOICES:
            if not isinstance(value, str) or value not in CHOICES[name][2]:
                raise ValueError(f'Invalid selection for {name}')
            result[name] = value
        else:
            _, _, low, high, integer = FIELDS[name]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not low <= value <= high or (integer and int(value) != value):
                raise ValueError(f'Invalid value for {name}: expected {low} to {high}')
            result[name] = int(value) if integer else value
    return result


class Preferences:
    def __init__(self, path=PATH, *, vault=None, demo=False):
        self.path = Path(path)
        self.vault = vault
        self.demo = demo
        self.memory = {'revision': '', 'values': {}, 'credentials': {}}

    def read(self):
        data = self.memory if self.demo else (json.loads(self.path.read_text()) if self.path.exists() else self.memory)
        validate(data['values'])
        return data

    def write(self, data):
        data = {**data, 'revision': uuid.uuid4().hex}
        if self.demo:
            self.memory = data
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
            try:
                with temporary.open('x', encoding='utf-8') as handle:
                    json.dump(data, handle)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, self.path)
            finally:
                temporary.unlink(missing_ok=True)
        return data

    def keyring(self):
        if self.vault is not None:
            return self.vault
        import keyring
        backend = keyring.get_keyring()
        # Fail closed on plaintext, chained, and unknown third-party backends.
        if not type(backend).__module__.startswith(('keyring.backends.Windows', 'keyring.backends.macOS', 'keyring.backends.SecretService')):
            raise RuntimeError('A supported operating-system credential store is required')
        return keyring

    def save(self, values, revision):
        data = self.read()
        if revision != data['revision']:
            raise ValueError('Settings changed in another session. Reload first.')
        data = {**data, 'values': {**data['values'], **validate(values)}}
        hold = data['values'].get('MAX_HOLD_TIME_SECONDS', float(os.getenv('MAX_HOLD_TIME_SECONDS', '60')))
        if hold <= float(os.getenv('MIN_HOLD_TIME_SECONDS', '2')):
            raise ValueError('Maximum hold must exceed MIN_HOLD_TIME_SECONDS')
        return self.write(data)

    def credential(self, name, *, data=None):
        ref = (self.read() if data is None else data)['credentials'].get(name)
        if not ref:
            return None
        raw = self.keyring().get_password(SERVICE, ref)
        if not raw:
            raise RuntimeError('Saved credential is unavailable in the operating-system store')
        return json.loads(raw)

    def save_credential(self, name, values, revision, private_key_pem=None):
        data = self.read()
        if revision != data['revision']:
            raise ValueError('Settings changed in another session. Reload first.')
        if self.demo:
            raise ValueError('Credential storage is disabled in preview mode')
        imported = private_key_pem is not None
        key_field = next((f for f in CONNECTIONS.get(name, []) if f.endswith('PRIVATE_KEY')), None)
        expected = set(CONNECTIONS.get(name, [])) - ({key_field} if imported else set())
        if name not in CONNECTIONS or not isinstance(values, dict) or set(values) != expected or (imported and not key_field):
            raise ValueError('Supply every field for this connection')
        if any(not isinstance(v, str) or not v.strip() or len(v) > 4096 or '\n' in v or '\r' in v for v in values.values()):
            raise ValueError('Credential fields must be nonempty single-line values')
        values = {k: v.strip() for k, v in values.items()}
        for field, value in values.items():
            if field.endswith('PRIVATE_KEY'):
                from src.utils.secrets import SecretResolver
                from src.kalshi.auth import KalshiAuth
                from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
                path = Path(value).expanduser().resolve()
                try:
                    SecretResolver.validate_file(path)
                    auth = KalshiAuth('validation', str(path))
                    if not isinstance(auth.private_key, RSAPrivateKey) or auth.private_key.key_size < 2048:
                        raise ValueError()
                except Exception:
                    raise ValueError('Select a readable RSA private-key file (2048 bits or larger)') from None
                values[field] = str(path)
        reference = uuid.uuid4().hex
        vault = self.keyring()
        managed_path = None
        saved_in_vault = False
        try:
            if imported:
                from .private_keys import validate_pem, write_private_key
                pem_bytes = validate_pem(private_key_pem)
                managed_path = write_private_key(self.path, name, pem_bytes)
                values[key_field] = str(managed_path)
            vault.set_password(SERVICE, reference, json.dumps(values))
            saved_in_vault = True
            return self.write({**data, 'credentials': {**data['credentials'], name: reference}})
        except Exception:
            if managed_path:
                managed_path.unlink(missing_ok=True)
            if saved_in_vault:
                vault.delete_password(SERVICE, reference)
            raise

    def public(self):
        data = self.read()
        defaults = {k: float(os.getenv(k, spec[1])) for k, spec in FIELDS.items()}
        defaults.update({k: os.getenv(k, spec[1]) for k, spec in CHOICES.items()})
        defaults['SPORTS_TO_MONITOR'] = os.getenv('SPORTS_TO_MONITOR', ','.join(SPORTS)).split(',')
        defaults['KALSHI_ORDER_GROUP_ID'] = os.getenv('KALSHI_ORDER_GROUP_ID', '')
        defaults['KALSHI_DEMO_ORDER_GROUP_ID'] = os.getenv('KALSHI_DEMO_ORDER_GROUP_ID', '')
        return {**data, 'values': {**defaults, **data['values']},
                'credentials': {k: bool(data['credentials'].get(k)) for k in CONNECTIONS},
                'fields': {k: {'label': v[0], 'min': v[2], 'max': v[3], 'integer': v[4]} for k, v in FIELDS.items()},
                'choices': {k: {'label': v[0], 'options': v[2]} for k, v in CHOICES.items()},
                'sports': SPORTS, 'connections': CONNECTIONS}


def load_startup_preferences():
    """Load before Config class construction; retain an immutable applied revision."""
    store = Preferences()
    data = store.read()
    for name, value in data['values'].items():
        os.environ[name] = ','.join(value) if isinstance(value, list) else str(value)
    if os.getenv('OPERATING_MODE') == 'demo' and (
        'KALSHI_DEMO_SUBACCOUNT' in data['values']
        or 'KALSHI_DEMO_ORDER_GROUP_ID' in data['values']
        or any(name.startswith('kalshi_') for name in data['credentials'])
    ):
        os.environ['KALSHI_SUBACCOUNT'] = str(data['values'].get('KALSHI_DEMO_SUBACCOUNT', 0))
        os.environ['KALSHI_ORDER_GROUP_ID'] = data['values'].get('KALSHI_DEMO_ORDER_GROUP_ID', '')
    credentials = {}
    for name in data['credentials']:
        credentials.update(store.credential(name, data=data) or {})
    return data['revision'], credentials
