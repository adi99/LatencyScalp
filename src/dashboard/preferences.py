"""Validated local preferences. Secrets are referenced, never stored in this file."""
import json
import math
import os
import uuid
from pathlib import Path
from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
from src.matching.sportsmeld_plans import (
    CUSTOM as SPORTSMELD_CUSTOM, DEFAULT_PLAN as DEFAULT_SPORTSMELD_PLAN,
    PLAN_CHOICES as SPORTSMELD_PLAN_CHOICES, describe_plans as describe_sportsmeld_plans,
    resolve_plan as resolve_sportsmeld_plan,
)

ROOT = Path(__file__).resolve().parents[2]
PATH = ROOT / 'data' / 'dashboard-settings.json'
SERVICE = 'latencyscalp-dashboard'
SPORTS = list(PINNODDS_SPORTSMELD_SPORTS.values())

# Custom plan limits, each mapped to its SportsMeldPlan field.
SPORTSMELD_CUSTOM_FIELDS = {
    'SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND': 'requests_per_second',
    'SPORTSMELD_CUSTOM_MAX_SOURCES': 'max_sources',
    'SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE': 'max_events_per_source',
}
# label, default, minimum, maximum, integer
FIELDS = {
    'KALSHI_SUBACCOUNT': ('Kalshi subaccount (0 = primary; 1–63 requires group ID)', 0, 0, 63, True),
    'MIN_EDGE_THRESHOLD': ('Minimum net edge (%)', .05, 0, 1, False),
    'MAX_TOTAL_EXPOSURE': ('Paper trading starting balance ($)', 1000, 1, 1000000, True),
    'MAX_DAILY_LOSS': ('Daily loss limit ($)', 500, .01, 1000000, False),
    'MAX_EVENT_EXPOSURE': ('Event exposure limit ($)', 300, .01, 1000000, False),
    'MAX_SPORT_EXPOSURE': ('Sport exposure limit ($)', 800, .01, 1000000, False),
    'MAX_HOLD_TIME_SECONDS': ('Maximum hold (seconds)', 60, 1, 86400, False),
    'MAX_LOSS_CENTS': ('Stop loss (cents)', 5, 1, 99, True),
    'MAX_ENTRY_TO_BID_DEPTH_RATIO': ('Position / best-bid depth (%)', .5, .01, 1, False),
    'URGENT_EXIT_MAX_SLIPPAGE_CENTS': ('Urgent exit slippage per attempt (cents)', 2, 0, 99, False),
    'MAX_URGENT_EXIT_EXPOSURE': ('Urgent exposure blocking all entries ($)', 100, .01, 1000000, False),
    'URGENT_EXIT_ALERT_SECONDS': ('Unresolved urgent exit alert after (seconds)', 5, .1, 86400, False),
    'PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS': ('REST verification timeout (seconds)', 1, .1, 30, False),
    'PINNODDS_ENTRY_MAX_AGE_SECONDS': ('Oldest Pinnacle price an entry may use (seconds)', 5, .5, 15, False),
    'POLYMARKET_MIN_DAILY_VOLUME_USD': ('Polymarket minimum 24h volume ($)', 1000, 0, 1000000000, False),
    'POLYMARKET_MAX_GAME_HOURS': ('Polymarket entries stop this long after game start (hours)', 5, .5, 48, False),
}
# Stored as fractions, shown and entered as percentages in the UI.
PERCENT_FIELDS = {'MIN_EDGE_THRESHOLD', 'MAX_ENTRY_TO_BID_DEPTH_RATIO'}
VENUES = ['kalshi', 'polymarket', 'both']
# Connections each venue choice needs to trade live (Pinnodds always). Each
# entry is a group: any one connection in a group satisfies it.
VENUE_CONNECTIONS = {
    'kalshi': [['pinnodds'], ['sportsmeld'], ['kalshi_production']],
    'polymarket': [['pinnodds'], ['sportsmeld'], ['polymarket', 'polymarket_session']],
    'both': [['pinnodds'], ['sportsmeld'], ['kalshi_production'], ['polymarket', 'polymarket_session']],
}
CONNECTIONS = {
    'pinnodds': ['PINNODDS_API_KEY'],
    'sportsmeld': ['SPORTSMELD_API_KEY', 'SPORTSMELD_PLAN'],
    'betfair': ['BETFAIR_ODDS_API_KEY'],
    'kalshi_production': ['KALSHI_PROD_API_KEY_ID', 'KALSHI_PROD_PRIVATE_KEY'],
    'polymarket': ['POLYMARKET_PRIVATE_KEY'],
    'polymarket_session': ['POLYMARKET_SESSION_KEY', 'POLYMARKET_WALLET_ADDRESS'],
}
# Fields a connection may also carry; an empty value is left out. The API trio
# is all-or-none (empty: derived from the key at startup).
OPTIONAL_CONNECTION_FIELDS = {
    # Required (all three) only with the Custom plan.
    'sportsmeld': list(SPORTSMELD_CUSTOM_FIELDS),
    'polymarket': ['POLYMARKET_WALLET_ADDRESS', 'POLYMARKET_API_KEY', 'POLYMARKET_API_SECRET',
                   'POLYMARKET_API_PASSPHRASE', 'POLYMARKET_RELAYER_API_KEY',
                   'POLYMARKET_RELAYER_API_KEY_ADDRESS'],
}
POLYMARKET_API_FIELDS = ('POLYMARKET_API_KEY', 'POLYMARKET_API_SECRET', 'POLYMARKET_API_PASSPHRASE')
# Not secret: saved as a setting (the engine reads it from the environment),
# never in the credential store. A session key needs it; a wallet private key
# needs it for a legacy Proxy or Safe wallet and otherwise uses its own Deposit Wallet.
SETTING_CONNECTION_FIELDS = {'POLYMARKET_WALLET_ADDRESS', 'SPORTSMELD_PLAN', *SPORTSMELD_CUSTOM_FIELDS}
WALLET_KEY_FIELDS = {'POLYMARKET_PRIVATE_KEY', 'POLYMARKET_SESSION_KEY'}
# Kalshi keys are RSA key files; the Polymarket key is a wallet's hex key.
KEY_FILE_FIELDS = {'KALSHI_PROD_PRIVATE_KEY'}
CHOICES = {
    'SECRET_PROVIDER': ('Credential provider (production requires file or keyring)', 'environment', ['environment', 'file', 'keyring']),
    'BETFAIR_ODDS_VERIFICATION_MODE': ('Betfair verification', 'observe', ['off', 'observe', 'enforce']),
    'PINNODDS_REST_VERIFICATION_ENABLED': ('Pinnodds REST verification', '', ['', 'true', 'false']),
    'TRADING_VENUES': ('Trading venues', 'kalshi', VENUES),
    'POLYMARKET_OBSERVER_ENABLED': ('Polymarket lag observer', 'false', ['false', 'true']),
    'POLYMARKET_FILL_CONFIRMATION': ('Book Polymarket fills when trades are', 'CONFIRMED', ['CONFIRMED', 'MINED']),
    'POLYMARKET_MAKER_EXITS_ENABLED': ('Polymarket maker exits (post-only sell at the ask)', 'true', ['true', 'false']),
}


SETTING_NAMES = set(FIELDS) | set(CHOICES) | {'SPORTS_TO_MONITOR', 'KALSHI_ORDER_GROUP_ID'} | SETTING_CONNECTION_FIELDS


def polymarket_private_key(value):
    """Normalize a 32-byte hex wallet key to ``0x``-prefixed form."""
    key = value[2:] if value[:2].lower() == '0x' else value
    if len(key) != 64 or any(c not in '0123456789abcdefABCDEF' for c in key):
        raise ValueError('Enter the wallet private key as 64 hexadecimal characters (optionally 0x-prefixed)')
    return '0x' + key.lower()


def sportsmeld_plan_limits(values):
    """The SportsMeld plan in ``values`` with its limits; ValueError when unusable."""
    return resolve_sportsmeld_plan(values.get('SPORTSMELD_PLAN'), **{
        limit: values.get(field) for field, limit in SPORTSMELD_CUSTOM_FIELDS.items()
    })


def validate(values):
    if not isinstance(values, dict) or set(values) - SETTING_NAMES:
        raise ValueError('Unknown settings')
    result = {}
    for name, value in values.items():
        if name == 'KALSHI_ORDER_GROUP_ID':
            if not isinstance(value, str) or len(value) > 128 or any(not (c.isalnum() or c in '-_') for c in value):
                raise ValueError('Enter a valid existing Kalshi order group ID')
            result[name] = value
        elif name == 'POLYMARKET_WALLET_ADDRESS':
            if not isinstance(value, str) or (value and (
                    len(value) != 42 or value[:2].lower() != '0x'
                    or any(c not in '0123456789abcdefABCDEF' for c in value[2:]))):
                raise ValueError('Enter a 0x-prefixed Polygon wallet address, or leave it empty')
            result[name] = value
        elif name == 'SPORTSMELD_PLAN':
            if not isinstance(value, str) or value not in SPORTSMELD_PLAN_CHOICES:
                raise ValueError('Choose your SportsMeld plan: Bettor, Scout or Custom')
            result[name] = value
        elif name in SPORTSMELD_CUSTOM_FIELDS:
            # Range-checked with the plan below; empty clears it.
            if not isinstance(value, str) or len(value) > 16:
                raise ValueError('Enter the Custom plan limits as numbers')
            result[name] = value.strip()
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
    def __init__(self, path=PATH, *, vault=None):
        self.path = Path(path)
        self.vault = vault
        self.memory = {'revision': '', 'values': {}, 'credentials': {}}

    def _load(self):
        return json.loads(self.path.read_text()) if self.path.exists() else self.memory

    def read(self):
        """Strict: an invalid saved value fails here, so the engine never starts with it."""
        data = self._load()
        validate(data['values'])
        return data

    def revision(self):
        return self._load()['revision']

    @staticmethod
    def split(values):
        """Separate valid saved values from names that no longer validate."""
        valid, invalid = {}, []
        for name, value in values.items():
            try:
                valid.update(validate({name: value}))
            except ValueError:
                invalid.append(name)
        return valid, sorted(invalid)

    def write(self, data):
        from datetime import datetime, timezone
        from .settings_evidence import safe_values
        previous = self._load()
        data = {**data, 'revision': uuid.uuid4().hex}
        before, after = safe_values(previous['values']), safe_values(data['values'])
        changes = [{'key': key, 'before': before.get(key), 'after': after.get(key),
                    'reset': key not in data['values']}
                   for key in sorted(set(before) | set(after)) if before.get(key) != after.get(key)]
        data['history'] = [*previous.get('history', [])[-99:], {
            'time': datetime.now(timezone.utc).isoformat(), 'revision': data['revision'],
            'previous_revision': previous['revision'], 'changes': changes,
            'sensitive_settings_changed': any(previous['values'].get(k) != data['values'].get(k)
                for k in set(previous['values']) | set(data['values']) if k not in before and k not in after),
            'credentials_changed': previous.get('credentials') != data.get('credentials'),
        }]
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
        backend_name = os.getenv('DASHBOARD_CREDENTIAL_BACKEND', 'keyring')
        if backend_name == 'file':
            from .credential_store import FileCredentialStore
            return FileCredentialStore(os.environ['DASHBOARD_CREDENTIAL_DIR'])
        if backend_name != 'keyring':
            raise RuntimeError('Unknown dashboard credential backend')
        import keyring
        backend = keyring.get_keyring()
        # Fail closed on plaintext, chained, and unknown third-party backends.
        if not type(backend).__module__.startswith(('keyring.backends.Windows', 'keyring.backends.macOS', 'keyring.backends.SecretService')):
            raise RuntimeError('A supported operating-system credential store is required')
        return keyring

    def save(self, values, revision, reset=()):
        """Store only the supplied overrides; names in ``reset`` fall back to the environment."""
        data = self._load()
        if revision != data['revision']:
            raise ValueError('Settings changed in another session. Reload first.')
        if not isinstance(reset, (list, tuple)) or any(not isinstance(k, str) or k not in SETTING_NAMES for k in reset):
            raise ValueError('Unknown settings')
        values = validate(values)
        if set(values) & set(reset):
            raise ValueError('A setting cannot be both changed and reset')
        kept, invalid = self.split(data['values'])
        # An invalid saved value can be fixed by replacing or resetting it,
        # but is never carried forward silently.
        unresolved = set(invalid) - set(reset) - set(values)
        if unresolved:
            raise ValueError('Replace or reset invalid saved settings: ' + ', '.join(sorted(unresolved)))
        kept = {k: v for k, v in kept.items() if k not in reset}
        data = {**data, 'values': {**kept, **values}}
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
            raise RuntimeError('Saved credential is unavailable in the configured credential store')
        return json.loads(raw)

    def save_credential(self, name, values, revision, private_key_pem=None):
        data = self._load()
        if revision != data['revision']:
            raise ValueError('Settings changed in another session. Reload first.')
        imported = private_key_pem is not None
        key_field = next((f for f in CONNECTIONS.get(name, []) if f in KEY_FILE_FIELDS), None)
        expected = set(CONNECTIONS.get(name, [])) - ({key_field} if imported else set())
        optional = set(OPTIONAL_CONNECTION_FIELDS.get(name, []))
        if (name not in CONNECTIONS or not isinstance(values, dict) or (imported and not key_field)
                or not expected <= set(values) <= expected | optional):
            raise ValueError('Supply every field for this connection')
        if any(not isinstance(v, str) or len(v) > 4096 or '\n' in v or '\r' in v for v in values.values()):
            raise ValueError('Credential fields must be single-line values')
        values = {k: v.strip() for k, v in values.items()}
        if any(not values[k] for k in expected):
            raise ValueError('Credential fields must be nonempty single-line values')
        # Settings fields keep an explicit empty value (clears the setting).
        values = {k: v for k, v in values.items() if v or k in SETTING_CONNECTION_FIELDS}
        api = [values.get(k) for k in POLYMARKET_API_FIELDS]
        if any(api) and not all(api):
            raise ValueError('Enter the CLOB API key, secret and passphrase together, or leave all three empty')
        if bool(values.get('POLYMARKET_RELAYER_API_KEY')) != bool(values.get('POLYMARKET_RELAYER_API_KEY_ADDRESS')):
            raise ValueError('Enter the relayer API key and its address together, or leave both empty')
        settings = {k: values.pop(k) for k in list(values) if k in SETTING_CONNECTION_FIELDS}
        settings = validate(settings)
        if 'SPORTSMELD_PLAN' in settings:
            if settings['SPORTSMELD_PLAN'] != SPORTSMELD_CUSTOM:
                # Bettor and Scout limits are fixed by the plan; stale custom values go.
                settings.update({field: '' for field in SPORTSMELD_CUSTOM_FIELDS})
            sportsmeld_plan_limits(settings)
        previous = data['credentials'].get(name)
        for field, value in values.items():
            if field in WALLET_KEY_FIELDS:
                values[field] = polymarket_private_key(value)
            elif field in KEY_FILE_FIELDS:
                from src.utils.secrets import SecretResolver
                from src.kalshi.auth import KalshiAuth, is_supported_private_key
                path = Path(value).expanduser().resolve()
                try:
                    SecretResolver.validate_file(path)
                    auth = KalshiAuth('validation', str(path))
                    if not is_supported_private_key(auth.private_key):
                        raise ValueError()
                except Exception:
                    raise ValueError('Select a readable RSA (2048 bits or larger) or Ed25519 '
                                     'private-key file') from None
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
            result = self.write({**data, 'values': {**data['values'], **settings},
                                 'credentials': {**data['credentials'], name: reference}})
        except Exception:
            if managed_path:
                managed_path.unlink(missing_ok=True)
            if saved_in_vault:
                vault.delete_password(SERVICE, reference)
            raise
        # A running engine loaded its credentials at startup, so the replaced
        # secret is no longer needed. Key files are kept; see OPERATIONS.md.
        if previous:
            self._forget(vault, previous)
        return result

    def remove_credential(self, name, revision):
        data = self._load()
        if revision != data['revision']:
            raise ValueError('Settings changed in another session. Reload first.')
        if name not in CONNECTIONS:
            raise ValueError('Unknown connection')
        previous = data['credentials'].get(name)
        if not previous:
            raise ValueError('No saved credential for this connection')
        result = self.write({**data, 'credentials': {k: v for k, v in data['credentials'].items() if k != name}})
        self._forget(self.keyring(), previous)
        return result

    @staticmethod
    def _forget(vault, reference):
        try:
            vault.delete_password(SERVICE, reference)
        except Exception:
            # Already absent, or the store refused; the reference is unlinked either way.
            pass

    def public(self):
        from .settings_evidence import DESCRIPTIONS
        # Lenient, unlike read(): the page must load so a bad value can be fixed.
        data = self._load()
        saved, invalid = self.split(data['values'])
        defaults, environment_errors = {}, []
        for name, spec in FIELDS.items():
            try:
                defaults[name] = float(os.getenv(name, spec[1]))
            except ValueError:
                defaults[name] = float(spec[1])
                environment_errors.append(name)
        for name, spec in CHOICES.items():
            defaults[name] = os.getenv(name, spec[1])
            if defaults[name] not in spec[2]:
                defaults[name] = spec[1]
                environment_errors.append(name)
        defaults['SPORTS_TO_MONITOR'] = os.getenv('SPORTS_TO_MONITOR', ','.join(SPORTS)).split(',')
        defaults['KALSHI_ORDER_GROUP_ID'] = os.getenv('KALSHI_ORDER_GROUP_ID', '')
        defaults['POLYMARKET_WALLET_ADDRESS'] = os.getenv('POLYMARKET_WALLET_ADDRESS', '')
        defaults['SPORTSMELD_PLAN'] = os.getenv('SPORTSMELD_PLAN', DEFAULT_SPORTSMELD_PLAN).strip().lower()
        if defaults['SPORTSMELD_PLAN'] not in SPORTSMELD_PLAN_CHOICES:
            defaults['SPORTSMELD_PLAN'] = DEFAULT_SPORTSMELD_PLAN
            environment_errors.append('SPORTSMELD_PLAN')
        for field in SPORTSMELD_CUSTOM_FIELDS:
            defaults[field] = os.getenv(field, '')
        return {**data, 'credential_backend': os.getenv('DASHBOARD_CREDENTIAL_BACKEND', 'keyring'), 'values': {**defaults, **saved},
                'environment_values': defaults, 'overrides': sorted(data['values']),
                'invalid_overrides': invalid, 'environment_errors': sorted(environment_errors),
                'credentials': {k: bool(data['credentials'].get(k)) for k in CONNECTIONS},
                'fields': {k: {'label': v[0], 'min': v[2], 'max': v[3], 'integer': v[4],
                               'percent': k in PERCENT_FIELDS, 'description': DESCRIPTIONS.get(k, '')} for k, v in FIELDS.items()},
                'choices': {k: {'label': v[0], 'options': v[2]} for k, v in CHOICES.items()},
                'sports': SPORTS, 'connections': CONNECTIONS, 'venue_connections': VENUE_CONNECTIONS,
                'optional_connection_fields': OPTIONAL_CONNECTION_FIELDS,
                'sportsmeld_plans': describe_sportsmeld_plans(),
                'setting_connection_fields': sorted(SETTING_CONNECTION_FIELDS)}


def load_startup_preferences():
    """Load before Config class construction; retain an immutable applied revision."""
    store = Preferences()
    for attempt in range(2):
        data = store.read()
        try:
            credentials = {}
            # Only connections this version defines; a stored one it no
            # longer uses is never loaded.
            for name in data['credentials'].keys() & CONNECTIONS.keys():
                credentials.update(store.credential(name, data=data) or {})
            break
        except RuntimeError:
            # Replacing a credential deletes the old secret. If that happened
            # between the two reads, the next read sees the new reference.
            if attempt:
                raise
    for name, value in data['values'].items():
        os.environ[name] = ','.join(value) if isinstance(value, list) else str(value)
    return data['revision'], credentials
