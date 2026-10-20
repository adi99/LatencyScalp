"""Private-key import uses generated test keys, never account credentials."""
import json
import os
from pathlib import Path
from unittest.mock import Mock
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa, ec
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.preferences import Preferences
from src.dashboard.private_keys import validate_pem
from src.dashboard.server import create_app
from tests.test_dashboard_product import Vault
from tests.dashboard_session import login, admin_store, confirm


@pytest.fixture(scope='module')
def pem():
    key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
    return key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()


def test_import_creates_and_links_rsa_file_without_exposing_pem(tmp_path,pem):
    name,prefix='kalshi_production','KALSHI_PROD'
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    saved=store.save_credential(name,{prefix+'_API_KEY_ID':'test-id'},'',pem)
    credential=store.credential(name)
    path=Path(credential[prefix+'_PRIVATE_KEY'])
    assert path.is_absolute() and path.parent==tmp_path/'private-keys' and path.suffix=='.pem'
    assert path.name.startswith(name+'-')
    assert serialization.load_pem_private_key(path.read_bytes(),None).key_size==2048
    assert 'PRIVATE KEY' not in json.dumps(store.public())
    assert pem not in store.path.read_text() and pem not in json.dumps(list(store.vault.values.values()))
    assert store.read()['revision']==saved['revision']
    if os.name!='nt':assert path.stat().st_mode & 0o077==0


def test_replacement_keeps_running_engine_key_and_failed_save_rolls_back(tmp_path,pem,monkeypatch):
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    first=store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'one'},'',pem)
    old_path=Path(store.credential('kalshi_production')['KALSHI_PROD_PRIVATE_KEY'])
    second=store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'one'},first['revision'],pem)
    assert old_path.exists()
    before=set((tmp_path/'private-keys').iterdir())
    refs=dict(store.vault.values)
    monkeypatch.setattr(store,'write',Mock(side_effect=OSError('disk unavailable')))
    with pytest.raises(OSError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'two'},second['revision'],pem)
    assert set((tmp_path/'private-keys').iterdir())==before
    assert store.vault.values==refs
    assert store.credential('kalshi_production')['KALSHI_PROD_API_KEY_ID']=='one'


def test_vault_failure_removes_new_file(tmp_path,pem):
    vault=Vault();vault.set_password=Mock(side_effect=RuntimeError('vault unavailable'))
    store=Preferences(tmp_path/'settings.json',vault=vault)
    with pytest.raises(RuntimeError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'test'},'',pem)
    assert not list((tmp_path/'private-keys').glob('*.pem'))
    assert not store.path.exists()


def test_stale_revision_never_writes_keys(tmp_path,pem):
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    with pytest.raises(ValueError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'test'},'stale',pem)
    assert not (tmp_path/'private-keys').exists()


def test_reject_invalid_encrypted_small_and_non_rsa_keys(pem):
    rsa_key=rsa.generate_private_key(public_exponent=65537,key_size=1024)
    ec_key=ec.generate_private_key(ec.SECP256R1())
    encrypted=serialization.load_pem_private_key(pem.encode(),None).private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.BestAvailableEncryption(b'test'))
    for value in ('invalid secret material','x'*16385,encrypted.decode(),rsa_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode(),ec_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()):
        with pytest.raises(ValueError) as error:validate_pem(value)
        assert value not in str(error.value)


def test_ed25519_keys_are_accepted():
    # Kalshi API keys may be Ed25519 as well as RSA.
    from cryptography.hazmat.primitives.asymmetric import ed25519
    key=ed25519.Ed25519PrivateKey.generate()
    pem=key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()
    assert serialization.load_pem_private_key(validate_pem(pem),None).public_key()==key.public_key()


@pytest.mark.asyncio
@pytest.mark.parametrize('sub,group', [(0, ''), (1, ''), (0, 'group-only')])
async def test_import_api_auth_redaction_and_startup_path_compatibility(tmp_path,pem,monkeypatch,sub,group):
    from unittest.mock import AsyncMock
    discover = AsyncMock()
    monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    saved=store.save({'KALSHI_SUBACCOUNT': sub, 'KALSHI_ORDER_GROUP_ID': group}, '')
    body={'revision':saved['revision'],'values':{'KALSHI_PROD_API_KEY_ID':'test'},'private_key_pem':pem}
    async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
        assert (await client.put('/api/connections/kalshi_production',json=body)).status==401
        await login(client, 'login')
        assert (await client.put('/api/connections/kalshi_production',json=body,headers={'Origin':'https://other.example'})).status==403
        # Saving a credential needs the password again.
        assert (await client.put('/api/connections/kalshi_production',json=body)).status==428
        await confirm(client, 'login')
        response=await client.put('/api/connections/kalshi_production',json=body)
        assert response.status==200
        assert store.read()['values']['KALSHI_SUBACCOUNT'] == 0
        assert store.read()['values']['KALSHI_ORDER_GROUP_ID'] == ''
        discover.assert_not_awaited()
        assert 'PRIVATE KEY' not in await response.text()
        assert 'PRIVATE KEY' not in await (await client.get('/api/settings')).text()
        assert 'PRIVATE KEY' not in await (await client.get('/api/activity')).text()
        from src.kalshi.auth import KalshiAuth
        saved=store.credential('kalshi_production')
        auth=KalshiAuth(saved['KALSHI_PROD_API_KEY_ID'],saved['KALSHI_PROD_PRIVATE_KEY'])
        assert auth.private_key.key_size==2048


@pytest.mark.asyncio
async def test_discovery_failure_preserves_explicit_routing(tmp_path,pem,monkeypatch):
    from unittest.mock import AsyncMock
    discover = AsyncMock(side_effect=TimeoutError())
    monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    previous=store.save({'KALSHI_SUBACCOUNT': 1, 'KALSHI_ORDER_GROUP_ID': 'old-prod'}, '')
    body={'revision':previous['revision'],'values':{'KALSHI_PROD_API_KEY_ID':'replacement'},'private_key_pem':pem}
    async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
        await login(client, 'login')
        await confirm(client, 'login')
        response=await client.put('/api/connections/kalshi_production',json=body)
        assert response.status==200
        result=await response.json()
        assert result['saved'] and 'setup incomplete' in result['message']
        assert store.credential('kalshi_production')['KALSHI_PROD_API_KEY_ID']=='replacement'
        values=store.read()['values']
        assert values['KALSHI_SUBACCOUNT']==1 and values['KALSHI_ORDER_GROUP_ID']=='old-prod'
        assert discover.call_args.args[1]['KALSHI_ORDER_GROUP_ID']=='old-prod'
        assert (await client.put('/api/connections/kalshi_production',json=body)).status==428  # One confirmation, one action
        await confirm(client, 'login')
        stale=await client.put('/api/connections/kalshi_production',json=body)
        assert stale.status==400
        assert discover.await_count==1


@pytest.mark.asyncio
async def test_kalshi_demo_connection_no_longer_exists(tmp_path,pem,monkeypatch):
    from unittest.mock import AsyncMock
    discover = AsyncMock()
    monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
    store=Preferences(tmp_path/'settings.json',vault=Vault())
    previous=store.save({'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'prod'}, '')
    body={'revision':previous['revision'],'values':{'KALSHI_DEMO_API_KEY_ID':'demo-key'},'private_key_pem':pem}
    async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
        await login(client, 'login')
        response=await client.put('/api/connections/kalshi_demo',json=body)
    assert response.status==400
    assert 'kalshi_demo' not in store.public()['connections']
    discover.assert_not_awaited()
    assert not (tmp_path/'private-keys').exists()
