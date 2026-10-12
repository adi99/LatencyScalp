"""Kalshi signing (RSA and Ed25519) and streaming WebSocket reconnects.

https://docs.kalshi.com/getting_started/quick_start_websockets
"""

import asyncio
import base64

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

from src.kalshi import async_client as client_module
from src.kalshi.async_client import (
    STREAM_RECONNECT_BASE_SECONDS, STREAM_RECONNECT_MAX_SECONDS, KalshiAsyncClient,
)
from src.kalshi.auth import KalshiAuth, is_supported_private_key
from tests.factories import make_kalshi_client


def _key_file(tmp_path, key, name):
    path = tmp_path / name
    path.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                       serialization.NoEncryption()))
    return str(path)


@pytest.fixture(scope="module")
def rsa_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(scope="module")
def ed_key():
    return ed25519.Ed25519PrivateKey.generate()


def _verify(key, headers, method, path):
    message = (headers["KALSHI-ACCESS-TIMESTAMP"] + method + path).encode()
    signature = base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"])
    if isinstance(key, ed25519.Ed25519PrivateKey):
        key.public_key().verify(signature, message)
    else:
        key.public_key().verify(signature, message, padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())


@pytest.mark.parametrize("which", ["rsa", "ed25519"])
def test_both_key_types_sign_timestamp_method_and_path_without_query(tmp_path, rsa_key, ed_key, which):
    key = rsa_key if which == "rsa" else ed_key
    auth = KalshiAuth("key-id", _key_file(tmp_path, key, f"{which}.pem"))
    assert auth.is_ed25519 is (which == "ed25519")

    headers = auth.get_headers("GET", "/trade-api/ws/v2?x=1")
    assert headers["KALSHI-ACCESS-KEY"] == "key-id" and len(headers["KALSHI-ACCESS-TIMESTAMP"]) == 13
    _verify(key, headers, "GET", "/trade-api/ws/v2")

    # The SDK hook: a full URL is signed by its path, like the SDK's own signer.
    sdk = auth.create_auth_headers("post", "https://external-api.kalshi.com/trade-api/v2/portfolio/orders")
    assert "Content-Type" not in sdk
    _verify(key, sdk, "POST", "/trade-api/v2/portfolio/orders")


def test_other_and_small_keys_are_refused(tmp_path):
    from cryptography.hazmat.primitives.asymmetric import ec
    with pytest.raises(ValueError, match="RSA or Ed25519"):
        KalshiAuth("key-id", _key_file(tmp_path, ec.generate_private_key(ec.SECP256R1()), "ec.pem"))
    assert not is_supported_private_key(rsa.generate_private_key(public_exponent=65537, key_size=1024))


@pytest.mark.parametrize("which", ["rsa", "ed25519"])
def test_the_rest_sdk_signs_with_either_key(tmp_path, rsa_key, ed_key, which):
    key = rsa_key if which == "rsa" else ed_key
    client = KalshiAsyncClient("https://external-api.demo.kalshi.co/trade-api/v2", "key-id",
                               _key_file(tmp_path, key, f"{which}.pem"), auto_refresh_rate_limits=False)
    # The SDK refuses Ed25519 keys, so the bot's signer is installed in its place.
    assert isinstance(client.client.kalshi_auth, KalshiAuth) is (which == "ed25519")
    headers = client.client.kalshi_auth.create_auth_headers("GET", "/trade-api/v2/portfolio/balance")
    _verify(key, headers, "GET", "/trade-api/v2/portfolio/balance")


class FlakyStream:
    """A stream whose listener drops at once and whose first connects fail."""

    def __init__(self, failures):
        self.failures = failures
        self.subscribed_tickers = {"A"}
        self.connects = 0
        self.resubscribed = []
        self.websocket = None

    async def listen(self):
        raise ConnectionError("dropped")

    async def connect(self):
        self.connects += 1
        if self.connects <= self.failures:
            raise ConnectionError("refused")

    async def subscribe_orderbook(self, tickers):
        self.resubscribed.append(sorted(tickers))

    async def close(self):
        self.websocket = None


def _client(stream):
    client = make_kalshi_client()
    client.stream_ws = stream
    client.connected = True
    client._closing = False
    client._orders_subscribed = client._fills_subscribed = False
    client._market_lifecycle_subscribed = False
    client.connection_lock = asyncio.Lock()
    client.stream_ws_task = None
    return client


@pytest.mark.asyncio
async def test_stream_reconnects_back_off_exponentially_and_reset_after_success(monkeypatch):
    stream = FlakyStream(failures=6)
    client = _client(stream)
    delays = []

    async def sleep(seconds):
        delays.append(seconds)
        if stream.connects > stream.failures:  # reconnected once: stop after its next drop
            client.connected = False

    monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
    await client._stream_ws_loop()

    assert delays[:7] == [2, 4, 8, 16, 30, 30, 30]  # doubling, capped
    assert delays[7] == STREAM_RECONNECT_BASE_SECONDS  # reset by the successful reconnect
    assert max(delays) == STREAM_RECONNECT_MAX_SECONDS
    assert stream.resubscribed == [["A"]]  # subscriptions replayed on reconnect


@pytest.mark.asyncio
async def test_reconnect_never_gives_up_after_its_quick_attempts(monkeypatch):
    stream = FlakyStream(failures=10)
    client = _client(stream)
    started = []

    async def sleep(_seconds):
        pass

    monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(client_module.asyncio, "create_task", lambda coroutine: started.append(coroutine) or coroutine)
    client._stream_ws_loop = lambda: "stream-loop"
    await client._reconnect()

    assert stream.connects == 3
    # Handed to the stream loop, which keeps retrying with backoff.
    assert client.connected is True and started == ["stream-loop"]
    assert stream.subscribed_tickers == {"A"}


@pytest.mark.asyncio
async def test_reconnect_stays_down_while_closing(monkeypatch):
    stream = FlakyStream(failures=10)
    client = _client(stream)

    async def sleep(_seconds):
        client._closing = True  # shutdown began during the attempts

    monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
    await client._reconnect()
    assert client.connected is False and client.stream_ws_task is None
