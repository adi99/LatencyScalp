"""Kalshi API authentication and request signing.

Kalshi accepts RSA and Ed25519 API keys. Both sign ``timestamp + METHOD +
path`` (query string removed): RSA with PSS/SHA-256 (MGF1 SHA-256, salt the
digest length), Ed25519 directly. The signature is base64-encoded.
https://docs.kalshi.com/getting_started/quick_start_websockets
"""

import base64
import time
from typing import Dict, Union
from urllib.parse import urlparse

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from cryptography.hazmat.backends import default_backend
from cryptography.exceptions import InvalidSignature

KalshiPrivateKey = Union[rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey]
# Smallest RSA key the dashboard accepts; Ed25519 keys have one fixed size.
MIN_RSA_KEY_BITS = 2048


def is_supported_private_key(key) -> bool:
    """An RSA key of at least 2048 bits, or an Ed25519 key."""
    if isinstance(key, rsa.RSAPrivateKey):
        return key.key_size >= MIN_RSA_KEY_BITS
    return isinstance(key, ed25519.Ed25519PrivateKey)


class KalshiAuth:
    """Handle Kalshi API authentication and request signing."""

    def __init__(self, key_id: str, private_key_path: str):
        """
        Initialize Kalshi authentication.

        Args:
            key_id: Kalshi API key ID
            private_key_path: Path to an RSA or Ed25519 private key file (PEM)
        """
        self.key_id = key_id
        self.private_key = self._load_private_key(private_key_path)

    def _load_private_key(self, file_path: str) -> KalshiPrivateKey:
        """Load an RSA or Ed25519 private key from file."""
        with open(file_path, "rb") as key_file:
            private_key = serialization.load_pem_private_key(
                key_file.read(),
                password=None,
                backend=default_backend()
            )
        if not isinstance(private_key, (rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey)):
            raise ValueError("Kalshi private key must be an RSA or Ed25519 key")
        return private_key

    @property
    def is_ed25519(self) -> bool:
        return isinstance(self.private_key, ed25519.Ed25519PrivateKey)

    def _sign_message(self, message: str) -> str:
        """
        Sign a message: RSA-PSS with SHA256, or Ed25519.

        Args:
            message: Message to sign

        Returns:
            Base64-encoded signature
        """
        message_bytes = message.encode('utf-8')
        if self.is_ed25519:
            return base64.b64encode(self.private_key.sign(message_bytes)).decode('utf-8')
        try:
            signature = self.private_key.sign(
                message_bytes,
                padding.PSS(
                    mgf=padding.MGF1(hashes.SHA256()),
                    salt_length=padding.PSS.DIGEST_LENGTH
                ),
                hashes.SHA256()
            )
            return base64.b64encode(signature).decode('utf-8')
        except InvalidSignature as e:
            raise ValueError("RSA sign PSS failed") from e

    def _signed_headers(self, method: str, path: str) -> Dict[str, str]:
        # Strip query parameters from path before signing
        path_without_query = path.split('?')[0]
        timestamp_str = str(int(time.time() * 1000))
        # Create message to sign: timestamp + method + path
        signature = self._sign_message(timestamp_str + method.upper() + path_without_query)
        return {
            'KALSHI-ACCESS-KEY': self.key_id,
            'KALSHI-ACCESS-SIGNATURE': signature,
            'KALSHI-ACCESS-TIMESTAMP': timestamp_str,
        }

    def get_headers(self, method: str, path: str) -> Dict[str, str]:
        """
        Generate authenticated headers for Kalshi API request.

        Args:
            method: HTTP method (GET, POST, etc.)
            path: API path (without query parameters)

        Returns:
            Dictionary of headers
        """
        return {**self._signed_headers(method, path), 'Content-Type': 'application/json'}

    def create_auth_headers(self, method: str, url: str) -> Dict[str, str]:
        """Signing hook with the shape of the Kalshi SDK's ``KalshiAuth``.

        The SDK only loads RSA keys, so for an Ed25519 key the client installs
        this object as ``KalshiClient.kalshi_auth``. Like the SDK, a full URL is
        signed by its path, and anything else as given without its query.
        """
        path = urlparse(url).path if url.startswith("http") else url
        return self._signed_headers(method, path)
