"""Kalshi API authentication and request signing."""

import base64
import time
from pathlib import Path
from typing import Dict

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.backends import default_backend
from cryptography.exceptions import InvalidSignature


class KalshiAuth:
    """Handle Kalshi API authentication and request signing."""
    
    def __init__(self, key_id: str, private_key_path: str):
        """
        Initialize Kalshi authentication.
        
        Args:
            key_id: Kalshi API key ID
            private_key_path: Path to RSA private key file
        """
        self.key_id = key_id
        self.private_key = self._load_private_key(private_key_path)
    
    def _load_private_key(self, file_path: str) -> rsa.RSAPrivateKey:
        """Load RSA private key from file."""
        with open(file_path, "rb") as key_file:
            private_key = serialization.load_pem_private_key(
                key_file.read(),
                password=None,
                backend=default_backend()
            )
        return private_key
    
    def _sign_message(self, message: str) -> str:
        """
        Sign a message using RSA-PSS with SHA256.
        
        Args:
            message: Message to sign
            
        Returns:
            Base64-encoded signature
        """
        message_bytes = message.encode('utf-8')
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
    
    def get_headers(self, method: str, path: str) -> Dict[str, str]:
        """
        Generate authenticated headers for Kalshi API request.
        
        Args:
            method: HTTP method (GET, POST, etc.)
            path: API path (without query parameters)
            
        Returns:
            Dictionary of headers
        """
        # Strip query parameters from path before signing
        path_without_query = path.split('?')[0]
        
        # Generate timestamp
        timestamp_ms = int(time.time() * 1000)
        timestamp_str = str(timestamp_ms)
        
        # Create message to sign: timestamp + method + path
        message = timestamp_str + method + path_without_query
        
        # Sign the message
        signature = self._sign_message(message)
        
        return {
            'KALSHI-ACCESS-KEY': self.key_id,
            'KALSHI-ACCESS-SIGNATURE': signature,
            'KALSHI-ACCESS-TIMESTAMP': timestamp_str,
            'Content-Type': 'application/json'
        }
