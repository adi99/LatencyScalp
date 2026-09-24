"""Secret resolution without copying credentials into application logs.

Production supports read-only container secret mounts and the operating
system's credential store. Environment variables remain available for local
development, but live configuration validation rejects that provider.
"""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import Callable, Mapping, Optional


class SecretResolutionError(RuntimeError):
    """A secret source is missing, ambiguous, or insecure."""


class SecretResolver:
    """Resolve secrets from environment variables, mounted files, or keyring."""

    VALID_PROVIDERS = {"environment", "file", "keyring"}

    def __init__(
        self,
        provider: str,
        *,
        environ: Optional[Mapping[str, str]] = None,
        keyring_getter: Optional[Callable[[str, str], Optional[str]]] = None,
        keyring_service: str = "latencyscalp",
    ) -> None:
        self.provider = provider.strip().lower()
        self.environ = os.environ if environ is None else environ
        self.keyring_getter = keyring_getter
        self.keyring_service = keyring_service

    def _file_path(self, name: str) -> Optional[Path]:
        value = self.environ.get(f"{name}_FILE")
        return Path(value).expanduser() if value else None

    @staticmethod
    def validate_file(path: Path) -> None:
        if not path.is_file():
            raise SecretResolutionError("configured secret file is missing or not a file")
        if os.name != "nt" and stat.S_IMODE(path.stat().st_mode) & 0o077:
            raise SecretResolutionError("secret file permissions must be 0600 or stricter")

    def _keyring_value(self, name: str) -> Optional[str]:
        getter = self.keyring_getter
        if getter is None:
            try:
                import keyring
            except ImportError as exc:
                raise SecretResolutionError(
                    "keyring provider requires the pinned keyring dependency"
                ) from exc
            getter = keyring.get_password
        try:
            return getter(self.keyring_service, name)
        except Exception as exc:
            raise SecretResolutionError("operating-system credential store lookup failed") from exc

    def value(self, name: str, default: Optional[str] = None) -> Optional[str]:
        if self.provider not in self.VALID_PROVIDERS:
            raise SecretResolutionError("SECRET_PROVIDER must be environment, file, or keyring")
        if self.provider == "environment":
            value = self.environ.get(name)
        elif self.provider == "file":
            path = self._file_path(name)
            if path is None:
                value = None
            else:
                self.validate_file(path)
                try:
                    value = path.read_text(encoding="utf-8").strip()
                except OSError as exc:
                    raise SecretResolutionError("configured secret file is unreadable") from exc
        else:
            value = self._keyring_value(name)
        return value if value not in {None, ""} else default

    def file_reference(self, name: str) -> Optional[str]:
        """Resolve a private-key path while leaving key material on disk."""
        if self.provider == "file":
            path = self._file_path(name)
            must_validate = True
        elif self.provider == "environment":
            raw = self.environ.get(name)
            path = Path(raw).expanduser() if raw else None
            must_validate = False
        elif self.provider == "keyring":
            raw = self._keyring_value(name)
            path = Path(raw).expanduser() if raw else None
            must_validate = True
        else:
            raise SecretResolutionError("SECRET_PROVIDER must be environment, file, or keyring")
        if path is not None and must_validate:
            self.validate_file(path)
        return str(path) if path is not None else None
