import os
from pathlib import Path

import pytest

from src.utils.secrets import SecretResolutionError, SecretResolver


def test_environment_provider_and_defaults(tmp_path: Path):
    key = tmp_path / "key.pem"
    key.write_text("private", encoding="utf-8")
    resolver = SecretResolver("environment", environ={"TOKEN": "value", "KEY": str(key)})
    assert resolver.value("TOKEN") == "value"
    assert resolver.value("EMPTY", "fallback") == "fallback"
    assert resolver.file_reference("KEY") == str(key)
    assert resolver.file_reference("MISSING") is None


def test_file_provider_reads_values_but_returns_private_key_reference(tmp_path: Path):
    secret = tmp_path / "token"
    secret.write_text(" value\n", encoding="utf-8")
    key = tmp_path / "private.pem"
    key.write_text("private", encoding="utf-8")
    if os.name != "nt":
        secret.chmod(0o600)
        key.chmod(0o600)
    resolver = SecretResolver(
        "file", environ={"TOKEN_FILE": str(secret), "KEY_FILE": str(key)}
    )
    assert resolver.value("TOKEN") == "value"
    assert resolver.value("MISSING", "default") == "default"
    assert resolver.file_reference("KEY") == str(key)


def test_keyring_provider_success_empty_and_failure(tmp_path: Path):
    values = {"TOKEN": "stored", "KEY": str(tmp_path / "key")}
    key_path = Path(values["KEY"])
    key_path.write_text("private", encoding="utf-8")
    # SecretResolver intentionally rejects group/world-readable private-key
    # files on POSIX.  Windows does not expose equivalent mode semantics, so
    # only tighten the fixture where the production validation applies.
    if os.name != "nt":
        key_path.chmod(0o600)
    resolver = SecretResolver("keyring", keyring_getter=lambda service, name: values.get(name))
    assert resolver.value("TOKEN") == "stored"
    assert resolver.value("MISSING", "default") == "default"
    assert resolver.file_reference("KEY") == values["KEY"]

    def broken(_service, _name):
        raise RuntimeError("credential store unavailable")

    with pytest.raises(SecretResolutionError, match="credential store lookup failed"):
        SecretResolver("keyring", keyring_getter=broken).value("TOKEN")


def test_invalid_missing_unreadable_and_insecure_files(monkeypatch, tmp_path: Path):
    with pytest.raises(SecretResolutionError, match="must be environment"):
        SecretResolver("unknown", environ={}).value("TOKEN")
    with pytest.raises(SecretResolutionError, match="must be environment"):
        SecretResolver("unknown", environ={}).file_reference("TOKEN")

    missing = tmp_path / "missing"
    resolver = SecretResolver("file", environ={"TOKEN_FILE": str(missing)})
    with pytest.raises(SecretResolutionError, match="missing or not a file"):
        resolver.value("TOKEN")

    secret = tmp_path / "secret"
    secret.write_text("value", encoding="utf-8")
    if os.name != "nt":
        secret.chmod(0o644)
        with pytest.raises(SecretResolutionError, match="0600"):
            SecretResolver("file", environ={"TOKEN_FILE": str(secret)}).value("TOKEN")
        secret.chmod(0o600)

    def denied(*_args, **_kwargs):
        raise OSError("denied")

    monkeypatch.setattr(Path, "read_text", denied)
    with pytest.raises(SecretResolutionError, match="unreadable"):
        SecretResolver("file", environ={"TOKEN_FILE": str(secret)}).value("TOKEN")
