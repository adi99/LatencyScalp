"""A later logout must not be overwritten by an earlier concurrent login."""
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from src.dashboard import sessions
from src.dashboard.sessions import SessionStore


@pytest.mark.parametrize("revoke_all", [False, True])
def test_revocation_survives_an_overlapping_login_and_restart(tmp_path, monkeypatch, revoke_all):
    path = tmp_path / "sessions.json"
    store = SessionStore(path)
    cookie, key = store.create("account")
    store.confirm(cookie, 100)
    prepared, release, revoking, revoked = (threading.Event() for _ in range(4))
    replace = sessions.os.replace
    login_thread = []

    def delayed_replace(source, target):
        if threading.get_ident() in login_thread:
            prepared.set()
            assert release.wait(5), "Login was not released"
        return replace(source, target)

    def login():
        login_thread.append(threading.get_ident())
        return store.create("account")

    def revoke():
        revoking.set()
        if revoke_all:
            store.clear()
        else:
            store.remove(cookie)
        revoked.set()

    monkeypatch.setattr(sessions.os, "replace", delayed_replace)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(login)
        try:
            assert prepared.wait(5)
            second = pool.submit(revoke)
            assert revoking.wait(5)
            # Without serialization, revocation completes while the older
            # login snapshot is waiting to overwrite it.
            revoked.wait(.2)
        finally:
            release.set()
        new_cookie, new_key = first.result(timeout=5)
        second.result(timeout=5)

    restored = SessionStore(path)
    for current in (store, restored):
        assert not current.valid(cookie, "account")
        assert not current.key_matches(cookie, key)
        assert current.valid(new_cookie, "account") is (not revoke_all)
        assert current.key_matches(new_cookie, new_key) is (not revoke_all)
    assert not store.take_confirmation(cookie, 0)
