"""krb5 provisioning: a password-verified principal gets a users row.

Minting a token for a valid Kerberos principal that had never logged in
through SSO used to fail while persisting the ticket, because no users row
existed. Provisioning must happen only after kinit succeeds, so an
unauthenticated caller still cannot insert rows (the gate added in 7bb5756d).
"""

import pytest
from sqlalchemy.exc import NoResultFound

from fastink.auth.backends import krb5


def _raise_not_found(**kwargs):
    raise NoResultFound("User not found")


@pytest.fixture
def added(monkeypatch):
    """Record add_user calls made by the krb5 provisioning helper."""
    import fastink.auth.user as user_module

    calls = []
    monkeypatch.setattr(user_module, "add_user", lambda username: calls.append(username))
    return calls


def test_provisions_missing_user(monkeypatch, added):
    monkeypatch.setattr(krb5, "get_user", _raise_not_found)

    krb5._ensure_user_provisioned("newbie")

    assert added == ["newbie"]


def test_skips_existing_user(monkeypatch, added):
    monkeypatch.setattr(krb5, "get_user", lambda **kwargs: {"id": "uid-1"})

    krb5._ensure_user_provisioned("oldie")

    assert added == []


def test_swallows_concurrent_insert(monkeypatch, added):
    import fastink.auth.user as user_module

    monkeypatch.setattr(krb5, "get_user", _raise_not_found)

    def racing_add(username):
        raise ValueError("User already exists")

    monkeypatch.setattr(user_module, "add_user", racing_add)

    krb5._ensure_user_provisioned("racer")  # must not raise


def test_create_krb5_provisions_only_after_kinit(monkeypatch):
    import fastink.auth.user as user_module

    order = []
    monkeypatch.setattr(krb5, "_generate_tgt", lambda u, p, path: order.append("kinit"))
    monkeypatch.setattr(krb5, "ccachefile_to_token", lambda path: "token")
    monkeypatch.setattr(krb5, "get_user", _raise_not_found)
    monkeypatch.setattr(krb5, "_persist_ccache_token", lambda u, t: order.append("persist"))
    monkeypatch.setattr(user_module, "add_user", lambda username: order.append("add"))

    assert krb5.create_krb5("newbie", "pw") is True
    assert order == ["kinit", "add", "persist"]


def test_failed_kinit_does_not_provision(monkeypatch):
    import fastink.auth.user as user_module

    def bad_password(username, password, path):
        raise ValueError("Password incorrect")

    calls = []
    monkeypatch.setattr(krb5, "_generate_tgt", bad_password)
    monkeypatch.setattr(user_module, "add_user", lambda username: calls.append("add"))
    monkeypatch.setattr(krb5, "_persist_ccache_token", lambda u, t: calls.append("persist"))

    with pytest.raises(ValueError):
        krb5.create_krb5("attacker", "wrong")

    assert calls == []
