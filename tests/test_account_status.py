from types import SimpleNamespace
import time
import threading

import pytest

from fastink.auth import account

local_status = account._local_account_status


@pytest.fixture(autouse=True)
def clear_status_cache():
    account.clear_account_status_cache()
    yield
    account.clear_account_status_cache()


@pytest.mark.anyio
async def test_account_status_timeout_does_not_wait_for_sync_worker(monkeypatch):
    def slow_status(_username):
        time.sleep(0.2)
        return {"account_valid": True, "password_valid": True}

    monkeypatch.setattr(account, "read_account_status", slow_status)
    started = time.monotonic()
    with pytest.raises(account.AccountStatusUnavailable, match="timed out"):
        await account.read_account_status_bounded("alice", timeout=0.02)
    assert time.monotonic() - started < 0.15


def setup_shadow(monkeypatch, *, pwd=True, shadow=None):
    monkeypatch.setattr(account.pwd, "getpwnam", lambda _: object() if pwd else _missing())
    monkeypatch.setattr(account.spwd, "getspnam", lambda _: shadow or SimpleNamespace(
        sp_pwdp="hash", sp_expire=-1, sp_lstchg=1, sp_max=99999, sp_inact=-1
    ))


def _missing():
    raise KeyError()


def configure_no_hook(monkeypatch, auth_type):
    from fastink.common.hooks import _HOOKS_REGISTRY

    monkeypatch.delitem(
        _HOOKS_REGISTRY, "fastink.auth.account.validate_account_status", raising=False
    )
    monkeypatch.setattr(
        account,
        "get_config",
        lambda section, key=None, fallback=None:
        {"auth": {"type": auth_type, "account_status_required": False}}.get(
            section, {}
        ).get(key, fallback),
    )


def test_missing_account_is_invalid(monkeypatch):
    setup_shadow(monkeypatch, pwd=False)
    assert local_status("missing") == {
        "account_valid": False, "password_valid": False
    }


def test_expired_and_locked_shadow_policies(monkeypatch):
    setup_shadow(monkeypatch, shadow=SimpleNamespace(
        sp_pwdp="!locked", sp_expire=1, sp_lstchg=1, sp_max=-1, sp_inact=-1
    ))
    result = local_status("alice")
    assert result == {"account_valid": False, "password_valid": False}
    setup_shadow(monkeypatch, shadow=SimpleNamespace(
        sp_pwdp="!locked", sp_expire=-1, sp_lstchg=1, sp_max=-1, sp_inact=-1
    ))
    assert local_status("alice") == {
        "account_valid": True, "password_valid": False
    }


def test_shadow_dates_use_unix_epoch_day_count(monkeypatch):
    setup_shadow(monkeypatch, shadow=SimpleNamespace(
        sp_pwdp="hash", sp_expire=30000, sp_lstchg=20000,
        sp_max=10000, sp_inact=-1,
    ))
    assert local_status("alice") == {
        "account_valid": True, "password_valid": True
    }


def test_shadow_expiry_changes_at_utc_epoch_day_boundary(monkeypatch):
    shadow = SimpleNamespace(
        sp_pwdp="hash", sp_expire=20001, sp_lstchg=10000,
        sp_max=20000, sp_inact=-1,
    )
    setup_shadow(monkeypatch, shadow=shadow)
    monkeypatch.setattr(account.time, "time", lambda: 20000 * 86400 + 86399)
    assert local_status("alice") == {"account_valid": True, "password_valid": True}
    monkeypatch.setattr(account.time, "time", lambda: 20001 * 86400)
    assert local_status("alice") == {"account_valid": False, "password_valid": True}


@pytest.mark.parametrize("last_change,max_days", [(0, 999), (1, 1)])
def test_forced_or_expired_password_does_not_invalidate_account(monkeypatch, last_change, max_days):
    setup_shadow(monkeypatch, shadow=SimpleNamespace(
        sp_pwdp="hash", sp_expire=-1, sp_lstchg=last_change,
        sp_max=max_days, sp_inact=-1
    ))
    status = local_status("alice")
    assert status == {"account_valid": True, "password_valid": False}


def test_unreadable_or_malformed_shadow_unavailable(monkeypatch):
    monkeypatch.setattr(account.pwd, "getpwnam", lambda _: object())
    monkeypatch.setattr(account.spwd, "getspnam", lambda _: (_ for _ in ()).throw(PermissionError()))
    with pytest.raises(account.AccountStatusUnavailable):
        local_status("alice")
    setup_shadow(monkeypatch, shadow=SimpleNamespace(sp_pwdp="hash"))
    with pytest.raises(account.AccountStatusUnavailable):
        local_status("alice")


@pytest.mark.parametrize(
    "auth_type,expected_password_valid",
    [("krb5", True), ("password", False)],
)
def test_no_hook_password_policy_depends_on_auth_backend(
    monkeypatch, auth_type, expected_password_valid
):
    configure_no_hook(monkeypatch, auth_type)
    setup_shadow(
        monkeypatch,
        shadow=SimpleNamespace(
            sp_pwdp="!locked", sp_expire=-1, sp_lstchg=1, sp_max=-1, sp_inact=-1
        ),
    )

    assert account.read_account_status("alice") == {
        "account_valid": True,
        "password_valid": expected_password_valid,
    }


@pytest.mark.parametrize(
    "auth_type,password_valid", [("krb5", False), ("password", True)]
)
def test_no_hook_expired_account_invalid_for_both_backends(
    monkeypatch, auth_type, password_valid
):
    configure_no_hook(monkeypatch, auth_type)
    setup_shadow(
        monkeypatch,
        shadow=SimpleNamespace(
            sp_pwdp="hash", sp_expire=1, sp_lstchg=1, sp_max=-1, sp_inact=-1
        ),
    )

    assert account.read_account_status("alice") == {
        "account_valid": False,
        "password_valid": password_valid,
    }


@pytest.mark.parametrize(
    "case", ["missing", "unreadable", "malformed"]
)
@pytest.mark.parametrize("auth_type", ["krb5", "password"])
def test_no_hook_still_fails_closed_for_unavailable_account_data(
    monkeypatch, case, auth_type
):
    configure_no_hook(monkeypatch, auth_type)
    if case == "missing":
        setup_shadow(monkeypatch, pwd=False)
        assert account.read_account_status("alice") == {
            "account_valid": False,
            "password_valid": False,
        }
    elif case == "unreadable":
        monkeypatch.setattr(account.pwd, "getpwnam", lambda _: object())
        monkeypatch.setattr(
            account.spwd,
            "getspnam",
            lambda _: (_ for _ in ()).throw(PermissionError()),
        )
        with pytest.raises(account.AccountStatusUnavailable):
            account.read_account_status("alice")
    else:
        setup_shadow(monkeypatch, shadow=SimpleNamespace(sp_pwdp="!locked"))
        with pytest.raises(account.AccountStatusUnavailable):
            account.read_account_status("alice")


def test_required_external_hook_and_strict_result(monkeypatch):
    from fastink.common.hooks import _HOOKS_REGISTRY
    hook_name = "fastink.auth.account.validate_account_status"
    prior = _HOOKS_REGISTRY.pop(hook_name, None)
    monkeypatch.setattr(account, "get_config", lambda *a, **k: True)
    try:
        with pytest.raises(account.AccountStatusUnavailable):
            account.read_account_status("alice")
        _HOOKS_REGISTRY[hook_name] = lambda **_: {"account_valid": 1, "password_valid": True}
        with pytest.raises(account.AccountStatusUnavailable):
            account.read_account_status("alice")
        _HOOKS_REGISTRY[hook_name] = lambda **_: {"account_valid": True, "password_valid": False}
        assert account.read_account_status("alice")["password_valid"] is False
    finally:
        _HOOKS_REGISTRY.pop(hook_name, None)
        if prior:
            _HOOKS_REGISTRY[hook_name] = prior


def test_legacy_krb5_uses_compatibility_hook_without_external_hook(monkeypatch):
    from datetime import datetime, timedelta
    from fastink.auth.backends import krb5
    from fastink.common.hooks import _HOOKS_REGISTRY

    hook_name = "fastink.auth.account.validate_account_status"
    prior = _HOOKS_REGISTRY.pop(hook_name, None)
    setup_shadow(monkeypatch, shadow=SimpleNamespace(
        sp_pwdp="!locked", sp_expire=-1, sp_lstchg=1, sp_max=-1, sp_inact=-1
    ))
    monkeypatch.setattr(account, "get_config", lambda *a, **k: False)
    monkeypatch.setattr(krb5, "get_user", lambda **_: {"id": 7, "username": "alice"})
    monkeypatch.setattr(krb5, "get_kerberos_token", lambda **_: {
        "token": "persisted-tgt", "expired_at": datetime.now() + timedelta(hours=2)
    })
    monkeypatch.setattr(krb5, "_encryption_enabled", lambda: False)
    try:
        assert account.read_account_status("alice") == {
            "account_valid": True, "password_valid": False
        }
        assert krb5.get_krb5(username="alice", expire_in=60) == "persisted-tgt"
    finally:
        _HOOKS_REGISTRY.pop(hook_name, None)
        if prior:
            _HOOKS_REGISTRY[hook_name] = prior


def test_successful_external_account_status_is_cached(monkeypatch):
    from fastink.common.hooks import _HOOKS_REGISTRY
    calls = []
    monkeypatch.setattr(account, "get_config", lambda *a, **k: False)
    monkeypatch.setitem(
        _HOOKS_REGISTRY,
        "fastink.auth.account.validate_account_status",
        lambda **_: calls.append(True) or {
            "account_valid": True, "password_valid": True,
        },
    )

    expected = {"account_valid": True, "password_valid": True}
    assert account.read_account_status("cache-user") == expected
    assert account.read_account_status("cache-user") == expected
    assert calls == [True]


def test_invalid_account_status_is_not_cached(monkeypatch):
    from fastink.common.hooks import _HOOKS_REGISTRY
    calls = []
    monkeypatch.setattr(account, "get_config", lambda *a, **k: False)
    monkeypatch.setitem(
        _HOOKS_REGISTRY,
        "fastink.auth.account.validate_account_status",
        lambda **_: calls.append(True) or {
            "account_valid": False, "password_valid": False,
        },
    )

    account.read_account_status("invalid-user")
    account.read_account_status("invalid-user")
    assert calls == [True, True]


def test_account_status_cache_expiry_requeries(monkeypatch):
    from fastink.common.hooks import _HOOKS_REGISTRY
    now = [100.0]
    calls = []
    monkeypatch.setattr(account.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(account, "get_config", lambda *a, **k: False)
    monkeypatch.setitem(
        _HOOKS_REGISTRY,
        "fastink.auth.account.validate_account_status",
        lambda **_: calls.append(True) or {
            "account_valid": True, "password_valid": True,
        },
    )

    account.read_account_status("expiry-user")
    now[0] += account._ACCOUNT_STATUS_CACHE_TTL
    account.read_account_status("expiry-user")
    assert calls == [True, True]


def test_concurrent_account_status_cache_access_is_consistent(monkeypatch):
    from fastink.common.hooks import _HOOKS_REGISTRY
    calls = []
    barrier = threading.Barrier(8)
    monkeypatch.setattr(account, "get_config", lambda *a, **k: False)

    def status(**_):
        calls.append(True)
        return {"account_valid": True, "password_valid": True}

    monkeypatch.setitem(
        _HOOKS_REGISTRY, "fastink.auth.account.validate_account_status", status
    )
    results = []

    def read():
        barrier.wait()
        results.append(account.read_account_status("concurrent-user"))

    threads = [threading.Thread(target=read) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results == [{"account_valid": True, "password_valid": True}] * 8
    assert len(calls) >= 1
