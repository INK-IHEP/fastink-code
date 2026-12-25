"""Read-only permission checks must not hide failed group authorization."""

import pytest
from sqlalchemy.exc import OperationalError

from fastink.auth import permission
from fastink.auth import common
from fastink.auth import groups


@pytest.fixture
def permission_db_stubs(monkeypatch):
    monkeypatch.setattr(common, "get_user", lambda **_kwargs: {"id": 1})
    monkeypatch.setattr(common, "get_permission", lambda **_kwargs: {"id": 2})
    monkeypatch.setattr(common, "get_user_permission", lambda **_kwargs: None)


def test_read_only_propagates_group_resolver_failure_but_legacy_suppresses(
    monkeypatch, permission_db_stubs
):
    def unavailable(_username):
        raise RuntimeError("group resolver unavailable")

    monkeypatch.setattr(permission, "get_user_groups", unavailable)
    monkeypatch.setattr(
        permission, "get_user_groups_for_permission",
        lambda username, *, strict: unavailable(username),
    )

    assert permission.check_user_permission("alice", "bespro") is False
    with pytest.raises(RuntimeError, match="group resolver unavailable"):
        permission.check_user_permission("alice", "bespro", read_only=True)


def test_read_only_propagates_group_permission_database_failure_but_legacy_suppresses(
    monkeypatch, permission_db_stubs
):
    monkeypatch.setattr(permission, "get_user_groups", lambda _username: ["physics"])
    monkeypatch.setattr(
        permission, "get_user_groups_for_permission",
        lambda username, *, strict: ["physics"],
    )

    def unavailable(**_kwargs):
        raise OperationalError("select groups", {}, RuntimeError("database down"))

    monkeypatch.setattr(common, "get_group_names_by_permission", unavailable)

    assert permission.check_user_permission("alice", "bespro") is False
    with pytest.raises(OperationalError, match="database down"):
        permission.check_user_permission("alice", "bespro", read_only=True)


def test_default_os_resolver_treats_unknown_user_as_no_groups(monkeypatch):
    monkeypatch.setattr(
        groups.pwd, "getpwnam",
        lambda _username: (_ for _ in ()).throw(KeyError("alice")),
    )
    resolver = groups.get_user_groups._original_func

    assert resolver("alice") == []
    assert resolver("alice", strict=True) == []


def test_default_os_resolver_propagates_os_failure_in_strict_mode(monkeypatch):
    monkeypatch.setattr(
        groups.pwd, "getpwnam",
        lambda _username: (_ for _ in ()).throw(OSError("NSS unavailable")),
    )
    resolver = groups.get_user_groups._original_func

    assert resolver("alice") == []
    with pytest.raises(OSError, match="NSS unavailable"):
        resolver("alice", strict=True)


def test_strict_group_adapter_keeps_legacy_hook_signatures(monkeypatch):
    calls = []

    def legacy_hook(username):
        calls.append(username)
        return ["physics"]

    monkeypatch.setattr(groups, "get_hook", lambda *_args: legacy_hook)
    assert groups.get_user_groups_for_permission("alice", strict=True) == ["physics"]
    assert calls == ["alice"]


@pytest.mark.parametrize("mode", ["read_only", "session_read", "session_write"])
def test_permission_checks_use_strict_default_resolver(monkeypatch, mode):
    monkeypatch.setattr(common, "get_user", lambda **_kwargs: {"id": 1})
    monkeypatch.setattr(common, "get_permission", lambda **_kwargs: {"id": 2})
    monkeypatch.setattr(common, "get_user_permission", lambda **_kwargs: None)
    monkeypatch.setattr(
        groups.pwd, "getpwnam",
        lambda _username: (_ for _ in ()).throw(KeyError("alice")),
    )

    class Result:
        def scalar_one(self):
            return 1

        def scalar_one_or_none(self):
            return None

    class Session:
        info = {}

        def execute(self, _statement):
            return Result()

    if mode == "read_only":
        assert permission.check_user_permission(
            "alice", "bespro", read_only=True
        ) is False
    else:
        assert permission.check_user_permission(
            "alice", "bespro", session=Session(),
            read_only=(mode == "session_read"),
        ) is False

    # Unknown OS users are no-groups in all modes, including legacy.
    assert permission.check_user_permission("alice", "bespro") is False
