from types import SimpleNamespace
from uuid import uuid4

import pytest

pytestmark = pytest.mark.integration
pytest.importorskip("ihep_plugin.plugin")

from fastink.auth import common, permission, scope_options
from fastink.auth.principal import Principal
from fastink.auth.scope_options import get_key_options
from fastink.auth.scope_registry import get_scope_definitions
from fastink.common.plugin_interface import plugin_manager


@pytest.fixture(autouse=True)
def _activate_installed_plugin(monkeypatch):
    monkeypatch.setattr(plugin_manager, "configured_plugin_packages", ["ihep_plugin"])
    monkeypatch.setattr(plugin_manager, "active_plugin_packages", {"ihep_plugin"})
    monkeypatch.setattr(plugin_manager, "failed_plugin_packages", {})
    monkeypatch.setattr(plugin_manager, "loaded_plugins", [])
    async def active(_username):
        return {"account_valid": True, "password_valid": True}
    monkeypatch.setattr(scope_options, "read_account_status_bounded", active)


@pytest.fixture
def _enable_bes_for_grant_tests(monkeypatch):
    from ihep_plugin import plugin as plugin_module

    monkeypatch.setattr(plugin_module, "bes_enabled", lambda: True)


@pytest.fixture
def db_user():
    username = f"authz_ihep_{uuid4().hex}"
    common.add_user(username)
    yield username
    common.delete_user_cascade(common.get_user(username=username)["id"])


def _principal(username):
    return Principal(username=username, issuer="test", subject=username,
                     credential_class="session", scopes=[])


def _grant(username, name):
    permission.add_permission(name)
    user = common.get_user(username=username)
    item = common.get_permission(permission=name)
    common.add_user_permission(user["id"], item["id"])


def _option(options, name):
    return next(item for item in options["scopes"] if item["name"] == name)


def _assert_unimplemented_bes_scopes_blocked(options):
    for name in (
        "bes:dataset:read", "bes:bossversion:read", "bes:bossversion:manage"
    ):
        item = _option(options, name)
        assert not item["selectable"]
        assert item["reason"] == "No v3 route yet; enable when the endpoint ships"


def _assert_workflow_scopes_selectable(options):
    for name in (
        "bes:workflow:read", "bes:workflow:submit", "bes:workflow:cancel"
    ):
        assert _option(options, name)["selectable"]


def test_production_declarations_keep_bes_user_and_admin_policy(
    db_user, _enable_bes_for_grant_tests
):
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    assert definitions["bes:workflow:submit"].grant_policy == "bes_user"
    assert definitions["bes:bossversion:manage"].grant_policy == "bes_admin"
    for name in (
        "bes:dataset:read", "bes:bossversion:read", "bes:bossversion:manage"
    ):
        assert name in definitions

    neither = asyncio_run(get_key_options(_principal(db_user)))
    assert not _option(neither, "bes:workflow:submit")["selectable"]
    _assert_unimplemented_bes_scopes_blocked(neither)

    _grant(db_user, "bespro")
    ordinary = asyncio_run(get_key_options(_principal(db_user)))
    _assert_workflow_scopes_selectable(ordinary)
    _assert_unimplemented_bes_scopes_blocked(ordinary)

    admin = f"authz_ihep_admin_{uuid4().hex}"
    common.add_user(admin)
    try:
        _grant(admin, "bespro_admin")
        admin_options = asyncio_run(get_key_options(_principal(admin)))
        _assert_workflow_scopes_selectable(admin_options)
        _assert_unimplemented_bes_scopes_blocked(admin_options)
    finally:
        common.delete_user_cascade(common.get_user(username=admin)["id"])


def test_configured_nondefault_bes_permission_names_use_production_policy(
    db_user, monkeypatch, _enable_bes_for_grant_tests
):
    import ihep_plugin.bes.auth as bes_auth

    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, fallback: (
            ["bes_workflow_custom"] if key == "user_permissions"
            else ["bes_manager_custom"] if key == "admin_permissions"
            else []
        ),
    )
    _grant(db_user, "bes_workflow_custom")
    options = asyncio_run(get_key_options(_principal(db_user)))
    _assert_workflow_scopes_selectable(options)
    _assert_unimplemented_bes_scopes_blocked(options)

    manager = f"authz_mgr_{uuid4().hex[:12]}"
    common.add_user(manager)
    try:
        _grant(manager, "bes_manager_custom")
        options = asyncio_run(get_key_options(_principal(manager)))
        _assert_workflow_scopes_selectable(options)
        _assert_unimplemented_bes_scopes_blocked(options)
    finally:
        common.delete_user_cascade(common.get_user(username=manager)["id"])


def test_configured_bes_group_alternatives_and_withdrawal(
    db_user, monkeypatch, _enable_bes_for_grant_tests
):
    import grp
    import pwd
    import ihep_plugin.bes.auth as bes_auth

    groups = [SimpleNamespace(gr_name="configured-bes-user", gr_mem=[db_user])]
    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, fallback: (
            ["configured-bes-user"] if key == "user_groups"
            else ["configured-bes-admin"] if key == "admin_groups"
            else fallback
        ),
    )
    monkeypatch.setattr(grp, "getgrall", lambda: groups)
    monkeypatch.setattr(
        grp, "getgrgid", lambda _gid: SimpleNamespace(gr_name="default-group")
    )
    monkeypatch.setattr(pwd, "getpwnam",
                        lambda _name: SimpleNamespace(pw_gid=1, pw_uid=1000))

    result = asyncio_run(get_key_options(_principal(db_user)))
    _assert_workflow_scopes_selectable(result)
    _assert_unimplemented_bes_scopes_blocked(result)

    groups.clear()
    result = asyncio_run(get_key_options(_principal(db_user)))
    assert not _option(result, "bes:workflow:submit")["selectable"]

    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, fallback: ["configured-bes-user"]
        if key in {"user_groups", "admin_groups"} else fallback,
    )
    groups.append(SimpleNamespace(gr_name="configured-bes-user", gr_mem=[db_user]))
    result = asyncio_run(get_key_options(_principal(db_user)))
    _assert_workflow_scopes_selectable(result)
    _assert_unimplemented_bes_scopes_blocked(result)


def test_group_lookup_failure_fails_closed(
    db_user, monkeypatch, _enable_bes_for_grant_tests
):
    import grp
    import pwd
    import ihep_plugin.bes.auth as bes_auth

    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, fallback: ["configured-bes-user"]
        if key == "user_groups" else [],
    )
    monkeypatch.setattr(grp, "getgrall", lambda: [])
    monkeypatch.setattr(
        pwd, "getpwnam", lambda _name: SimpleNamespace(pw_gid=1, pw_uid=1000)
    )
    monkeypatch.setattr(
        grp, "getgrgid",
        lambda _gid: (_ for _ in ()).throw(OSError("group lookup failed")),
    )
    result = asyncio_run(get_key_options(_principal(db_user)))
    assert not _option(result, "bes:workflow:submit")["selectable"]


def test_source_disabled_bes_is_discovered_as_blocked(monkeypatch):
    from ihep_plugin import plugin as plugin_module

    monkeypatch.setattr(plugin_module, "bes_enabled", lambda: False)
    definitions = [s for s in get_scope_definitions() if s.source == "bes"]
    assert len(definitions) == 6
    assert all(not s.enabled and s.reason == "BES plugin is disabled"
               for s in definitions)


def test_installed_entry_point_is_visible_without_configuration(monkeypatch):
    from fastink.common import config
    from fastink.common.plugin_interface import plugin_manager

    monkeypatch.setattr(config, "get_config", lambda *args, **kwargs: "")
    monkeypatch.setattr(plugin_manager, "active_plugin_packages", set())
    definitions = {s.name: s for s in get_scope_definitions()}
    assert "bes:workflow:submit" in definitions
    assert not definitions["bes:workflow:submit"].enabled
    assert definitions["bes:workflow:submit"].reason == (
        "Plugin activation failed or is not configured"
    )


def asyncio_run(coro):
    import asyncio
    return asyncio.run(coro)
