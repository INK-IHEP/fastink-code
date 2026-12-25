import asyncio
import threading
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.auth import common, permission
from fastink.auth.principal import Principal
from fastink.auth import scope_options
from fastink.auth.scope_options import get_key_options
from fastink.auth.scope_registry import ScopeDefinition, get_scope_definitions
from fastink.routers.v3.authz import router


def _principal(username, credential_class="session"):
    return Principal(username=username, issuer="test", subject=username,
                     credential_class=credential_class, scopes=[])


@pytest.fixture(autouse=True)
def _active_account(monkeypatch):
    async def active(_username):
        return {"account_valid": True, "password_valid": True}
    monkeypatch.setattr(scope_options, "read_account_status_bounded", active)


@pytest.fixture
def db_user():
    username = f"authz_options_{uuid4().hex}"
    common.add_user(username)
    yield username
    user = common.get_user(username=username)
    common.delete_user_cascade(user["id"])


def _grant_user(username, permission_name):
    permission.add_permission(permission_name)
    user = common.get_user(username=username)
    permission_record = common.get_permission(permission=permission_name)
    common.add_user_permission(user["id"], permission_record["id"])
    return permission_record


def _item(result, name):
    return next(item for item in result["scopes"] if item["name"] == name)


def test_core_scope_definitions_have_no_fabricated_permission_requirements():
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    for name in ("jobs:read", "jobs:submit", "jobs:cancel", "files:read",
                 "files:write", "files:delete", "monitoring:read"):
        assert definitions[name].permission is None
    assert definitions["admin"].self_issue is False


def test_scope_declarations_reject_cross_owner_duplicates(monkeypatch):
    from fastink.common.plugin_interface import plugin_manager

    class Plugin:
        def get_scope_definitions(self):
            return [ScopeDefinition("jobs:read", "Conflict", "plugin", "read")]
    monkeypatch.setattr(plugin_manager, "loaded_plugins", [Plugin()])
    with pytest.raises(ValueError, match="Duplicate scope"):
        get_scope_definitions()


@pytest.mark.parametrize(
    "declaration",
    [
        ScopeDefinition("bad:enabled", "Bad", "plugin", "read", enabled="false"),
        ScopeDefinition("bad:self", "Bad", "plugin", "read", self_issue="false"),
        ScopeDefinition("bad:classes", "Bad", "plugin", "read",
                        credential_classes=("user_key", 1)),
        ScopeDefinition("bad:label", 1, "plugin", "read"),
        {"name": "bad:enabled-dict", "enabled": "false"},
    ],
)
def test_scope_declarations_reject_malformed_normalized_fields(monkeypatch, declaration):
    from fastink.common.plugin_interface import plugin_manager

    class Plugin:
        def get_scope_definitions(self):
            return [declaration]

    monkeypatch.setattr(plugin_manager, "loaded_plugins", [Plugin()])
    with pytest.raises((TypeError, ValueError)):
        get_scope_definitions()


def test_core_options_do_not_require_nonexistent_permission_rows(db_user):
    result = asyncio.run(get_key_options(_principal(db_user)))
    for name in ("jobs:read", "files:read", "monitoring:read"):
        assert _item(result, name)["selectable"]
        assert _item(result, name)["reason"] is None
    assert not _item(result, "admin")["selectable"]
    assert _item(result, "admin")["reason"]


def test_admin_identity_keeps_ordinary_core_capabilities(db_user):
    _grant_user(db_user, "admin")
    result = asyncio.run(get_key_options(_principal(db_user)))
    assert _item(result, "jobs:read")["selectable"]
    assert _item(result, "files:read")["selectable"]
    assert not _item(result, "admin")["selectable"]


def test_plugin_scope_without_existing_grant_policy_stays_blocked(monkeypatch, db_user):
    from fastink.common.plugin_interface import plugin_manager

    class Plugin:
        def get_scope_definitions(self):
            return [ScopeDefinition("plugin:unmapped", "Unmapped", "example", "read")]
    monkeypatch.setattr(plugin_manager, "loaded_plugins", [Plugin()])
    option = _item(asyncio.run(get_key_options(_principal(db_user))), "plugin:unmapped")
    assert not option["selectable"]
    assert option["reason"] == "Current user or group grant is missing"


def test_legacy_scope_provider_and_credential_field_compatibility(monkeypatch, db_user):
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager

    class LegacyPlugin(FastINKPlugin):
        def get_name(self):
            return "legacy-plugin"
        def get_version(self):
            return "1"
        def get_scope_definitions(self):
            return [
                {"name": "legacy:session", "label": "Session only",
                 "source": "legacy", "risk": "read",
                 "credential_classes": ["session"]},
                {"name": "legacy:service", "label": "Service only",
                 "source": "legacy", "risk": "read",
                 "allowed_credentials": "service_key"},
            ]

    monkeypatch.setattr(plugin_manager, "loaded_plugins", [LegacyPlugin()])
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    assert definitions["legacy:session"].credential_classes == ("session",)
    assert definitions["legacy:service"].credential_classes == ("service_key",)
    options = asyncio.run(get_key_options(_principal(db_user)))
    assert _item(options, "legacy:session")["reason"] == "Credential class is not allowed"
    assert _item(options, "legacy:service")["reason"] == "Credential class is not allowed"


@pytest.mark.parametrize(
    "provider",
    ["get_authz_scope_declarations", "get_scope_definitions"],
)
def test_scope_provider_inherited_from_intermediate_class(monkeypatch, provider):
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager

    declarations = [{
        "name": f"inherited:{provider}",
        "label": "Inherited",
        "source": "inherited",
        "risk": "read",
        "credential_classes": ["user_key"],
    }]

    class Provider(FastINKPlugin):
        def get_name(self):
            return "provider"
        def get_version(self):
            return "1"

    setattr(Provider, provider, lambda self: declarations)

    class ConcretePlugin(Provider):
        pass

    monkeypatch.setattr(plugin_manager, "loaded_plugins", [ConcretePlugin()])
    assert any(s.name == f"inherited:{provider}" for s in get_scope_definitions())


def test_scope_definitions_cache_is_reused_and_explicitly_invalidated(monkeypatch):
    from fastink.common.plugin_interface import plugin_manager
    from fastink.auth.scope_registry import clear_scope_definitions_cache

    calls = []
    monkeypatch.setattr(
        plugin_manager,
        "discover_authz_scope_declarations",
        lambda: calls.append(None) or [],
    )
    first = get_scope_definitions()
    assert get_scope_definitions() is first
    assert len(calls) == 1

    clear_scope_definitions_cache()
    assert get_scope_definitions() is not first
    assert len(calls) == 2


@pytest.mark.parametrize(
    "provider",
    ["get_authz_scope_declarations", "get_scope_definitions"],
)
def test_inherited_scope_provider_still_rejects_core_conflicts(monkeypatch, provider):
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager

    class Provider(FastINKPlugin):
        def get_name(self):
            return "provider"
        def get_version(self):
            return "1"

    setattr(Provider, provider, lambda self: [
        ScopeDefinition("jobs:read", "Conflict", "plugin", "read")
    ])

    class ConcretePlugin(Provider):
        pass

    monkeypatch.setattr(plugin_manager, "loaded_plugins", [ConcretePlugin()])
    with pytest.raises(ValueError, match="Duplicate scope"):
        get_scope_definitions()


@pytest.mark.anyio
async def test_sync_discovery_and_grant_checks_run_off_event_loop(monkeypatch):
    from fastink.common.plugin_interface import plugin_manager

    loop_thread = threading.get_ident()
    worker_threads = []

    class Plugin:
        def get_scope_definitions(self):
            worker_threads.append(threading.get_ident())
            return [ScopeDefinition(
                "plugin:checked", "Checked", "test", "read",
                permission="test:grant",
            )]

    def check_grant(username, permission_name):
        worker_threads.append(threading.get_ident())
        return True

    monkeypatch.setattr(plugin_manager, "loaded_plugins", [Plugin()])
    monkeypatch.setattr(scope_options.permission, "check_user_permission", check_grant)
    result = await get_key_options(_principal("alice"))
    assert _item(result, "plugin:checked")["selectable"]
    assert len(worker_threads) == 2
    assert all(thread_id != loop_thread for thread_id in worker_threads)


def test_key_options_memoize_grant_policy_permission_pairs(monkeypatch):
    import sys
    from types import ModuleType

    definitions = [
        ScopeDefinition("bes:first", "First", "test", "read",
                        grant_policy="bes_user"),
        ScopeDefinition("bes:second", "Second", "test", "read",
                        grant_policy="bes_user"),
        ScopeDefinition("bes:admin", "Admin", "test", "write",
                        grant_policy="bes_admin"),
    ]
    calls = []
    auth = ModuleType("ihep_plugin.bes.auth")
    auth.is_bes_user = lambda *_args, **_kwargs: calls.append("bes_user") or True
    auth.is_bes_admin = lambda *_args, **_kwargs: calls.append("bes_admin") or True
    monkeypatch.setitem(sys.modules, "ihep_plugin.bes.auth", auth)
    monkeypatch.setattr(scope_options, "get_scope_definitions", lambda: definitions)

    options = scope_options._build_key_options(_principal("alice"), None)
    assert all(item["selectable"] for item in options["scopes"])
    assert calls == ["bes_user", "bes_admin"]


def test_installed_unconfigured_entry_point_is_discovered_but_blocked(monkeypatch):
    import importlib.metadata
    from fastink.common import config
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager

    class Plugin(FastINKPlugin):
        def get_name(self):
            return "entry-point-plugin"
        def get_version(self):
            return "1"
        def get_authz_scope_declarations(self):
            return [{"name": "entry:read", "source": "entry", "label": "Read",
                     "risk": "read", "enabled": True,
                     "credential_classes": ["user_key"]}]

    class EntryPoint:
        name = "entry-point-plugin"
        def load(self):
            return Plugin

    class EntryPoints(list):
        def select(self, **kwargs):
            assert kwargs == {"group": "fastink.plugins"}
            return self

    monkeypatch.setattr(config, "get_config", lambda *a, **k: "")
    monkeypatch.setattr(importlib.metadata, "entry_points", lambda: EntryPoints([EntryPoint()]))
    monkeypatch.setattr(plugin_manager, "loaded_plugins", [])
    monkeypatch.setattr(plugin_manager, "active_plugin_packages", set())
    monkeypatch.setattr(plugin_manager, "failed_plugin_packages", {})
    definition = next(
        scope for scope in get_scope_definitions() if scope.name == "entry:read"
    )
    assert not definition.enabled
    assert definition.reason == "Plugin activation failed or is not configured"


def test_configured_plugin_initialization_failure_is_blocked(monkeypatch):
    import sys
    from types import ModuleType
    from fastink.common import config
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager

    package_name = "authz_failing_plugin"

    class Plugin(FastINKPlugin):
        def get_name(self):
            return package_name
        def get_version(self):
            return "1"
        def get_authz_scope_declarations(self):
            return [{"name": "failing:read", "source": "failing", "label": "Read",
                     "risk": "read", "enabled": True,
                     "credential_classes": ["user_key"]}]
        def initialize(self):
            raise RuntimeError("activation failure")

    module = ModuleType(package_name)
    module.Plugin = Plugin
    monkeypatch.setitem(sys.modules, package_name, module)
    monkeypatch.setattr(
        config, "get_config",
        lambda section=None, option=None, fallback=None, **kwargs:
        package_name if section == "unified_plugins" else fallback,
    )
    monkeypatch.setattr(plugin_manager, "loaded_plugins", [])
    monkeypatch.setattr(plugin_manager, "active_plugin_packages", set())
    monkeypatch.setattr(plugin_manager, "failed_plugin_packages", {})
    monkeypatch.setattr(plugin_manager, "load_plugin_from_package",
                        lambda _name: Plugin())
    plugin_manager.load_plugins_from_config()
    definition = next(
        scope for scope in get_scope_definitions() if scope.name == "failing:read"
    )
    assert not definition.enabled
    assert definition.reason == "Plugin activation failed or is not configured"


def test_disabled_plugin_declaration_is_discovered_without_initialization(monkeypatch, db_user):
    from fastink.common import config
    from fastink.common.plugin_interface import FastINKPlugin, plugin_manager
    import sys
    from types import ModuleType

    class Plugin(FastINKPlugin):
        initialized = False
        def get_name(self):
            return "test-plugin"
        def get_version(self):
            return "1"
        def get_authz_scope_declarations(self):
            return [{"name": "plugin:read", "owner_component": "example",
                     "description": "Read plugin data", "risk": "read",
                     "enabled": False, "reason": "Plugin is disabled",
                     "allowed_credentials": "user_key"}]
        def initialize(self):
            self.initialized = True
            raise AssertionError("discovery must not initialize plugins")

    plugin = Plugin()
    module = ModuleType("authz_test_plugin")
    module.Plugin = Plugin
    monkeypatch.setitem(sys.modules, "authz_test_plugin", module)
    monkeypatch.setattr(config, "get_config", lambda *a, **k: "authz_test_plugin")
    monkeypatch.setattr(plugin_manager, "active_plugin_packages", {"authz_test_plugin"})
    definitions = get_scope_definitions()
    assert not plugin.initialized
    assert next(s for s in definitions if s.name == "plugin:read").enabled is False
    result = asyncio.run(get_key_options(_principal(db_user)))
    assert _item(result, "plugin:read")["reason"] == "Plugin is disabled"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "selectable", "reason"),
    [
        ({"account_valid": False, "password_valid": True}, False, "Account is not active"),
        ({"account_valid": "yes", "password_valid": True}, False, "Account status could not be verified"),
        ({"account_valid": True, "password_valid": None}, False, "Account status could not be verified"),
    ],
)
async def test_session_options_fail_closed_on_invalid_or_malformed_account_status(
    db_user, monkeypatch, status, selectable, reason
):
    async def status_check(_username):
        return status
    monkeypatch.setattr(scope_options, "read_account_status_bounded", status_check)
    result = await get_key_options(_principal(db_user))
    assert _item(result, "files:read")["selectable"] is selectable
    assert _item(result, "files:read")["reason"] == reason


@pytest.mark.anyio
async def test_session_status_outage_blocks_even_group_granted_bes_scope(
    db_user, monkeypatch
):
    async def unavailable(_username):
        raise scope_options.AccountStatusUnavailable("unavailable")
    monkeypatch.setattr(scope_options, "read_account_status_bounded", unavailable)
    result = await get_key_options(_principal(db_user))
    assert not _item(result, "files:read")["selectable"]
    assert _item(result, "files:read")["reason"] == "Account status could not be verified"


def test_actual_bearer_middleware_and_route_use_authenticated_principal(db_user, monkeypatch):
    from fastink.routers.v3 import middleware

    async def valid_session(_token):
        return _principal(db_user)

    app = FastAPI()
    app.add_middleware(middleware.BearerAuthMiddleware)
    app.include_router(router, prefix="/api/v3")
    monkeypatch.setattr(middleware, "validate_session", valid_session)
    async def account_status(username):
        return {
            "account_valid": username == db_user,
            "password_valid": True,
        }
    monkeypatch.setattr(scope_options, "read_account_status_bounded", account_status)
    response = TestClient(app).get("/api/v3/authz/key-options?username=another",
                                   headers={"Authorization": "Bearer session-token"})
    assert response.status_code == 200
    assert _item(response.json(), "files:read")["selectable"]

    async def other_session(_token):
        return _principal("another")
    monkeypatch.setattr(middleware, "validate_session", other_session)
    response = TestClient(app).get("/api/v3/authz/key-options",
                                   headers={"Authorization": "Bearer session-token"})
    assert not _item(response.json(), "files:read")["selectable"]


def test_key_options_route_requires_validated_principal():
    app = FastAPI()
    app.include_router(router, prefix="/api/v3")
    response = TestClient(app).get("/api/v3/authz/key-options")
    assert response.status_code == 401


def test_service_key_options_are_blocked_for_user_resources():
    result = asyncio.run(get_key_options(_principal("service", "service_key")))
    assert result["templates"][0]["name"] == "basic_readonly"
    assert result["scopes"]
    assert all(not item["selectable"] for item in result["scopes"])
    assert all("Service credentials" in item["reason"] for item in result["scopes"])
