import pytest
from fastapi import HTTPException
from starlette.requests import Request

from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope


def test_user_key_issuance_uses_registry_self_issue_boundary(monkeypatch):
    from fastink.auth import common, scope_options
    from fastink.auth.scope_registry import get_scope_definitions

    from fastink.auth.scope_templates import validate_scope_choices

    monkeypatch.setattr(common, "lock_scope_permissions", lambda *_a, **_k: None)
    monkeypatch.setattr(scope_options, "_has_scope_grant", lambda *_a, **_k: True)
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    eligible = sorted(
        scope.name for scope in definitions.values()
        if scope.enabled and scope.self_issue and "user_key" in scope.credential_classes
    )
    assert eligible
    validate_scope_choices("alice", eligible, object())
    for name in ("admin", "jobs:connect", "service:openclaw"):
        with pytest.raises(ValueError, match="not currently available"):
            validate_scope_choices("alice", [name], object())


def test_issuance_memoizes_repeated_scope_grant(monkeypatch):
    import sys
    from types import ModuleType

    from fastink.auth import scope_options, scope_templates
    from fastink.auth.scope_registry import ScopeDefinition

    definitions = [
        ScopeDefinition("bes:first", "First", "test", "read",
                        grant_policy="bes_user"),
        ScopeDefinition("bes:second", "Second", "test", "read",
                        grant_policy="bes_user"),
    ]
    calls = []
    auth = ModuleType("ihep_plugin.bes.auth")
    auth.is_bes_user = lambda *_args, **_kwargs: calls.append(1) or True
    monkeypatch.setitem(sys.modules, "ihep_plugin.bes.auth", auth)
    monkeypatch.setattr(scope_options, "get_scope_definitions", lambda: definitions)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", lambda: definitions)
    from fastink.auth import common
    monkeypatch.setattr(common, "lock_scope_permissions", lambda *_a, **_k: None)
    import fastink.database.sqla.session as sqla_session
    monkeypatch.setattr(sqla_session, "check_deadline", lambda *_a: None)
    monkeypatch.setattr(sqla_session, "set_lock_wait_for_deadline", lambda *_a: None)

    scope_templates.validate_scope_choices(
        "alice", ["bes:first", "bes:second"], object()
    )
    assert calls == [1]


def test_principal_rejects_unknown_credential_class_at_construction():
    with pytest.raises(ValueError, match="invalid credential class"):
        Principal(username="alice", issuer="test", subject="alice",
                  credential_class="bogus", scopes=["jobs:read"],
        )
    with pytest.raises(TypeError, match="credential_class"):
        Principal(username="alice", issuer="test", subject="alice")
