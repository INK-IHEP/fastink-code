"""Public issuance and owner-only self-service API key routes."""
import hashlib
import threading
import uuid
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import Request
from sqlalchemy import event, select
from sqlalchemy.orm import Session as SQLSession

from fastink.auth import common, local_login, ratelimit, scope_registry, user_apikey
from fastink.auth.principal import Principal
from fastink.database.sqla import models
from fastink.database.sqla.session import get_engine, get_session
from fastink.routers.v3 import apikeys as apikeys_router
from fastink.routers.v3 import auth as auth_router
from fastink.routers.v3.middleware import BearerAuthMiddleware, SmallBodyLimitMiddleware


@pytest.fixture
def api_user():
    username = f"issuance_{uuid.uuid4().hex}"
    common.add_user(username)
    row = common.get_user(username=username)
    user = {"id": str(row["id"]), "username": row["username"], "uid": row["uid"]}
    try:
        yield user
    finally:
        common.delete_user_cascade(user["id"])


@pytest.fixture
def client(monkeypatch, api_user):
    events = []

    class PasswordBackend:
        def validate_user(self, username, password):
            events.append(("password", username))
            if password == "backend-down":
                raise RuntimeError("backend unavailable")
            return password == "correct"

    monkeypatch.setattr(auth_router, "get_config",
                        lambda section, key=None, fallback=None, **_kw:
                        "password" if (section, key) == ("auth", "type") else fallback)
    monkeypatch.setattr(auth_router, "get_auth_backend",
                        lambda _name: PasswordBackend())
    monkeypatch.setattr(auth_router.ratelimit, "client_ip", lambda _request: "198.51.100.1")
    monkeypatch.setattr(auth_router.ratelimit, "reserve",
                        lambda ip, username: events.append(("reserve", username)) or None)
    def succeeded(ip, username):
        assert common.count_active_user_api_keys(api_user["id"]) > 0
        events.append(("succeed", username))
    monkeypatch.setattr(auth_router.ratelimit, "succeed", succeeded)
    monkeypatch.setattr(auth_router.ratelimit, "refund",
                        lambda ip, username: events.append(("refund", username)))
    monkeypatch.setattr(local_login, "read_account_status_bounded",
                        lambda _username: _account_status(True, True))
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _username: _account_status(True, True))
    app = FastAPI()
    app.add_middleware(SmallBodyLimitMiddleware, path="/api/v3/auth/apikey")
    app.add_middleware(
        BearerAuthMiddleware, public_paths=["/api/v3/auth/apikey"]
    )
    app.include_router(auth_router.router, prefix="/api/v3")
    app.include_router(apikeys_router.router, prefix="/api/v3")
    return TestClient(app), events, api_user


async def _account_status(account_valid, password_valid):
    return {"account_valid": account_valid, "password_valid": password_valid}


def _issue(client, user, **overrides):
    body = {
        "username": user["username"], "password": "correct", "name": "created",
        "scopes": ["jobs:read"], "expires_in_days": 30,
    }
    body.update(overrides)
    return client.post("/api/v3/auth/apikey", json=body)


def _configure_web_issue(monkeypatch, csrf_header="X-FastINK-CSRF"):
    values = {
        ("auth", "type"): "password",
        ("auth", "origin_allowlist"): ["https://app.example"],
        ("auth", "csrf_header"): csrf_header,
    }
    monkeypatch.setattr(
        auth_router,
        "get_config",
        lambda section, key=None, fallback=None, **_kwargs:
            values.get((section, key), fallback),
    )


def _lookup_key(record):
    scoped = get_session()
    session = scoped()
    try:
        return session.query(models.ApiKeys).filter_by(id=record["id"]).one()
    finally:
        scoped.remove()


def test_public_issue_persists_canonical_key_and_authenticates(client, monkeypatch):
    http, events, user = client
    session_calls = []
    monkeypatch.setattr(auth_router, "create_session",
                        lambda *_args, **_kwargs: session_calls.append(True))
    response = _issue(http, user)
    assert response.status_code == 201
    assert response.headers["cache-control"] == "no-store"
    payload = response.json()
    token = payload["api_key"]
    assert token.startswith("ink_user_")
    assert payload["name"] == "created"
    assert payload["scopes"] == ["jobs:read"]
    assert "digest" not in payload and token not in repr(payload.get("api_keys"))
    persisted = _lookup_key(payload)
    assert persisted.digest == hashlib.sha256(token.encode()).hexdigest()
    assert persisted.digest != token
    assert str(persisted.user_id) == user["id"]
    assert persisted.created_at and persisted.expires_at
    assert ("succeed", user["username"]) in events
    assert session_calls == []

    authenticated = http.get("/api/v3/apikeys/self",
                             headers={"Authorization": f"Bearer {token}"})
    assert authenticated.status_code == 200
    assert len(authenticated.json()["api_keys"]) == 1
    assert token not in authenticated.text and persisted.digest not in authenticated.text


@pytest.mark.parametrize(
    "headers",
    [
        {"X-FastINK-Client": "web", "X-FastINK-CSRF": "1"},
        {
            "X-FastINK-Client": "web",
            "Origin": "https://evil.example",
            "X-FastINK-CSRF": "1",
        },
    ],
)
def test_web_issue_rejects_missing_or_disallowed_origin_without_side_effects(
    client, monkeypatch, headers
):
    http, events, user = client
    _configure_web_issue(monkeypatch)
    create_calls = []
    create_key = auth_router.auth_common.create_user_api_key

    def track_create(*args, **kwargs):
        create_calls.append(True)
        return create_key(*args, **kwargs)

    monkeypatch.setattr(auth_router.auth_common, "create_user_api_key", track_create)
    response = http.post(
        "/api/v3/auth/apikey",
        headers=headers,
        json={
            "username": user["username"], "password": "correct",
            "name": "web-rejected", "scopes": ["jobs:read"],
        },
    )

    assert response.status_code == 403
    assert events == []
    assert create_calls == []
    assert common.list_user_api_keys(user["id"]) == []


def test_web_issue_requires_csrf_and_valid_web_issue_keeps_plaintext_no_store(
    client, monkeypatch
):
    http, events, user = client
    _configure_web_issue(monkeypatch)
    body = {
        "username": user["username"], "password": "correct",
        "name": "web-issued", "scopes": ["jobs:read"],
    }
    prefix = {"X-FastINK-Client": "web", "Origin": "https://app.example"}
    rejected = http.post("/api/v3/auth/apikey", headers=prefix, json=body)
    assert rejected.status_code == 403
    assert events == []
    assert common.list_user_api_keys(user["id"]) == []

    accepted = http.post(
        "/api/v3/auth/apikey",
        headers={**prefix, "X-FastINK-CSRF": "1"},
        json=body,
    )
    assert accepted.status_code == 201
    assert accepted.headers["cache-control"] == "no-store"
    assert accepted.json()["api_key"].startswith("ink_user_")
    assert ("password", user["username"]) in events


def test_web_issue_uses_configured_csrf_header(client, monkeypatch):
    http, events, user = client
    _configure_web_issue(monkeypatch, csrf_header="X-Custom-CSRF")
    body = {
        "username": user["username"], "password": "correct",
        "name": "custom-csrf", "scopes": ["jobs:read"],
    }
    prefix = {"X-FastINK-Client": "web", "Origin": "https://app.example"}

    rejected = http.post(
        "/api/v3/auth/apikey",
        headers={**prefix, "X-FastINK-CSRF": "1"},
        json=body,
    )
    assert rejected.status_code == 403
    assert events == []
    assert common.list_user_api_keys(user["id"]) == []

    accepted = http.post(
        "/api/v3/auth/apikey",
        headers={**prefix, "X-Custom-CSRF": "1"},
        json=body,
    )
    assert accepted.status_code == 201
    assert ("password", user["username"]) in events


@pytest.mark.parametrize(
    "headers",
    [
        {"Origin": "https://evil.example", "X-FastINK-CSRF": "1"},
        {"Origin": "https://app.example"},
    ],
)
def test_origin_without_web_marker_requires_allowed_origin_and_csrf(
    client, monkeypatch, headers
):
    http, events, user = client
    _configure_web_issue(monkeypatch)
    create_calls = []
    create_key = auth_router.auth_common.create_user_api_key

    def track_create(*args, **kwargs):
        create_calls.append(True)
        return create_key(*args, **kwargs)

    monkeypatch.setattr(auth_router.auth_common, "create_user_api_key", track_create)
    response = http.post(
        "/api/v3/auth/apikey",
        headers=headers,
        json={
            "username": user["username"], "password": "correct",
            "name": "origin-rejected", "scopes": ["jobs:read"],
        },
    )

    assert response.status_code == 403
    assert events == []
    assert create_calls == []
    assert common.list_user_api_keys(user["id"]) == []


def test_origin_without_web_marker_with_csrf_can_issue_key(client, monkeypatch):
    http, events, user = client
    _configure_web_issue(monkeypatch)
    response = http.post(
        "/api/v3/auth/apikey",
        headers={"Origin": "https://app.example", "X-FastINK-CSRF": "1"},
        json={
            "username": user["username"], "password": "correct",
            "name": "origin-issued", "scopes": ["jobs:read"],
        },
    )

    assert response.status_code == 201
    assert response.headers["cache-control"] == "no-store"
    assert ("password", user["username"]) in events


def test_unmarked_cli_issue_needs_no_origin_or_csrf(client):
    http, _, user = client
    response = _issue(http, user, name="cli-no-origin", scopes=["jobs:read"])
    assert response.status_code == 201
    assert response.headers["cache-control"] == "no-store"


def test_omitted_scopes_issues_versioned_readonly_template(client):
    http, _, user = client
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "default-template", "expires_in_days": 30,
    })
    assert response.status_code == 201
    payload = response.json()
    assert payload["scopes"] == ["jobs:read", "files:read", "monitoring:read"]
    assert payload["template"] == {"name": "basic_readonly", "version": 1}
    persisted = _lookup_key(payload)
    assert persisted.scope_template == "basic_readonly"
    assert persisted.scope_template_version == 1


def test_explicit_template_requires_and_persists_matching_version(client):
    http, _, user = client
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "versioned-template", "template": "basic_readonly",
        "template_version": 1,
        "template_scopes": ["jobs:read", "files:read", "monitoring:read"],
    })
    assert response.status_code == 201
    assert response.json()["template"] == {
        "name": "basic_readonly", "version": 1,
    }
    persisted = _lookup_key(response.json())
    assert persisted.scope_template == "basic_readonly"
    assert persisted.scope_template_version == 1


def test_slow_scope_template_times_out_and_refunds(client, monkeypatch):
    http, events, user = client
    monkeypatch.setattr(auth_router, "USER_API_KEY_ISSUE_TIMEOUT", 0.03)
    from fastink.auth import scope_templates

    def slow_template(*_args, **_kwargs):
        import time
        time.sleep(0.2)
        raise AssertionError("timed-out template worker should be abandoned")

    monkeypatch.setattr(scope_templates, "apply_scope_template", slow_template)
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "slow-template", "template": "basic_readonly",
        "template_version": 1,
        "template_scopes": ["jobs:read", "files:read", "monitoring:read"],
    })

    assert response.status_code == 503
    assert events[-1] == ("refund", user["username"])
    assert common.list_user_api_keys(user["id"]) == []


@pytest.mark.parametrize(
    "extra",
    [
        {"template": "basic_readonly"},
        {"template_version": 1},
        {"template": "basic_readonly", "template_version": 1},
        {"template_scopes": ["jobs:read"]},
        {"accept_template_subset": True},
        {"template": "basic_readonly", "template_version": 1.5},
    ],
)
def test_invalid_explicit_template_metadata_does_not_create_key(client, extra):
    http, events, user = client
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "invalid-template", **extra,
    })
    assert response.status_code in {400, 409, 422}
    assert events == []
    assert common.list_user_api_keys(user["id"]) == []


def test_unknown_explicit_template_does_not_create_key(client):
    http, events, user = client
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "unknown-template", "template": "not-a-template",
        "template_version": 1, "template_scopes": ["jobs:read"],
    })
    assert response.status_code == 409
    assert events[-1] == ("refund", user["username"])
    assert ("succeed", user["username"]) not in events
    assert common.list_user_api_keys(user["id"]) == []


def test_duplicate_template_scopes_are_rejected_before_verification(client):
    http, events, user = client
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "duplicate-template-scope", "template": "basic_readonly",
        "template_version": 1, "template_scopes": ["jobs:read", "jobs:read"],
    })
    assert response.status_code == 422
    assert events == []
    assert common.list_user_api_keys(user["id"]) == []


@pytest.mark.parametrize(
    "expected_scopes,available_scopes,name",
    [
        (["jobs:read"], ["jobs:read", "files:read", "monitoring:read"], "expanded"),
        ([], ["jobs:read", "files:read", "monitoring:read"], "empty-expanded"),
        (
            ["jobs:read", "files:read", "monitoring:read"],
            ["jobs:read"], "lost",
        ),
    ],
)
def test_changed_template_availability_requires_review_and_resubmit(
    client, monkeypatch, expected_scopes, available_scopes, name
):
    from fastink.auth import scope_templates

    http, events, user = client
    monkeypatch.setattr(
        scope_templates,
        "_build_key_options",
        lambda *_args: {"scopes": [
            {"name": scope, "selectable": scope in available_scopes}
            for scope in ("jobs:read", "files:read", "monitoring:read")
        ]},
    )
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": f"changed-template-{name}", "template": "basic_readonly",
        "template_version": 1, "template_scopes": expected_scopes,
        "accept_template_subset": True,
    })
    assert response.status_code == 409
    assert ("succeed", user["username"]) not in events
    assert events[-1] == ("refund", user["username"])
    assert common.list_user_api_keys(user["id"]) == []


def test_exact_partial_template_consent_succeeds(client, monkeypatch):
    from fastink.auth import scope_templates

    http, _, user = client
    monkeypatch.setattr(
        scope_templates,
        "_build_key_options",
        lambda *_args: {"scopes": [
            {"name": scope, "selectable": scope == "jobs:read"}
            for scope in ("jobs:read", "files:read", "monitoring:read")
        ]},
    )
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "exact-partial-template", "template": "basic_readonly",
        "template_version": 1, "template_scopes": ["jobs:read"],
        "accept_template_subset": True,
    })
    assert response.status_code == 201
    assert response.json()["scopes"] == ["jobs:read"]
    assert response.json()["template"] == {
        "name": "basic_readonly", "version": 1,
    }
    persisted = _lookup_key(response.json())
    assert persisted.scopes == ["jobs:read"]
    assert persisted.scope_template == "basic_readonly"
    assert persisted.scope_template_version == 1


def test_empty_template_consent_only_succeeds_when_current_subset_is_empty(
    client, monkeypatch
):
    from fastink.auth import scope_templates

    http, _, user = client
    monkeypatch.setattr(
        scope_templates,
        "_build_key_options",
        lambda *_args: {"scopes": [
            {"name": scope, "selectable": False}
            for scope in ("jobs:read", "files:read", "monitoring:read")
        ]},
    )
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "empty-template-consent", "template": "basic_readonly",
        "template_version": 1, "template_scopes": [],
        "accept_template_subset": True,
    })
    assert response.status_code == 201
    assert response.json()["scopes"] == []


def test_explicit_custom_scopes_do_not_require_template_consent(client):
    http, _, user = client
    response = _issue(
        http, user, name="custom-scopes-no-template",
        scopes=["jobs:read", "files:read"],
    )
    assert response.status_code == 201
    assert response.json()["scopes"] == ["jobs:read", "files:read"]
    assert response.json()["template"] is None


def test_stale_template_version_does_not_apply_updated_scopes(client, monkeypatch):
    from fastink.auth import scope_templates

    http, events, user = client
    monkeypatch.setattr(
        scope_templates,
        "TEMPLATES",
        ({
            "name": "basic_readonly",
            "version": 2,
            "scopes": ["jobs:read"],
        },),
    )
    response = http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "correct",
        "name": "stale-template", "template": "basic_readonly",
        "template_version": 1,
        "template_scopes": ["jobs:read", "files:read", "monitoring:read"],
    })
    assert response.status_code == 409
    assert events[-1] == ("refund", user["username"])
    assert ("succeed", user["username"]) not in events
    assert common.list_user_api_keys(user["id"]) == []


def test_public_http_issue_and_auth_accept_eight_registered_plugin_scopes(
    client, monkeypatch
):
    from fastink.auth import scope_registry, scope_templates, user_apikey
    from fastink.auth.scope_registry import ScopeDefinition

    http, _, user = client
    names = [f"plugin:read:{i}" for i in range(8)]
    definitions = list(scope_registry.get_scope_definitions())
    definitions.extend(
        ScopeDefinition(name, name, "test-plugin", "read", grant_policy="account")
        for name in names
    )
    resolved = lambda: tuple(definitions)
    monkeypatch.setattr(auth_router, "get_scope_definitions", resolved)
    monkeypatch.setattr(scope_registry, "get_scope_definitions", resolved)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", resolved)
    monkeypatch.setattr(user_apikey, "get_scope_definitions", resolved)
    response = _issue(http, user, name="plugin-wide", scopes=names)
    assert response.status_code == 201
    payload = response.json()
    assert payload["scopes"] == names
    authenticated = http.get(
        "/api/v3/apikeys/self",
        headers={"Authorization": f"Bearer {payload['api_key']}"},
    )
    assert authenticated.status_code == 200


def test_issue_deadline_rolls_back_after_permission_lock_wait(client, monkeypatch):
    from fastink.auth import scope_registry, scope_templates
    from fastink.auth.scope_registry import ScopeDefinition

    http, _, user = client
    permission_name = f"deadline-{uuid.uuid4().hex}"
    common.add_permission(permission_name)
    permission_id = common.get_permission(permission_name)["id"]
    common.add_user_permission(user["id"], permission_id)
    scope = ScopeDefinition(
        "test:deadline:read", "Deadline read", "test", "read",
        permission=permission_name, grant_policy="permission",
    )
    definitions = lambda: tuple(
        [*scope_registry.CORE_SCOPES, scope]
    )
    monkeypatch.setattr(scope_registry, "get_scope_definitions", definitions)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", definitions)
    monkeypatch.setattr(auth_router, "get_scope_definitions", definitions)
    monkeypatch.setattr(auth_router, "USER_API_KEY_ISSUE_TIMEOUT", 0.25)

    engine = get_engine()
    holder = SQLSession(engine)
    holder.begin()
    holder.execute(
        select(models.Permissions.id)
        .where(models.Permissions.id == permission_id)
        .with_for_update()
    ).scalar_one()
    issue_threads = set()
    main_thread = threading.get_ident()
    rolled_back = threading.Event()
    committed = threading.Event()

    def before_cursor_execute(_conn, _cursor, statement, _params, _context, _many):
        normalized = " ".join(statement.lower().split())
        if (threading.get_ident() != main_thread
                and "from permissions" in normalized and "for update" in normalized):
            issue_threads.add(threading.get_ident())

    def after_rollback(_session):
        if threading.get_ident() in issue_threads:
            rolled_back.set()

    def after_commit(_session):
        if threading.get_ident() in issue_threads:
            committed.set()

    event.listen(engine, "before_cursor_execute", before_cursor_execute)
    event.listen(SQLSession, "after_rollback", after_rollback)
    event.listen(SQLSession, "after_commit", after_commit)
    try:
        response = _issue(http, user, name="deadline-key", scopes=[scope.name])
        assert response.status_code == 503
        assert "api_key" not in response.json()
        holder.rollback()
        assert rolled_back.wait(5)
        assert not committed.is_set()
        assert all(key["name"] != "deadline-key" for key in common.list_user_api_keys(user["id"]))
    finally:
        holder.close()
        event.remove(engine, "before_cursor_execute", before_cursor_execute)
        event.remove(SQLSession, "after_rollback", after_rollback)
        event.remove(SQLSession, "after_commit", after_commit)


def test_issuance_auth_failures_and_rate_limit_ordering(client, monkeypatch):
    http, events, user = client
    assert _issue(http, user, password="wrong").status_code == 401
    assert not common.list_user_api_keys(user["id"])
    assert events[-1] == ("password", user["username"])
    assert not any(event[0] == "succeed" for event in events)

    monkeypatch.setattr(local_login, "read_account_status_bounded",
                        lambda _username: _account_status(False, True))
    assert _issue(http, user, name="account-invalid").status_code == 401
    assert not common.list_user_api_keys(user["id"])

    before = len([event for event in events if event[0] == "password"])
    monkeypatch.setattr(auth_router.ratelimit, "reserve",
                        lambda *_args: (_ for _ in ()).throw(RuntimeError("redis down")))
    assert _issue(http, user, name="rate-down").status_code == 503
    assert len([event for event in events if event[0] == "password"]) == before
    assert not common.list_user_api_keys(user["id"])


def test_backend_outage_refunds_but_bad_password_does_not(client, monkeypatch):
    http, events, user = client
    assert _issue(http, user, name="backend", password="backend-down").status_code == 503
    assert events[-1] == ("refund", user["username"])
    assert not common.list_user_api_keys(user["id"])

    monkeypatch.setattr(local_login, "read_account_status_bounded",
                        lambda _username: _account_status(True, False))
    assert _issue(http, user, name="password-expired").status_code == 401
    assert not common.list_user_api_keys(user["id"])


def test_user_provisioning_lookup_failure_is_503_and_refunded(client, monkeypatch):
    http, events, user = client
    monkeypatch.setattr(local_login.user_mod, "get_user",
                        lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("database down")))
    response = _issue(http, user, name="provisioning")
    assert response.status_code == 503
    assert events[-1] == ("refund", user["username"])
    assert not common.list_user_api_keys(user["id"])


def test_stalled_user_lookup_times_out_refunds_and_creates_no_key(client, monkeypatch):
    http, events, user = client
    release = threading.Event()
    finished = threading.Event()
    started = threading.Event()
    original = local_login.user_mod.get_user

    def stalled_lookup(**kwargs):
        started.set()
        try:
            release.wait(timeout=2)
            return original(**kwargs)
        finally:
            finished.set()

    monkeypatch.setattr(local_login, "DB_LOOKUP_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(local_login.user_mod, "get_user", stalled_lookup)
    try:
        response = _issue(http, user, name="stalled-lookup")
    finally:
        release.set()
        assert finished.wait(timeout=2)
    assert started.is_set()
    assert response.status_code == 503
    assert events[-1] == ("refund", user["username"])
    assert not common.list_user_api_keys(user["id"])


def test_stalled_real_krb5_provisioning_times_out_and_refunds(client, monkeypatch):
    http, events, user = client
    from fastink.auth.backends import krb5

    release = threading.Event()
    finished = threading.Event()
    persistence_complete = threading.Event()
    started = threading.Event()
    persisted = []

    def stalled_provisioning(_username):
        started.set()
        try:
            release.wait(timeout=2)
        finally:
            finished.set()

    monkeypatch.setattr(auth_router, "get_config",
                        lambda section, key=None, fallback=None, **_kw:
                        "krb5" if (section, key) == ("auth", "type") else fallback)
    monkeypatch.setattr(auth_router, "get_auth_backend",
                        lambda _name: krb5.Krb5Backend())
    monkeypatch.setattr(local_login, "KRB5_BACKEND_TIMEOUT", 0.05, raising=False)
    monkeypatch.setattr(krb5, "_generate_tgt", lambda *_args: True)
    monkeypatch.setattr(krb5, "ccachefile_to_token", lambda _path: "mock-ccache")
    monkeypatch.setattr(krb5, "_ensure_user_provisioned", stalled_provisioning)
    def persist_token(username, token):
        persisted.append((username, token))
        persistence_complete.set()

    monkeypatch.setattr(krb5, "_persist_ccache_token", persist_token)
    try:
        response = _issue(http, user, name="krb5-stalled")
    finally:
        release.set()
        assert finished.wait(timeout=2)
        assert persistence_complete.wait(timeout=2)
    assert started.is_set()
    assert response.status_code == 503
    assert events[-1] == ("refund", user["username"])
    assert persisted == [(user["username"], "mock-ccache")]
    assert not common.list_user_api_keys(user["id"])


def test_rate_limit_reset_failure_does_not_lose_committed_plaintext(client, monkeypatch):
    http, events, user = client
    monkeypatch.setattr(auth_router.ratelimit, "succeed",
                        lambda *_args: (_ for _ in ()).throw(RuntimeError("redis down")))
    response = _issue(http, user, name="succeed-outage")
    assert response.status_code == 201
    assert response.json()["api_key"].startswith("ink_user_")
    assert events[-1] == ("refund", user["username"])


def test_bearer_credential_does_not_substitute_for_password(client):
    http, _, user = client
    response = http.post(
        "/api/v3/auth/apikey",
        headers={"Authorization": "Bearer an-existing-session"},
        json={"username": user["username"], "name": "missing-password"},
    )
    assert response.status_code == 422
    assert not common.list_user_api_keys(user["id"])


@pytest.mark.asyncio
async def test_chunked_issue_body_is_rejected():
    middleware = SmallBodyLimitMiddleware(lambda _request: None,
                                          path="/api/v3/auth/apikey")
    request = Request({
        "type": "http", "method": "POST", "path": "/api/v3/auth/apikey",
        "headers": [], "query_string": b"", "server": ("test", 80),
        "scheme": "http", "client": ("127.0.0.1", 1), "root_path": "",
    })
    response = await middleware.dispatch(request, lambda _request: None)
    assert response.status_code == 411


def test_self_management_owner_only_and_non_user_credentials(client, monkeypatch):
    http, _, owner = client
    issued = _issue(http, owner, name="owned").json()
    other_name = f"issuance_{uuid.uuid4().hex}"
    common.add_user(other_name)
    other = common.get_user(username=other_name)
    try:
        other_user = {"id": str(other["id"]), "username": other_name, "uid": other["uid"]}
        other_token, other_record = common.create_user_api_key(
            other_user["id"], other_user["username"], other_user["uid"],
            "other", ["jobs:read"], datetime.utcnow() + timedelta(days=1),
        )
        headers = {"Authorization": f"Bearer {issued['api_key']}"}
        listed = http.get("/api/v3/apikeys/self", headers=headers)
        assert listed.status_code == 200
        assert [item["name"] for item in listed.json()["api_keys"]] == ["owned"]
        assert "digest" not in listed.text and other_token not in listed.text
        assert http.delete(f"/api/v3/apikeys/self/{other_record['id']}",
                           headers=headers).status_code == 404
        assert http.delete(f"/api/v3/apikeys/self/{issued['id']}",
                           headers=headers).status_code == 204
        second_token, _ = common.create_user_api_key(
            owner["id"], owner["username"], owner["uid"], "still-live",
            ["jobs:read"], datetime.utcnow() + timedelta(days=1),
        )
        assert http.delete(
            f"/api/v3/apikeys/self/{issued['id']}",
            headers={"Authorization": f"Bearer {second_token}"},
        ).status_code == 404

        import fastink.routers.v3.middleware as middleware
        app = FastAPI()
        app.add_middleware(BearerAuthMiddleware, public_paths=[])
        app.include_router(apikeys_router.router, prefix="/api/v3")
        service_validation_calls = []

        async def session_principal(_token):
            if _token == "session-token":
                return Principal(username="admin", issuer="session", subject="admin",
                                 credential_class="session", scopes=["admin"])
            return None
        async def service_principal(_token):
            service_validation_calls.append(_token)
            return Principal(username="service:admin", issuer="apikey", subject="admin",
                             credential_class="service_key", scopes=["admin"])
        monkeypatch.setattr(middleware, "validate_session", session_principal)
        monkeypatch.setattr(middleware, "validate_api_key", service_principal)
        rejected = TestClient(app)
        for token in ("session-token", "ink_legacy_service"):
            assert rejected.get("/api/v3/apikeys/self",
                                headers={"Authorization": f"Bearer {token}"}).status_code == 403
            assert rejected.delete("/api/v3/apikeys/self/00000000-0000-0000-0000-000000000000",
                                   headers={"Authorization": f"Bearer {token}"}).status_code == 403
        assert service_validation_calls == ["ink_legacy_service", "ink_legacy_service"]
    finally:
        common.delete_user_cascade(str(other["id"]))


def test_self_revoke_deadline_failure_returns_503(client, monkeypatch):
    from fastink.database.sqla.session import TransactionDeadlineExceeded

    http, _, owner = client
    issued = _issue(http, owner, name="revoke-timeout").json()
    deadlines = []

    def timed_out(_user_id, _key_id, *, deadline):
        deadlines.append(deadline)
        raise TransactionDeadlineExceeded("transaction deadline exceeded")

    monkeypatch.setattr(common, "revoke_user_api_key", timed_out)
    response = http.delete(
        f"/api/v3/apikeys/self/{issued['id']}",
        headers={"Authorization": f"Bearer {issued['api_key']}"},
    )
    assert response.status_code == 503
    assert len(deadlines) == 1
    assert deadlines[0] > 0


def test_json_decode_grant_failure_is_503_without_key_row(client, monkeypatch):
    import json

    http, events, user = client

    def fail_issue(*_args, **_kwargs):
        raise json.JSONDecodeError("malformed backend response", "{", 0)

    monkeypatch.setattr(common, "create_user_api_key", fail_issue)
    response = _issue(http, user, name="grant-json-failure")
    assert response.status_code == 503
    assert common.list_user_api_keys(user["id"]) == []
    assert events[-1] == ("refund", user["username"])


@pytest.mark.parametrize("bad_scope", [
    "admin", "jobs:connect", "service:openclaw", "credentials:export", "unknown:read",
])
def test_disallowed_scopes_and_invalid_request_parameters(client, bad_scope):
    http, _, user = client
    response = _issue(http, user, scopes=[bad_scope], name="scope")
    assert response.status_code == 400
    assert not common.list_user_api_keys(user["id"])
    for body in (
        {"name": "   "}, {"name": "x" * 65}, {"expires_in_days": 0},
        {"expires_in_days": 366}, {"scopes": ["jobs:read"] * 8},
    ):
        response = _issue(http, user, **body)
        assert response.status_code in (400, 422)
    empty = _issue(http, user, name="empty-scopes", scopes=[])
    assert empty.status_code == 201
    assert empty.json()["scopes"] == []


def test_body_size_and_field_bounds(client):
    http, _, user = client
    assert http.post("/api/v3/auth/apikey", json={
        "username": user["username"], "password": "p" * 1025,
        "name": "bounded",
    }).status_code == 422
    assert http.post("/api/v3/auth/apikey", json={
        "username": "u" * 256, "password": "correct", "name": "bounded",
    }).status_code == 422
    oversized = http.post(
        "/api/v3/auth/apikey",
        content=b"x" * (64 * 1024 + 1),
        headers={"Content-Type": "application/json"},
    )
    assert oversized.status_code == 413


def test_duplicate_cap_and_insert_list_revoke_outages(client, monkeypatch, caplog):
    http, events, user = client
    first = _issue(http, user, name="duplicate")
    assert first.status_code == 201
    token = first.json()["api_key"]
    duplicate = _issue(http, user, name="duplicate")
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"] == "API key name already exists"
    digest = hashlib.sha256(token.encode()).hexdigest()
    assert token not in caplog.text
    assert digest not in caplog.text
    assert "INSERT INTO api_keys" not in caplog.text
    assert "parameters:" not in caplog.text
    assert events[-1] == ("refund", user["username"])
    owner_headers = {"Authorization": f"Bearer {first.json()['api_key']}"}
    assert http.get("/api/v3/apikeys/self", headers=owner_headers).status_code == 200

    for index in range(9):
        common.create_user_api_key(
            user["id"], user["username"], user["uid"], f"fill-{index}",
            ["jobs:read"], datetime.utcnow() + timedelta(days=1),
        )
    cap_response = _issue(http, user, name="over-cap")
    assert cap_response.status_code == 409
    assert events[-1] == ("refund", user["username"])

    definitions = scope_registry.get_scope_definitions()
    monkeypatch.setattr(user_apikey, "get_scope_definitions", lambda: tuple(
        replace(scope, enabled=False) if scope.name == "jobs:read" else scope
        for scope in definitions
    ))
    assert http.get("/api/v3/apikeys/self", headers=owner_headers).status_code == 200
    assert http.delete(
        f"/api/v3/apikeys/self/{first.json()['id']}", headers=owner_headers
    ).status_code == 204
    replacement = _issue(http, user, name="after-revocation")
    assert replacement.status_code == 201
    owner_headers = {"Authorization": f"Bearer {replacement.json()['api_key']}"}

    monkeypatch.setattr(common, "list_user_api_keys",
                        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("db down")))
    assert http.get("/api/v3/apikeys/self", headers=owner_headers).status_code == 503
    monkeypatch.setattr(common, "list_user_api_keys", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(common, "revoke_user_api_key",
                        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("db down")))
    assert http.delete(
        f"/api/v3/apikeys/self/{first.json()['id']}", headers=owner_headers
    ).status_code == 503

    monkeypatch.setattr(common, "create_user_api_key",
                        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("db down")))
    response = _issue(http, user, name="insert-outage")
    assert response.status_code == 503
    assert events[-1] == ("refund", user["username"])
