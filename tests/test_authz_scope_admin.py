"""Scope administration persistence checks against the configured MySQL database."""
import uuid
import hashlib
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Event
import time

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from fastink.auth import common
from fastink.auth.scope_admin import edit_key_scopes, get_key_scopes
from fastink.database.sqla import models
from fastink.database.sqla.session import get_session


@pytest.fixture
def active_key():
    username = f"scope_admin_{uuid.uuid4().hex}"
    common.add_user(username)
    user = common.get_user(username=username)
    try:
        common.get_permission("admin")
    except Exception:
        common.add_permission("admin")
    common.add_user_permission(user["id"], common.get_permission("admin")["id"])
    token, record = common.create_user_api_key(
        user["id"], username, user["uid"], "admin-test", ["jobs:read"],
        datetime.utcnow() + timedelta(days=2),
    )
    value = {"user_id": user["id"], "username": username,
             "key_id": record["id"], "token": token}
    try:
        yield value
    finally:
        common.delete_user_cascade(value["user_id"])


def test_edit_persists_audit_without_plaintext_or_digest(active_key, monkeypatch):
    changed = edit_key_scopes(
        active_key["key_id"], ["files:read"], [], "approved",
        active_key["username"], active_key["user_id"],
    )
    assert changed["assigned"] == ["files:read", "jobs:read"]
    assert changed["effective"] == changed["assigned"]
    assert changed["currently_available"] == changed["assigned"]
    persisted = common.get_user_api_key_by_digest(
        hashlib.sha256(active_key["token"].encode()).hexdigest()
    )
    assert persisted["scopes"] == changed["assigned"]
    from fastink.auth import user_apikey
    async def active_account(_username):
        return {"account_valid": True, "password_valid": True}
    monkeypatch.setattr(user_apikey, "read_account_status_bounded", active_account)
    authenticated = asyncio.run(user_apikey.validate_user_api_key(active_key["token"]))
    assert authenticated.scopes == changed["assigned"]
    scoped = get_session()
    session = scoped()
    try:
        audit = session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == active_key["key_id"]
        )).scalar_one()
        assert audit.actor == active_key["username"]
        assert audit.reason == "approved"
        assert audit.before_scopes == ["jobs:read"]
        assert audit.after_scopes == changed["assigned"]
        key = session.get(models.ApiKeys, active_key["key_id"])
        audit_columns = {column.name for column in models.ApiKeyScopeAudits.__table__.columns}
        assert not {"digest", "token", "plaintext"} & audit_columns
        assert key.digest not in {
            audit.actor, audit.reason, repr(audit.before_scopes),
            repr(audit.after_scopes),
        }
    finally:
        scoped.remove()
    assert get_key_scopes(active_key["key_id"], active_key["user_id"])["assigned"] == changed["assigned"]


def test_schema_preflight_and_mutation_never_hold_two_pool_connections(active_key):
    from fastink.database.sqla.session import get_engine
    from sqlalchemy import event

    engine = get_engine()
    active = set()
    peak = [0]
    def checkout(_dbapi, connection_record, _proxy):
        active.add(id(connection_record))
        peak[0] = max(peak[0], len(active))
    def checkin(_dbapi, connection_record):
        active.discard(id(connection_record))
    event.listen(engine, "checkout", checkout)
    event.listen(engine, "checkin", checkin)
    try:
        edit_key_scopes(
            active_key["key_id"], ["files:read"], [], "pool ordering",
            active_key["username"], active_key["user_id"],
        )
    finally:
        event.remove(engine, "checkout", checkout)
        event.remove(engine, "checkin", checkin)
    assert peak[0] == 1


def test_unknown_scope_and_revoked_key_are_rejected_without_audit(active_key):
    with pytest.raises(ValueError, match="unknown scope"):
        edit_key_scopes(active_key["key_id"], ["not:registered"], [], "x",
                        active_key["username"], active_key["user_id"])
    assert common.revoke_user_api_key(active_key["user_id"], active_key["key_id"])
    assert get_key_scopes(active_key["key_id"], active_key["user_id"]) is None
    assert edit_key_scopes(active_key["key_id"], [], [], "x",
                           active_key["username"], active_key["user_id"]) is None
    session = get_session()()
    try:
        assert session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == active_key["key_id"]
        )).first() is None
    finally:
        get_session().remove()


@pytest.mark.parametrize("corrupt", [{"admin": False}, ["jobs:read", "jobs:read"], [1]])
def test_corrupt_target_scopes_fail_closed_without_mutation(active_key, corrupt):
    session = get_session()()
    try:
        session.execute(update(models.ApiKeys).where(
            models.ApiKeys.id == active_key["key_id"]
        ).values(scopes=corrupt))
        session.commit()
    finally:
        get_session().remove()

    with pytest.raises(RuntimeError, match="Stored API key scopes are malformed"):
        edit_key_scopes(
            active_key["key_id"], ["files:read"], [], "corrupt scopes",
            active_key["username"], active_key["user_id"],
        )
    session = get_session()()
    try:
        key = session.get(models.ApiKeys, active_key["key_id"])
        assert key.scopes == corrupt
        assert session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == active_key["key_id"]
        )).first() is None
    finally:
        get_session().remove()


def test_corrupt_actor_key_scopes_fail_closed(active_key):
    _, target = common.create_user_api_key(
        active_key["user_id"], active_key["username"], None, "target",
        ["jobs:read"], datetime.utcnow() + timedelta(days=2),
    )
    session = get_session()()
    try:
        session.execute(update(models.ApiKeys).where(
            models.ApiKeys.id == active_key["key_id"]
        ).values(scopes={"admin": False}))
        session.commit()
    finally:
        get_session().remove()

    with pytest.raises(RuntimeError, match="Stored API key scopes are malformed"):
        edit_key_scopes(
            target["id"], ["files:read"], [], "corrupt actor scopes",
            active_key["username"], active_key["user_id"],
            actor_credential_class="user_key", actor_key_id=active_key["key_id"],
        )
    session = get_session()()
    try:
        assert session.get(models.ApiKeys, target["id"]).scopes == ["jobs:read"]
        assert session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == target["id"]
        )).first() is None
    finally:
        get_session().remove()


def test_unregistered_assigned_scope_can_be_removed(active_key, monkeypatch):
    from fastink.auth import scope_admin
    from fastink.auth.scope_registry import ScopeDefinition

    scope = ScopeDefinition(
        "plugin:stale", "Stale plugin scope", "test", "read",
    )
    original = scope_admin.get_scope_definitions
    monkeypatch.setattr(scope_admin, "get_scope_definitions",
                        lambda: (*original(), scope))
    session = get_session()()
    try:
        session.execute(update(models.ApiKeys).where(
            models.ApiKeys.id == active_key["key_id"]
        ).values(scopes=["plugin:stale"]))
        session.commit()
    finally:
        get_session().remove()
    monkeypatch.setattr(scope_admin, "get_scope_definitions", original)

    changed = edit_key_scopes(
        active_key["key_id"], [], ["plugin:stale"], "remove stale scope",
        active_key["username"], active_key["user_id"],
    )
    assert changed["assigned"] == []


def test_missing_live_grant_rejects_assignment_and_writes_no_audit(active_key, monkeypatch):
    from fastink.auth import scope_admin
    from fastink.auth.scope_registry import ScopeDefinition

    permission_name = f"scope_grant_{uuid.uuid4().hex}"
    common.add_permission(permission_name)
    definition = ScopeDefinition(
        "test:permissioned", "Permissioned test", "test", "read",
        permission=permission_name,
    )
    monkeypatch.setattr(scope_admin, "get_scope_definitions",
                        lambda: (*__import__("fastink.auth.scope_registry",
                                             fromlist=["get_scope_definitions"])
                                  .get_scope_definitions(), definition))
    with pytest.raises(ValueError, match="not currently available"):
        edit_key_scopes(active_key["key_id"], ["test:permissioned"], [],
                        "grant absent", active_key["username"], active_key["user_id"])
    session = get_session()()
    try:
        assert session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == active_key["key_id"]
        )).first() is None
    finally:
        get_session().remove()


def test_audit_insert_failure_rolls_back_scope_update(active_key):
    from fastink.database.sqla.session import get_engine

    engine = get_engine()
    trigger = f"reject_scope_audit_{uuid.uuid4().hex}"
    with engine.begin() as connection:
        connection.execute(text(
            f"CREATE TRIGGER `{trigger}` BEFORE INSERT ON api_key_scope_audits "
            "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test audit failure'"
        ))
    try:
        with pytest.raises(SQLAlchemyError):
            edit_key_scopes(
                active_key["key_id"], ["files:read"], [], "audit rollback",
                active_key["username"], active_key["user_id"],
            )
        stored = common.get_user_api_key_by_digest(
            hashlib.sha256(active_key["token"].encode()).hexdigest()
        )
        assert stored["scopes"] == ["jobs:read"]
        session = get_session()()
        try:
            assert session.execute(select(models.ApiKeyScopeAudits).where(
                models.ApiKeyScopeAudits.key_id == active_key["key_id"]
            )).first() is None
        finally:
            get_session().remove()
    finally:
        with engine.begin() as connection:
            connection.execute(text(f"DROP TRIGGER IF EXISTS `{trigger}`"))


def test_concurrent_edits_do_not_overwrite_and_revoke_serializes(active_key):
    def edit(scope):
        return edit_key_scopes(
            active_key["key_id"], [scope], [], "concurrent", active_key["username"],
            active_key["user_id"],
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(edit, "files:read"), pool.submit(edit, "monitoring:read")]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result())
            except ValueError as error:
                outcomes.append(str(error))
    successes = [value for value in outcomes if isinstance(value, dict)]
    assert len(successes) in {1, 2}
    assert all("key scopes changed" in value
               for value in outcomes if isinstance(value, str))
    after_concurrent = common.get_user_api_key_by_digest(
        hashlib.sha256(active_key["token"].encode()).hexdigest()
    )["scopes"]
    successful_scopes = set().union(
        *(set(value["assigned"]) - {"jobs:read"} for value in successes)
    )
    assert successful_scopes.issubset(set(after_concurrent))
    session = get_session()()
    try:
        audits = session.execute(select(models.ApiKeyScopeAudits).where(
            models.ApiKeyScopeAudits.key_id == active_key["key_id"]
        )).scalars().all()
        assert len(audits) == len(successes)
    finally:
        get_session().remove()
    with ThreadPoolExecutor(max_workers=2) as pool:
        edit_future = pool.submit(edit, "files:write")
        revoke_future = pool.submit(
            common.revoke_user_api_key, active_key["user_id"], active_key["key_id"]
        )
        edit_outcome = edit_future.result()
        revoked = revoke_future.result()
    assert revoked
    assert get_key_scopes(active_key["key_id"], active_key["user_id"]) is None
    assert edit_outcome is None or isinstance(edit_outcome, dict)


def test_identity_change_serializes_with_scope_edit(active_key):
    new_username = f"renamed_{uuid.uuid4().hex}"
    with ThreadPoolExecutor(max_workers=2) as pool:
        edit_future = pool.submit(
            edit_key_scopes, active_key["key_id"], ["files:read"], [],
            "identity race", active_key["username"], active_key["user_id"],
        )
        identity_future = pool.submit(
            common.update_user, active_key["user_id"], username=new_username,
        )
        try:
            edit_result = edit_future.result()
        except ValueError as error:
            edit_result = str(error)
        assert identity_future.result()
    assert isinstance(edit_result, dict) or edit_result is None or "retry" in edit_result


def test_admin_user_key_actor_is_revalidated_after_lock_wait(active_key):
    _, target = common.create_user_api_key(
        active_key["user_id"], active_key["username"], None, "target-key",
        ["jobs:read"], datetime.utcnow() + timedelta(days=2),
    )
    session = get_session()()
    try:
        session.execute(update(models.ApiKeys).where(
            models.ApiKeys.id == active_key["key_id"]
        ).values(scopes=["admin"]))
        session.commit()
    finally:
        get_session().remove()

    from fastink.database.sqla.session import get_engine
    engine = get_engine()
    waiting_for_key = Event()
    watcher = None
    def before_execute(_conn, _cursor, statement, params, _context, _many):
        if "FROM api_keys" in statement and "FOR UPDATE" in statement:
            waiting_for_key.set()
    from sqlalchemy import event
    blocker = engine.connect()
    tx = blocker.begin()
    try:
        ids = sorted([active_key["key_id"], target["id"]])
        blocker.execute(select(models.ApiKeys.id).where(
            models.ApiKeys.id.in_(ids)
        ).order_by(models.ApiKeys.id).with_for_update()).all()
        event.listen(engine, "before_cursor_execute", before_execute)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(
                edit_key_scopes, target["id"], ["files:read"], [],
                "actor key race", active_key["username"], active_key["user_id"],
                actor_credential_class="user_key",
                actor_key_id=active_key["key_id"],
            )
            assert waiting_for_key.wait(timeout=3)
            time.sleep(0.1)
            blocker.execute(update(models.ApiKeys).where(
                models.ApiKeys.id == active_key["key_id"]
            ).values(scopes=[]))
            tx.commit()
            with pytest.raises(PermissionError, match="credential"):
                future.result(timeout=3)
    finally:
        if tx.is_active:
            tx.rollback()
        blocker.close()
        event.remove(engine, "before_cursor_execute", before_execute)
    assert common.get_user_api_key_by_digest(
        hashlib.sha256(active_key["token"].encode()).hexdigest()
    )["scopes"] == []
    assert common.revoke_user_api_key(active_key["user_id"], active_key["key_id"])
    with pytest.raises(PermissionError, match="credential"):
        edit_key_scopes(
            target["id"], [], ["jobs:read"], "revoked actor",
            active_key["username"], active_key["user_id"],
            actor_credential_class="user_key", actor_key_id=active_key["key_id"],
        )


def test_registered_router_enforces_owner_boundary_on_both_methods(active_key):
    from fastink.routers.v3 import authz
    from fastink.auth.principal import Principal

    actor_name = f"scope_actor_{uuid.uuid4().hex}"
    common.add_user(actor_name)
    actor = common.get_user(username=actor_name)
    try:
        common.get_permission("admin")
    except Exception:
        common.add_permission("admin")
    permission_id = common.get_permission(permission="admin")["id"]
    common.add_user_permission(actor["id"], permission_id)
    app = FastAPI()
    app.include_router(authz.router)
    assert "/authz/keys/{key_id}/scopes" in app.openapi()["paths"]
    client = TestClient(app)
    principal = Principal(username=actor_name, user_id=actor["id"], issuer="session",
                          subject=actor_name, scopes=["admin"], credential_class="session")

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)
    try:
        principal.credential_class = "service_key"
        assert client.get(f"/authz/keys/{active_key['key_id']}/scopes").status_code == 403
        principal.credential_class = "session"
        principal.scopes = ["jobs:read"]
        assert client.get(f"/authz/keys/{active_key['key_id']}/scopes").status_code == 403
        principal.scopes = ["admin"]
        assert client.get(f"/authz/keys/{active_key['key_id']}/scopes").status_code == 404
        assert client.post(f"/authz/keys/{active_key['key_id']}/scopes",
                           json={"add": ["files:read"], "remove": [],
                                 "reason": "cross owner"}).status_code == 404
        own_token, own_record = common.create_user_api_key(
            actor["id"], actor_name, actor["uid"], "owned-key", ["jobs:read"],
            datetime.utcnow() + timedelta(days=2),
        )
        assert client.get(f"/authz/keys/{own_record['id']}/scopes").status_code == 200
        result = client.post(f"/authz/keys/{own_record['id']}/scopes",
                             json={"add": ["files:read"], "remove": [],
                                   "reason": "approved"})
        assert result.status_code == 200, result.text
        assert result.json()["assigned"] == ["files:read", "jobs:read"]
        nonadmin_name = f"scope_nonadmin_{uuid.uuid4().hex}"
        common.add_user(nonadmin_name)
        nonadmin = common.get_user(username=nonadmin_name)
        _, nonadmin_key = common.create_user_api_key(
            nonadmin["id"], nonadmin_name, nonadmin["uid"], "ordinary",
            ["jobs:read"], datetime.utcnow() + timedelta(days=2),
        )
        principal.username = nonadmin_name
        principal.user_id = nonadmin["id"]
        assert client.get(
            f"/authz/keys/{nonadmin_key['id']}/scopes"
        ).status_code == 403
        common.delete_user_cascade(nonadmin["id"])
    finally:
        common.delete_user_cascade(actor["id"])


def test_scope_grant_database_failures_map_to_503(active_key, monkeypatch):
    from sqlalchemy.exc import OperationalError
    from fastink.auth.principal import Principal
    from fastink.routers.v3 import authz

    principal = Principal(
        username=active_key["username"], user_id=active_key["user_id"],
        issuer="session", subject=active_key["username"], scopes=["admin"],
        credential_class="session",
    )
    app = FastAPI()
    app.include_router(authz.router)

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)

    def database_failure(*_args, **_kwargs):
        raise OperationalError("SELECT grant", {}, RuntimeError("database unavailable"))

    monkeypatch.setattr(authz, "get_key_scopes", database_failure)
    monkeypatch.setattr(authz, "edit_key_scopes", database_failure)
    client = TestClient(app)
    path = f"/authz/keys/{active_key['key_id']}/scopes"
    get_result = client.get(path)
    post_result = client.post(
        path, json={"add": ["files:read"], "remove": [], "reason": "DB failure"},
    )
    assert get_result.status_code == 503
    assert post_result.status_code == 503


@pytest.mark.parametrize(
    "failure",
    [
        "json_value_error", "backend_permission_error", "hook_import_error",
        "permission_names_import_error",
    ],
)
@pytest.mark.integration
def test_grant_hook_failures_return_503_without_mutation(active_key, monkeypatch, failure):
    import json
    from fastink.auth import scope_admin
    from fastink.auth.principal import Principal
    from fastink.auth.scope_registry import ScopeDefinition
    from fastink.database.sqla.session import get_session
    from fastink.routers.v3 import authz
    bes_auth = pytest.importorskip("ihep_plugin.bes.auth")

    scope_name = f"bes:hook_failure:{uuid.uuid4().hex}"
    definition = ScopeDefinition(
        scope_name, "BES grant failure", "bes", "read", grant_policy="bes_user",
    )
    original = scope_admin.get_scope_definitions
    monkeypatch.setattr(scope_admin, "get_scope_definitions",
                        lambda: (*original(), definition))
    if failure == "json_value_error":
        error = json.JSONDecodeError("malformed backend response", "{", 0)
    elif failure == "backend_permission_error":
        error = PermissionError("backend authorization unavailable")
    else:
        error = ImportError("internal hook dependency unavailable")

    def fail_grant(*_args, **_kwargs):
        raise error

    if failure == "permission_names_import_error":
        monkeypatch.setattr(bes_auth, "permission_names_for_policy", fail_grant)
    else:
        monkeypatch.setattr(bes_auth, "is_bes_user", fail_grant)
    principal = Principal(
        username=active_key["username"], user_id=active_key["user_id"],
        issuer="session", subject=active_key["username"], scopes=["admin"],
        credential_class="session",
    )
    app = FastAPI()
    app.include_router(authz.router)

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)

    session = get_session()()
    try:
        audit_count_before = len(session.execute(select(
            models.ApiKeyScopeAudits.id
        ).where(models.ApiKeyScopeAudits.key_id == active_key["key_id"])).all())
    finally:
        get_session().remove()
    response = TestClient(app).post(
        f"/authz/keys/{active_key['key_id']}/scopes",
        json={"add": [scope_name], "remove": [], "reason": "grant backend failure"},
    )
    assert response.status_code == 503, response.text
    stored = common.get_user_api_key_by_digest(
        hashlib.sha256(active_key["token"].encode()).hexdigest()
    )
    assert stored["scopes"] == ["jobs:read"]
    session = get_session()()
    try:
        audit_count_after = len(session.execute(select(
            models.ApiKeyScopeAudits.id
        ).where(models.ApiKeyScopeAudits.key_id == active_key["key_id"])).all())
    finally:
        get_session().remove()
    assert audit_count_after == audit_count_before


def test_scope_route_keeps_intentional_400_and_actor_403(active_key):
    from fastink.auth.principal import Principal
    from fastink.routers.v3 import authz

    principal = Principal(
        username=active_key["username"], user_id=active_key["user_id"],
        issuer="session", subject=active_key["username"], scopes=["admin"],
        credential_class="session",
    )
    app = FastAPI()
    app.include_router(authz.router)

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)

    client = TestClient(app)
    path = f"/authz/keys/{active_key['key_id']}/scopes"
    invalid = client.post(
        path, json={"add": ["not:a:registered:scope"], "remove": [], "reason": "invalid"},
    )
    assert invalid.status_code == 400
    permission = common.get_permission("admin")
    assert common.delete_user_permission(active_key["user_id"], permission["id"])
    denied = client.post(
        path, json={"add": ["files:read"], "remove": [], "reason": "admin removed"},
    )
    assert denied.status_code == 403


def test_scope_routes_distinguish_admin_denial_from_permission_failure(
    active_key, monkeypatch,
):
    from fastink.auth import permission
    from fastink.auth.principal import Principal
    from fastink.routers.v3 import authz

    principal = Principal(
        username=active_key["username"], user_id=active_key["user_id"],
        issuer="session", subject=active_key["username"], scopes=["admin"],
        credential_class="session",
    )
    app = FastAPI()
    app.include_router(authz.router)

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)

    path = f"/authz/keys/{active_key['key_id']}/scopes"
    client = TestClient(app)
    monkeypatch.setattr(permission, "check_user_permission_for_read", lambda **_kw: False)
    denied_get = client.get(path)
    denied_post = client.post(
        path, json={"add": [], "remove": [], "reason": "denied"},
    )
    assert denied_get.status_code == denied_post.status_code == 403

    calls = []

    def unavailable(**kwargs):
        calls.append(kwargs)
        raise RuntimeError("group membership store unavailable")

    monkeypatch.setattr(permission, "check_user_permission_for_read", unavailable)
    unavailable_get = client.get(path)
    unavailable_post = client.post(
        path, json={"add": [], "remove": [], "reason": "unavailable"},
    )
    assert unavailable_get.status_code == unavailable_post.status_code == 503
    assert unavailable_get.json()["detail"] == "Permission store unavailable"
    assert unavailable_post.json()["detail"] == "Permission store unavailable"
    assert calls and all(call.get("session") is None for call in calls)


@pytest.mark.integration
def test_get_grant_hook_failure_is_503_and_key_options_reports_unavailable(
    active_key, monkeypatch,
):
    import json
    from fastink.auth import scope_admin, scope_options
    from fastink.auth.principal import Principal
    from fastink.auth.scope_registry import ScopeDefinition
    from fastink.database.sqla.session import get_session
    from fastink.routers.v3 import authz
    bes_auth = pytest.importorskip("ihep_plugin.bes.auth")

    scope_name = f"bes:get_failure:{uuid.uuid4().hex}"
    definition = ScopeDefinition(
        scope_name, "BES grant failure", "bes", "read", grant_policy="bes_user",
    )
    original = scope_admin.get_scope_definitions
    monkeypatch.setattr(scope_admin, "get_scope_definitions",
                        lambda: (*original(), definition))
    monkeypatch.setattr(scope_options, "get_scope_definitions",
                        lambda: (*original(), definition))
    monkeypatch.setattr(
        bes_auth, "is_bes_user",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            json.JSONDecodeError("malformed backend response", "{", 0)
        ),
    )
    principal = Principal(
        username=active_key["username"], user_id=active_key["user_id"],
        issuer="session", subject=active_key["username"], scopes=["admin"],
        credential_class="session",
    )
    app = FastAPI()
    app.include_router(authz.router)

    @app.middleware("http")
    async def attach_principal(request, call_next):
        request.state.principal = principal
        return await call_next(request)

    session = get_session()()
    try:
        key = session.get(models.ApiKeys, active_key["key_id"])
        key.scopes = [scope_name]
        session.commit()
    finally:
        get_session().remove()
    response = TestClient(app).get(f"/authz/keys/{active_key['key_id']}/scopes")
    assert response.status_code == 503, response.text
    options = asyncio.run(scope_options.get_key_options(Principal(
        username=active_key["username"], issuer="user_apikey",
        subject=str(active_key["user_id"]), credential_class="user_key",
        user_id=str(active_key["user_id"]), scopes=["jobs:read"],
    )))
    choice = next(scope for scope in options["scopes"] if scope["name"] == scope_name)
    assert choice["reason"] == "Current user or group grant could not be verified"


def test_real_session_principal_identity_and_legacy_reauthentication(active_key):
    from fastink.auth.session import create_session, revoke_session
    from fastink.routers.v3.authz import router
    from fastink.routers.v3.middleware import BearerAuthMiddleware
    from starlette.requests import Request

    app = FastAPI()
    app.include_router(router, prefix="/api/v3")
    app.add_middleware(BearerAuthMiddleware)
    @app.get("/api/v3/whoami")
    async def whoami(request: Request):
        return {"user_id": request.state.principal.user_id}

    new_token, _ = asyncio.run(create_session(
        active_key["username"], ["admin"], "password",
        user_id=active_key["user_id"],
    ))
    old_token, _ = asyncio.run(create_session(
        active_key["username"], ["admin"], "password",
    ))
    client = TestClient(app)
    try:
        assert client.get("/api/v3/whoami",
                          headers={"Authorization": f"Bearer {new_token}"}).json() == {
            "user_id": str(active_key["user_id"])
        }
        authorized = client.get(
            f"/api/v3/authz/keys/{active_key['key_id']}/scopes",
            headers={"Authorization": f"Bearer {new_token}"},
        )
        assert authorized.status_code == 200, authorized.text
        legacy = client.get(
            f"/api/v3/authz/keys/{active_key['key_id']}/scopes",
            headers={"Authorization": f"Bearer {old_token}"},
        )
        assert legacy.status_code == 401
        assert "Reauthenticate" in legacy.json()["detail"]
    finally:
        asyncio.run(revoke_session(new_token))
        asyncio.run(revoke_session(old_token))


def test_admin_scope_uses_live_target_grant_and_reports_blocked(active_key):
    from fastink.auth.scope_admin import _scope_state

    ordinary = f"scope_ordinary_{uuid.uuid4().hex}"
    common.add_user(ordinary)
    user = common.get_user(username=ordinary)
    token, record = common.create_user_api_key(
        user["id"], ordinary, user["uid"], "ordinary-key", ["jobs:read"],
        datetime.utcnow() + timedelta(days=2),
    )
    scoped = get_session()
    session = scoped()
    try:
        key = session.get(models.ApiKeys, record["id"])
        key.scopes = ["admin", "jobs:read"]
        session.commit()
        state = _scope_state(key, ordinary, session)
        assert state["blocked"]["admin"] == "Current user or group grant is missing"
        assert "admin" not in state["effective"]
        assert any(s.name == "admin" and s.grant_policy == "admin"
                   for s in __import__("fastink.auth.scope_registry", fromlist=["get_scope_definitions"])
                   .get_scope_definitions())
    finally:
        scoped.remove()
        common.delete_user_cascade(user["id"])


@pytest.mark.integration
def test_bes_get_allows_group_only_user_without_permission_locks(
    active_key, monkeypatch,
):
    from sqlalchemy import event
    from fastink.auth import scope_admin
    from fastink.auth.scope_registry import ScopeDefinition
    from fastink.database.sqla.session import get_engine
    bes_auth = pytest.importorskip("ihep_plugin.bes.auth")

    definition = ScopeDefinition(
        "bes:workflow:read", "BES workflows", "bes", "read",
        credential_classes=("user_key",), grant_policy="bes_user",
    )
    original = scope_admin.get_scope_definitions
    monkeypatch.setattr(scope_admin, "get_scope_definitions",
                        lambda: (*original(), definition))
    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, default=None: (
            [] if key in {"user_permissions", "admin_permissions"}
            else ["analysis"] if key == "user_groups" else default
        ),
    )
    group_checks = []
    monkeypatch.setattr(
        bes_auth, "_in_group",
        lambda _username, key, **_kwargs:
            group_checks.append(key) or key == "user_groups",
    )
    session = get_session()()
    try:
        session.execute(update(models.ApiKeys).where(
            models.ApiKeys.id == active_key["key_id"]
        ).values(scopes=["bes:workflow:read"]))
        session.commit()
    finally:
        get_session().remove()

    engine = get_engine()
    sql = []
    def capture(_conn, _cursor, statement, _params, _context, _many):
        sql.append(statement.upper())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        state = get_key_scopes(active_key["key_id"], active_key["user_id"])
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert state["effective"] == ["bes:workflow:read"]
    assert "user_groups" in group_checks
    assert not any("FOR UPDATE" in statement for statement in sql)
    assert not any("INNODB_LOCK_WAIT_TIMEOUT" in statement for statement in sql)


def test_schema_validation_and_explicit_additive_upgrade(active_key):
    from fastink.database.sqla.schema import (
        upgrade_api_key_scope_audits_schema,
        validate_api_key_scope_audits_schema,
    )
    from fastink.database.sqla.session import get_engine

    engine = get_engine()
    from sqlalchemy import inspect
    if inspect(engine).has_table("api_key_scope_audits"):
        with engine.connect() as connection:
            if connection.execute(text(
                    "SELECT 1 FROM api_key_scope_audits LIMIT 1")).first():
                pytest.skip("requires an isolated database with an empty audit table")
    models.ApiKeyScopeAudits.__table__.drop(engine, checkfirst=True)
    try:
        with pytest.raises(RuntimeError, match="upgrade is required"):
            validate_api_key_scope_audits_schema(engine)
        with pytest.raises(RuntimeError, match="upgrade is required"):
            edit_key_scopes(
                active_key["key_id"], ["files:read"], [], "schema unavailable",
                active_key["username"], active_key["user_id"],
            )
        from fastink.routers.v3.authz import router
        from fastink.auth.principal import Principal
        app = FastAPI()
        app.include_router(router)
        principal = Principal(
            username=active_key["username"], issuer="session",
            subject=active_key["username"], user_id=active_key["user_id"],
            scopes=["admin"], credential_class="session",
        )
        @app.middleware("http")
        async def attach_principal(request, call_next):
            request.state.principal = principal
            return await call_next(request)
        response = TestClient(app).post(
            f"/authz/keys/{active_key['key_id']}/scopes",
            json={"add": ["files:read"], "remove": [], "reason": "schema missing"},
        )
        assert response.status_code == 503
        assert common.get_user_api_key_by_digest(
            hashlib.sha256(active_key["token"].encode()).hexdigest()
        )["scopes"] == ["jobs:read"]
        upgrade_api_key_scope_audits_schema(engine)
        validate_api_key_scope_audits_schema(engine)
    finally:
        upgrade_api_key_scope_audits_schema(engine)
