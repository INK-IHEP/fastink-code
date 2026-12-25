"""Template issuance and current-grant checks against the configured MySQL DB."""
import asyncio
import hashlib
import uuid
from dataclasses import replace
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, get_ident

import pytest
from fastapi import HTTPException, Request, Response
from sqlalchemy import event, text
from sqlalchemy.exc import InvalidRequestError, NoResultFound, OperationalError
from sqlalchemy.orm import Session as SQLSession

from fastink.auth import common
from fastink.auth import scope_templates
from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.auth import scope_registry, user_apikey
from fastink.auth.scope_registry import ScopeDefinition
from fastink.database.sqla import models
from fastink.database.sqla.session import (
    get_session, read_session, transactional_session,
    set_lock_wait_for_deadline,
)
from fastink.routers.v3.auth import UserApiKeyRequest


@pytest.fixture
def db_user():
    username = f"tpl_{uuid.uuid4().hex}"
    common.add_user(username)
    user = common.get_user(username=username)
    result = {"id": str(user["id"]), "username": username, "uid": user["uid"]}
    try:
        yield result
    finally:
        common.delete_user_cascade(result["id"])


def _principal(username):
    return Principal(username=username, issuer="session", subject=username,
                     credential_class="session")


def _new_key(user, name, scopes, **kwargs):
    return common.create_user_api_key(
        user["id"], user["username"], user["uid"], name, scopes,
        datetime.utcnow() + timedelta(days=2), **kwargs,
    )


def _sql(operation):
    scoped = get_session()
    session = scoped()
    try:
        return operation(session)
    finally:
        scoped.remove()


@pytest.mark.parametrize("rollback", [False, True])
def test_deadline_lock_wait_restores_same_pooled_connection(rollback):
    from fastink.database.sqla.session import get_engine

    engine = get_engine()
    # Keep another pooled connection checked out to ensure cleanup cannot
    # accidentally restore a different physical connection.
    other = engine.connect()
    physical = {}
    checkouts = []
    on_checkout = lambda *_: checkouts.append(True)
    event.listen(engine, "checkout", on_checkout)
    before_operation = len(checkouts)

    @transactional_session
    def operation(*, session):
        connection = session.connection()
        physical["dbapi"] = connection.connection.driver_connection
        physical["original"] = session.execute(
            text("SELECT @@SESSION.innodb_lock_wait_timeout")
        ).scalar_one()
        set_lock_wait_for_deadline(session, time.monotonic() + 30)
        if rollback:
            raise RuntimeError("expected rollback")
        return "committed"

    import time
    try:
        if rollback:
            with pytest.raises(RuntimeError, match="expected rollback"):
                operation()
        else:
            assert operation() == "committed"
        assert len(checkouts) == before_operation + 1
        cursor = physical["dbapi"].cursor()
        try:
            cursor.execute("SELECT @@SESSION.innodb_lock_wait_timeout")
            assert int(cursor.fetchone()[0]) == int(physical["original"])
        finally:
            cursor.close()
    finally:
        event.remove(engine, "checkout", on_checkout)
        other.close()


def test_lock_wait_restore_failure_invalidates_owned_connection(monkeypatch):
    from fastink.database.sqla import session as db_session

    calls = []

    class Cursor:
        def execute(self, _sql):
            raise RuntimeError("restore failed")

        def close(self):
            pass

    class DBAPI:
        def cursor(self):
            return Cursor()

    class Proxy:
        driver_connection = DBAPI()

    class OwnedConnection:
        connection = Proxy()

        def invalidate(self, error):
            calls.append(error)

    session = SQLSession()
    session.info["_user_key_original_lock_wait"] = 50
    session.info["_user_key_lock_wait_connection"] = OwnedConnection()
    db_session._restore_lock_wait(session)
    assert len(calls) == 1
    assert str(calls[0]) == "lock-wait restoration failed"


def _install_bes_scope(monkeypatch, permission_name):
    declarations = list(scope_registry.get_scope_definitions())
    declarations.append(ScopeDefinition(
        "bes:workflow:read", "Read BES workflows", "bes", "read",
        permission=permission_name, self_issue=True, enabled=True,
        grant_policy="permission",
    ))
    definitions = lambda: tuple(declarations)
    monkeypatch.setattr(scope_registry, "get_scope_definitions", definitions)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", definitions)
    monkeypatch.setattr(user_apikey, "get_scope_definitions", definitions, raising=False)
    return definitions


def test_valid_registered_selection_can_exceed_seven(db_user, monkeypatch):
    names = [f"bes:workflow:custom-{index}" for index in range(8)]
    definitions = list(scope_registry.get_scope_definitions())
    definitions.extend(
        ScopeDefinition(name, name, "bes", "read", grant_policy="account")
        for name in names
    )
    resolved = lambda: tuple(definitions)
    monkeypatch.setattr(scope_registry, "get_scope_definitions", resolved)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", resolved)
    body = UserApiKeyRequest(username=db_user["username"], password="unused",
                             name="wide-selection", scopes=names)
    _, record = _new_key(db_user, body.name, body.scopes)
    assert len(record["scopes"]) == 8


def test_plugin_scope_is_filtered_and_malformed_scope_still_fails_closed(db_user, monkeypatch, caplog):
    permission_name = f"bes-workflow-{uuid.uuid4().hex}"
    definitions = _install_bes_scope(monkeypatch, permission_name)
    common.add_permission(permission_name)
    assert common.add_user_permission(db_user["id"], common.get_permission(permission_name)["id"])
    token, record = _new_key(db_user, "bes-key", ["bes:workflow:read", "jobs:read"])
    assert record["scopes"] == ["bes:workflow:read", "jobs:read"]
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _username: _async_valid_account())
    principal = asyncio.run(user_apikey.validate_user_api_key(token))
    assert principal and principal.scopes == ["bes:workflow:read", "jobs:read"]
    monkeypatch.setattr(user_apikey, "get_scope_definitions", lambda: tuple(
        replace(scope, enabled=False) if scope.name == "bes:workflow:read" else scope
        for scope in definitions()
    ))
    principal = asyncio.run(user_apikey.validate_user_api_key(token))
    assert principal and principal.scopes == ["jobs:read"]
    assert "bes:workflow:read" in caplog.text

    empty_token, empty_record = _new_key(
        db_user, "bes-only-key", ["bes:workflow:read"]
    )
    empty_principal = asyncio.run(user_apikey.validate_user_api_key(empty_token))
    assert empty_principal and empty_principal.scopes == []
    request = Request({"type": "http", "headers": []})
    request.state.principal = empty_principal
    with pytest.raises(HTTPException) as denied:
        asyncio.run(require_scope("jobs:read").dependency(request))
    assert denied.value.status_code == 403

    for corrupt_scopes in ({"not": "a list"}, ["valid", 3]):
        def corrupt(session):
            session.query(models.ApiKeys).filter_by(id=empty_record["id"]).update(
                {models.ApiKeys.scopes: corrupt_scopes}
            )
            session.commit()
        _sql(corrupt)
        with pytest.raises(RuntimeError, match="corrupt user API key scopes"):
            user_apikey._lookup(hashlib.sha256(empty_token.encode()).hexdigest())


@pytest.mark.asyncio
async def test_actual_bes_helper_issues_and_authenticates(db_user, monkeypatch):
    bes_auth = pytest.importorskip("ihep_plugin.bes.auth")
    permission_name = f"bes-helper-{uuid.uuid4().hex}"
    common.add_permission(permission_name)
    assert common.add_user_permission(
        db_user["id"], common.get_permission(permission_name)["id"]
    )
    monkeypatch.setattr(
        bes_auth, "bes_config",
        lambda key, default=None: [permission_name] if key == "user_permissions" else [],
    )
    definition = ScopeDefinition(
        "bes:workflow:actual-helper-test", "BES helper test", "bes", "read",
        credential_classes=("user_key",), self_issue=True, enabled=True,
        grant_policy="bes_user",
    )
    definitions = lambda: (definition,)
    monkeypatch.setattr(scope_registry, "get_scope_definitions", definitions)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", definitions)
    monkeypatch.setattr(user_apikey, "get_scope_definitions", definitions)
    token, record = _new_key(
        db_user, "actual-bes-helper", [definition.name]
    )
    monkeypatch.setattr(
        user_apikey, "read_account_status_bounded",
        lambda _username: _async_valid_account(),
    )
    principal = await user_apikey.validate_user_api_key(token)
    assert principal and principal.scopes == record["scopes"] == [definition.name]


def test_permission_hook_accepts_legacy_two_argument_override(monkeypatch):
    from fastink.auth import permission as permission_module
    from fastink.common.hooks import _HOOKS_REGISTRY

    called = []

    def legacy_check(username, permission):
        called.append((username, permission))
        return True

    monkeypatch.setitem(
        _HOOKS_REGISTRY, permission_module.check_user_permission._hook_name,
        legacy_check,
    )
    assert permission_module.check_user_permission_for_issuance(
        "alice", "admin", session=object()
    )
    assert called == [("alice", "admin")]

    options = []

    def current_check(username, permission, *, session=None, prelocked=False):
        options.append((username, permission, session, prelocked))
        return True

    monkeypatch.setitem(
        _HOOKS_REGISTRY, permission_module.check_user_permission._hook_name,
        current_check,
    )
    session = object()
    assert permission_module.check_user_permission_for_issuance(
        "bob", "admin", session=session
    )
    assert options == [("bob", "admin", session, True)]


def test_bes_helper_propagates_database_failure_and_only_missing_permission_denies(
    monkeypatch
):
    auth = pytest.importorskip("ihep_plugin.bes.auth")
    from fastink.auth import permission as permission_module

    monkeypatch.setattr(
        auth, "bes_config",
        lambda key, default=None: ["bes-user"] if key == "user_permissions" else [],
    )
    fallbacks = []
    monkeypatch.setattr(
        auth, "_in_group",
        lambda _username, key, **_kwargs: fallbacks.append(key) or False,
    )

    def fail(*_args, **_kwargs):
        raise OperationalError("SELECT 1", {}, RuntimeError("deadlock"))

    monkeypatch.setattr(permission_module, "check_user_permission_for_issuance", fail)
    with pytest.raises(OperationalError, match="deadlock"):
        auth.is_bes_user("alice", session=object())
    assert "user_groups" not in fallbacks

    monkeypatch.setattr(
        permission_module, "check_user_permission_for_issuance",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(NoResultFound()),
    )
    assert not auth.is_bes_user("alice", session=object())


async def _async_valid_account():
    return {"account_valid": True, "password_valid": True}


def test_repeatable_read_grant_decision_uses_current_read_after_permission_lock(
    db_user, monkeypatch
):
    permission_name = f"race-scope-{uuid.uuid4().hex}"
    _install_bes_scope(monkeypatch, permission_name)
    common.add_permission(permission_name)
    permission_id = common.get_permission(permission_name)["id"]
    group_name = f"race-group-{uuid.uuid4().hex}"
    assert common.add_group_permission(group_name, permission_id)
    from fastink.auth import permission as permission_module
    monkeypatch.setattr(
        permission_module, "get_user_groups_for_permission",
        lambda _username, *, strict: [group_name],
    )
    snapshot_read = Event()
    resume_issue = Event()
    isolation = []

    def pause_after_snapshot(conn, _cursor, statement, _parameters, _context, _many):
        normalized = " ".join(statement.lower().split())
        if "from permissions" in normalized and "permissions.permission in" in normalized:
            isolation.append(conn.exec_driver_sql("SELECT @@tx_isolation").scalar())
            snapshot_read.set()
            assert resume_issue.wait(5)

    event.listen(get_session()().bind, "after_cursor_execute", pause_after_snapshot)
    result = []

    def issue():
        try:
            result.append(_new_key(db_user, "rr-race", ["bes:workflow:read"]))
        except Exception as error:
            result.append(error)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            issuer = pool.submit(issue)
            assert snapshot_read.wait(5)
            assert isolation == ["REPEATABLE-READ"]
            assert common.delete_group_permission(group_name, permission_id)
            resume_issue.set()
            issuer.result(timeout=5)
    finally:
        resume_issue.set()
        event.remove(get_session()().bind, "after_cursor_execute", pause_after_snapshot)

    assert len(result) == 1 and isinstance(result[0], ValueError)
    assert "not currently available" in str(result[0])
    assert common.list_user_api_keys(db_user["id"]) == []


def test_opposite_scope_orders_lock_permissions_deterministically(monkeypatch, db_user):
    other_name = f"tpl_{uuid.uuid4().hex}"
    common.add_user(other_name)
    other = common.get_user(username=other_name)
    other_user = {"id": str(other["id"]), "username": other_name, "uid": other["uid"]}
    names = [f"perm-{uuid.uuid4().hex}", f"perm-{uuid.uuid4().hex}"]
    scope_names = ["test:ordered:a", "test:ordered:b"]
    definitions = list(scope_registry.get_scope_definitions())
    for scope_name, permission_name in zip(scope_names, names):
        common.add_permission(permission_name)
        permission_id = common.get_permission(permission_name)["id"]
        common.add_user_permission(db_user["id"], permission_id)
        common.add_user_permission(other_user["id"], permission_id)
        definitions.append(ScopeDefinition(
            scope_name, scope_name, "test", "read", permission=permission_name,
            grant_policy="permission",
        ))
    expected_ids = sorted(
        str(common.get_permission(permission_name)["id"]) for permission_name in names
    )
    resolved = lambda: tuple(definitions)
    monkeypatch.setattr(scope_registry, "get_scope_definitions", resolved)
    monkeypatch.setattr(scope_templates, "get_scope_definitions", resolved)
    gate = Barrier(2)
    lock_orders = {}

    def after_scope_snapshot(_conn, _cursor, statement, params, _context, _many):
        normalized = " ".join(statement.lower().split())
        if "from permissions" in normalized and "permissions.permission in" in normalized:
            gate.wait(timeout=5)
        elif ("from permissions" in normalized and "permissions.id =" in normalized
              and "for update" in normalized):
            values = list(params.values()) if isinstance(params, dict) else list(params)
            lock_orders.setdefault(get_ident(), []).append(str(values[0]))

    engine = get_session()().bind
    event.listen(engine, "after_cursor_execute", after_scope_snapshot)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(
                _new_key, db_user, "ordered-forward", scope_names
            )
            second = pool.submit(
                _new_key, other_user, "ordered-reverse", list(reversed(scope_names))
            )
            assert first.result(timeout=10)[1]["scopes"] == scope_names
            assert second.result(timeout=10)[1]["scopes"] == list(reversed(scope_names))
            assert len(lock_orders) == 2
            assert all(order == expected_ids for order in lock_orders.values())
    finally:
        event.remove(engine, "after_cursor_execute", after_scope_snapshot)
        common.delete_user_cascade(other_user["id"])


def test_nested_reads_require_explicit_existing_session(db_user):
    @read_session
    def nested_lookup(*, session):
        return common.get_user(username=db_user["username"], session=session)

    assert str(nested_lookup()["id"]) == db_user["id"]


def test_implicit_nested_write_is_rejected_without_independent_commit(db_user):
    nested_username = f"nested_{uuid.uuid4().hex}"

    @transactional_session
    def outer(*, session):
        common.add_user(nested_username)

    with pytest.raises(InvalidRequestError, match="active session"):
        outer()
    with pytest.raises(NoResultFound):
        common.get_user(username=nested_username)


def test_implicit_read_then_write_is_rejected_without_inner_commit(db_user):
    nested_username = f"nested_{uuid.uuid4().hex}"

    @transactional_session
    def outer(*, session):
        common.get_user(username=db_user["username"])
        common.add_user(nested_username)

    with pytest.raises(InvalidRequestError, match="active write transaction"):
        outer()
    with pytest.raises(NoResultFound):
        common.get_user(username=nested_username)


def test_nested_writes_reject_session_reuse_and_write_inside_read(db_user):
    scoped = get_session()
    session = scoped()
    try:
        with pytest.raises(RuntimeError, match="nested write transaction"):
            common.add_user(f"nested_{uuid.uuid4().hex}", session=session)
    finally:
        scoped.remove()

    @read_session
    def illegal_write(*, session):
        common.add_user(f"nested_{uuid.uuid4().hex}")

    with pytest.raises(InvalidRequestError):
        illegal_write()


def test_default_template_and_explicit_empty_persist_provenance_and_digest(db_user):
    applied = scope_templates.apply_scope_template(_principal(db_user["username"]),
                                                  "basic_readonly")
    assert applied == {
        "name": "basic_readonly", "version": 1,
        "scopes": ["jobs:read", "files:read", "monitoring:read"],
    }
    token, record = _new_key(
        db_user, "default-template", applied["scopes"],
        template_name=applied["name"], template_version=applied["version"],
    )
    empty_token, empty = _new_key(db_user, "empty", [])
    assert empty["scopes"] == []
    assert record["template"] == {"name": "basic_readonly", "version": 1}
    assert token not in repr(record) and empty_token not in repr(empty)

    def inspect(session):
        rows = session.query(models.ApiKeys).filter(
            models.ApiKeys.user_id == db_user["id"]
        ).all()
        assert {row.name: row for row in rows}["default-template"].scope_template_version == 1
        assert {row.name: row for row in rows}["empty"].scopes == []
        assert all(row.digest != token and row.digest != empty_token for row in rows)
        assert {row.digest for row in rows} == {
            hashlib.sha256(token.encode()).hexdigest(),
            hashlib.sha256(empty_token.encode()).hexdigest(),
        }
    _sql(inspect)


@pytest.mark.asyncio
async def test_template_and_explicit_scopes_conflict():
    from fastink.routers.v3 import auth as auth_router
    request = Request({"type": "http", "headers": [], "client": ("127.0.0.1", 1)})
    body = UserApiKeyRequest(username="u", password="p", name="n",
                             scopes=[], template="basic_readonly")
    with pytest.raises(HTTPException) as error:
        await auth_router.issue_user_api_key(body, request, Response())
    assert error.value.status_code == 400


def test_template_requires_acknowledgement_for_available_subset(monkeypatch, db_user):
    monkeypatch.setattr(
        scope_templates, "_build_key_options",
        lambda principal, reason: {"scopes": [
            {"name": n, "selectable": n != "files:read"}
            for n in ("jobs:read", "files:read", "monitoring:read")
        ]},
    )
    with pytest.raises(ValueError, match="explicitly accept"):
        scope_templates.apply_scope_template(_principal("subset"), "basic_readonly")
    applied = scope_templates.apply_scope_template(
        _principal("subset"), "basic_readonly", accept_subset=True
    )
    assert applied["scopes"] == ["jobs:read", "monitoring:read"]
    _, record = _new_key(db_user, "accepted-subset", applied["scopes"],
                         template_name=applied["name"],
                         template_version=applied["version"])
    assert record["scopes"] == ["jobs:read", "monitoring:read"]


def test_template_version_drift_does_not_rewrite_existing_key(db_user, monkeypatch):
    token, record = _new_key(db_user, "drift", ["jobs:read"],
                             template_name="basic_readonly", template_version=1)
    monkeypatch.setattr(scope_templates, "TEMPLATES", (
        {"name": "basic_readonly", "version": 2, "scopes": ["files:read"]},
    ))
    assert scope_templates.get_templates()[0]["version"] == 2
    assert common.get_user_api_key_by_digest(
        hashlib.sha256(token.encode()).hexdigest()
    )["scopes"] == ["jobs:read"]
    assert record["template"]["version"] == 1


def test_commit_rechecks_mysql_grant_after_it_changes(db_user, monkeypatch):
    from fastink.auth import permission as permission_module

    monkeypatch.setattr(
        permission_module, "get_user_groups_for_permission",
        lambda _username, *, strict: [],
    )
    permission_name = f"task2_template_permission_{uuid.uuid4().hex}"
    original = scope_templates.get_scope_definitions
    definitions = list(original())
    definitions = [
        ScopeDefinition(
            scope.name, scope.label, scope.source, scope.risk,
            permission=permission_name if scope.name == "jobs:read" else scope.permission,
            credential_classes=scope.credential_classes,
            self_issue=scope.self_issue, enabled=scope.enabled,
            reason=scope.reason,
            grant_policy="permission" if scope.name == "jobs:read" else scope.grant_policy,
        ) for scope in definitions
    ]
    monkeypatch.setattr(scope_templates, "get_scope_definitions", lambda: tuple(definitions))

    def add_grant(session):
        permission = models.Permissions(permission=permission_name)
        session.add(permission)
        session.flush()
        session.add(models.UserPermissions(user_id=db_user["id"], permission_id=permission.id))
        session.commit()
    _sql(add_grant)
    token, _ = _new_key(db_user, "with-grant", ["jobs:read"])
    common.delete_user_permission(db_user["id"], str(_sql(
        lambda session: session.query(models.Permissions).filter_by(
            permission=permission_name
        ).one().id
    )))
    with pytest.raises(ValueError, match="not currently available"):
        _new_key(db_user, "after-revoke", ["jobs:read"])
    assert common.get_user_api_key_by_digest(
        hashlib.sha256(token.encode()).hexdigest()
    )["scopes"] == ["jobs:read"]
