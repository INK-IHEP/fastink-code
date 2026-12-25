"""Real-DB persistence and lifecycle checks for internal user API keys."""
import hashlib
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Barrier

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError

from fastink.auth import common
from fastink.auth import user_apikey
from fastink.auth.principal import Principal
from fastink.database.sqla import models
from fastink.database.sqla.session import get_session
from fastink.routers.v3.middleware import BearerAuthMiddleware
from fastink.routers.v3 import files as files_router
from fastink.routers.v3 import jobs as jobs_router


@pytest.fixture
def db_user():
    username = f"keytest_{uuid.uuid4().hex}"
    common.add_user(username, uid=None)
    user = common.get_user(username=username)
    user_id = str(user["id"])
    try:
        yield {"username": username, "id": user_id, "uid": user["uid"]}
    finally:
        common.delete_user_cascade(user_id)


def _create(user, name="test-key", scopes=None, expires=None, cap=10):
    return common.create_user_api_key(
        user["id"], user["username"], user["uid"], name,
        scopes or ["jobs:read"],
        expires or datetime.utcnow() + timedelta(days=1), cap=cap,
    )


def _add_user():
    username = f"keyrace_{uuid.uuid4().hex}"
    common.add_user(username)
    user = common.get_user(username=username)
    return {"username": username, "id": str(user["id"]), "uid": user["uid"]}


def _set_key_fields(key_id, **values):
    scoped = get_session()
    session = scoped()
    try:
        session.begin()
        row = session.query(models.ApiKeys).filter_by(id=key_id).one()
        for field, value in values.items():
            setattr(row, field, value)
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        scoped.remove()


@pytest.mark.asyncio
async def test_create_persists_only_digest_and_returns_plaintext_once(db_user, monkeypatch):
    token, record = _create(db_user)
    assert token.startswith("ink_user_")
    assert len(token.removeprefix("ink_user_")) >= 43
    assert "token" not in record and "digest" not in record
    row = common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest())
    assert row["username"] == db_user["username"]
    assert row["user_id"] == db_user["id"]
    assert row["scopes"] == ["jobs:read"]
    assert row["expires_at"] > datetime.utcnow()
    # Lookup exposes only the digest lookup's projected metadata, never plaintext.
    assert token not in repr(row)
    listed = common.list_user_api_keys(db_user["id"])
    assert len(listed) == 1
    assert listed[0]["created_at"] is not None
    assert listed[0]["expires_at"].replace(microsecond=0) == record["expires_at"].replace(microsecond=0)
    digest = hashlib.sha256(token.encode()).hexdigest()
    assert listed[0]["id"] == record["id"]
    assert digest not in repr(listed) and token not in repr(listed)
    scoped = get_session()
    session = scoped()
    try:
        stored = session.query(models.ApiKeys).filter_by(id=record["id"]).one()
        assert stored.digest == digest and stored.digest != token
        assert str(stored.user_id) == db_user["id"]
        assert stored.created_at is not None
        assert stored.scopes == ["jobs:read"]
        assert stored.expires_at is not None
    finally:
        scoped.remove()
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, True))
    principal = await user_apikey.validate_user_api_key(token)
    assert principal.username == db_user["username"]
    assert principal.user_id == db_user["id"]
    assert principal.credential_class == "user_key"


async def _account_status(account_valid, password_valid):
    return {"account_valid": account_valid, "password_valid": password_valid}


@pytest.mark.asyncio
async def test_user_prefix_middleware_bypasses_session_and_redis(db_user, monkeypatch):
    token, _ = _create(db_user, "middleware")
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, False))

    async def broken(*_args, **_kwargs):
        raise RuntimeError("session/Redis unavailable")

    import fastink.routers.v3.middleware as middleware
    monkeypatch.setattr(middleware, "validate_session", broken)
    monkeypatch.setattr(middleware, "validate_api_key", broken)
    request = Request({
        "type": "http", "method": "GET", "path": "/api/v3/jobs",
        "headers": [(b"authorization", f"Bearer {token}".encode())],
        "query_string": b"", "server": ("test", 80), "scheme": "http",
        "client": ("127.0.0.1", 1234), "root_path": "",
    })
    middleware_obj = BearerAuthMiddleware(lambda _request: None)
    async def downstream(req):
        return Principal(username=req.state.principal.username, issuer="seen",
                         subject=req.state.principal.subject, credential_class="session")
    response = await middleware_obj.dispatch(request, downstream)
    assert response.username == db_user["username"]


@pytest.mark.asyncio
async def test_expiry_revocation_missing_corrupt_and_account_boundaries(db_user, monkeypatch):
    token, record = _create(db_user, "lifecycle")
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, True))
    assert await user_apikey.validate_user_api_key(token)
    _set_key_fields(record["id"], expires_at=datetime.utcnow() - timedelta(seconds=1))
    assert await user_apikey.validate_user_api_key(token) is None

    token, record = _create(db_user, "revoked")
    assert common.revoke_user_api_key(db_user["id"], record["id"])
    assert await user_apikey.validate_user_api_key(token) is None
    assert await user_apikey.validate_user_api_key("ink_user_" + "x" * 44) is None

    token, record = _create(db_user, "bad-scopes")
    _set_key_fields(record["id"], scopes={"jobs": "read"})
    with pytest.raises(RuntimeError):
        await user_apikey.validate_user_api_key(token)

    token, _ = _create(db_user, "account-off")
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(False, True))
    assert await user_apikey.validate_user_api_key(token) is None
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, False))
    assert await user_apikey.validate_user_api_key(token)

    async def outage(_name):
        raise RuntimeError("hook offline")
    monkeypatch.setattr(user_apikey, "read_account_status_bounded", outage)
    with pytest.raises(RuntimeError):
        await user_apikey.validate_user_api_key(token)


@pytest.mark.asyncio
async def test_database_and_account_outages_produce_503_boundary(db_user, monkeypatch):
    token, _ = _create(db_user, "outage")
    monkeypatch.setattr(common, "get_user_api_key_by_digest",
                        lambda _digest: (_ for _ in ()).throw(OSError("database down")))
    with pytest.raises(RuntimeError):
        await user_apikey.validate_user_api_key(token)

    import fastink.routers.v3.middleware as middleware
    request = Request({
        "type": "http", "method": "GET", "path": "/api/v3/jobs",
        "headers": [(b"authorization", f"Bearer {token}".encode())],
        "query_string": b"", "server": ("test", 80), "scheme": "http",
        "client": ("127.0.0.1", 1234), "root_path": "",
    })
    app = BearerAuthMiddleware(lambda _request: None)
    response = await app.dispatch(request, lambda _req: None)
    assert response.status_code == 503


def test_owner_list_revoke_identity_mutation_and_delete_recreate(db_user):
    other_name = f"keytest_{uuid.uuid4().hex}"
    common.add_user(other_name)
    other = common.get_user(username=other_name)
    other_id = str(other["id"])
    try:
        token, record = _create(db_user, "owner-key")
        other_token, other_record = _create(
            {"id": other_id, "username": other_name, "uid": other["uid"]},
            "other-key",
        )
        assert len(common.list_user_api_keys(db_user["id"])) == 1
        assert len(common.list_user_api_keys(other_id)) == 1
        assert common.revoke_user_api_key(other_id, record["id"]) is False
        assert common.revoke_user_api_key(db_user["id"], other_record["id"]) is False
        assert "digest" not in repr(common.list_user_api_keys(db_user["id"]))
        assert common.revoke_user_api_key(db_user["id"], record["id"])
        assert not common.revoke_user_api_key(db_user["id"], record["id"])
    finally:
        common.delete_user_cascade(other_id)


def test_expired_revoke_deadline_leaves_key_active(db_user):
    from fastink.database.sqla.session import TransactionDeadlineExceeded

    token, record = _create(db_user)
    with pytest.raises(TransactionDeadlineExceeded):
        common.revoke_user_api_key(
            db_user["id"], record["id"], deadline=time.monotonic() - 1
        )
    key = common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest())
    assert key["revoked_at"] is None


def test_rename_uid_and_both_delete_helpers_revoke_or_remove(db_user):
    token, record = _create(db_user, "rename")
    common.update_user(db_user["id"], username=db_user["username"] + "_renamed")
    assert common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest())["revoked_at"]

    user = common.get_user(username=db_user["username"] + "_renamed")
    current = {"id": db_user["id"], "username": user["username"], "uid": user["uid"]}
    token, record = _create(current, "uid")
    common.update_user(current["id"], uid=uuid.uuid4().int % 2_000_000_000)
    assert common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest())["revoked_at"]
    user = common.get_user(username=current["username"])
    current["uid"] = user["uid"]
    token, _ = _create(current, "before-delete")
    common.delete_user(current["id"])
    assert common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest()) is None


def test_delete_recreate_username_does_not_restore_old_key(db_user):
    token, _ = _create(db_user, "deleted")
    username = db_user["username"]
    common.delete_user_cascade(db_user["id"])
    common.add_user(username)
    recreated = common.get_user(username=username)
    assert str(recreated["id"]) != db_user["id"]
    assert common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest()) is None
    common.delete_user_cascade(str(recreated["id"]))


def test_creation_cap_identity_guard_and_duplicate_name(db_user):
    _create(db_user, "cap", cap=1)
    with pytest.raises(ValueError, match="limit"):
        _create(db_user, "second", cap=1)
    with pytest.raises(ValueError, match="identity"):
        common.create_user_api_key(
            db_user["id"], "forged-name", db_user["uid"], "forged",
            ["jobs:read"], datetime.utcnow() + timedelta(days=1),
        )
    with pytest.raises(IntegrityError):
        _create(db_user, "cap", cap=3)


@pytest.mark.asyncio
async def test_noop_identity_updates_preserve_persisted_key(db_user, monkeypatch):
    uid = uuid.uuid4().int % 2_000_000_000
    common.update_user(db_user["id"], uid=uid)
    current = {**db_user, "uid": uid}
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, True))

    name_token, name_record = _create(current, "same-name")
    assert common.update_user(current["id"], username=current["username"])
    assert common.get_user_api_key_by_digest(
        hashlib.sha256(name_token.encode()).hexdigest()
    )["revoked_at"] is None
    assert await user_apikey.validate_user_api_key(name_token)

    uid_token, _ = _create(current, "same-uid")
    assert common.update_user(current["id"], uid=uid)
    assert common.get_user_api_key_by_digest(
        hashlib.sha256(uid_token.encode()).hexdigest()
    )["revoked_at"] is None
    assert await user_apikey.validate_user_api_key(uid_token)


def test_concurrent_creations_enforce_cap_with_locked_user_row():
    for _round in range(3):
        user = _add_user()
        try:
            cap, competitors = 2, 6
            start = Barrier(competitors)

            def create(index):
                start.wait()
                try:
                    return _create(user, f"race-{index}", cap=cap)
                except ValueError as error:
                    return error

            with ThreadPoolExecutor(max_workers=competitors) as pool:
                outcomes = list(pool.map(create, range(competitors)))
            succeeded = [outcome for outcome in outcomes if isinstance(outcome, tuple)]
            failures = [outcome for outcome in outcomes if isinstance(outcome, ValueError)]
            assert len(succeeded) == cap
            assert len(failures) == competitors - cap
            assert common.count_active_user_api_keys(user["id"]) == cap
        finally:
            common.delete_user_cascade(user["id"])


def test_concurrent_create_and_identity_mutation_serialize_safely():
    for _round in range(3):
        user = _add_user()
        token_digest = None
        try:
            start = Barrier(2)

            def create():
                start.wait()
                try:
                    token, record = _create(user, "identity-race")
                    return ("created", token, record)
                except ValueError:
                    return ("identity-changed", None, None)

            def rename():
                start.wait()
                return common.update_user(
                    user["id"], username=user["username"] + "_renamed"
                )

            with ThreadPoolExecutor(max_workers=2) as pool:
                creation = pool.submit(create)
                mutation = pool.submit(rename)
                result = creation.result()
                assert mutation.result()

            if result[0] == "created":
                token_digest = hashlib.sha256(result[1].encode()).hexdigest()
                persisted = common.get_user_api_key_by_digest(token_digest)
                assert persisted is not None and persisted["revoked_at"] is not None
            else:
                assert result[0] == "identity-changed"
                assert common.count_active_user_api_keys(user["id"]) == 0
        finally:
            common.delete_user_cascade(user["id"])


def test_persisted_user_key_authorizes_real_jobs_and_files_routes(db_user, monkeypatch):
    monkeypatch.setattr(user_apikey, "read_account_status_bounded",
                        lambda _name: _account_status(True, True))
    monkeypatch.setattr(jobs_router, "list_job_type_capabilities", lambda: [{"type": "test"}])
    app = FastAPI()
    app.add_middleware(BearerAuthMiddleware, public_paths=[])
    app.include_router(jobs_router.router, prefix="/api/v3")
    app.include_router(files_router.router, prefix="/api/v3")
    client = TestClient(app)

    jobs_token, _ = _create(db_user, "route-jobs", scopes=["jobs:read"])
    response = client.get(
        "/api/v3/jobs/types",
        headers={
            "Authorization": f"Bearer {jobs_token}",
            "Ink-Username": "forged-user",
            "X-Username": "forged-user",
        },
    )
    assert response.status_code == 200
    assert response.json() == [{"type": "test"}]

    files_token, _ = _create(db_user, "route-files", scopes=["files:read"])
    response = client.get(
        "/api/v3/files/home",
        headers={
            "Authorization": f"Bearer {files_token}",
            "Ink-Username": "forged-user",
            "X-Username": "forged-user",
        },
    )
    assert response.status_code == 200
    assert response.json()["home"] == f"~{db_user['username']}"

    response = client.get("/api/v3/jobs/types",
                          headers={"Authorization": f"Bearer {files_token}"})
    assert response.status_code == 403
    response = client.get("/api/v3/files/home",
                          headers={"Authorization": f"Bearer {jobs_token}"})
    assert response.status_code == 403
