import uuid
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from sqlalchemy.exc import NoResultFound
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.routers.v3 import admin as admin_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


def _principal(scopes=("admin",)):
    return Principal(
        username="admin",
        issuer="session",
        subject="admin",
        auth_method="krb5",
        scopes=list(scopes),
        credential_class="session",
    )


def _app():
    app = FastAPI()
    app.add_middleware(BearerAuthMiddleware, public_paths=[])
    app.include_router(admin_router.router, prefix="/api/v3")
    return app


def _request(
    method, url, principal=None, admin_ok=True, mark_deleted=None,
    clear_deleted=None, **kwargs
):
    async def fake_session(token):
        return principal or _principal()

    with patch(
        "fastink.routers.v3.middleware.validate_session", fake_session
    ), patch.object(
        admin_router.permission,
        "check_user_permission",
        return_value=admin_ok,
    ), patch.object(
        admin_router,
        "mark_user_deleted",
        mark_deleted or AsyncMock(),
    ), patch.object(
        admin_router,
        "clear_user_deleted",
        clear_deleted or AsyncMock(),
    ):
        return getattr(TestClient(_app()), method)(
            url, headers={"Authorization": "Bearer test"}, **kwargs
        )


def test_get_user_and_uuid_encoding():
    uid = str(uuid.uuid4())
    with patch.object(
        admin_router.user,
        "get_user",
        return_value={"id": uuid.UUID(uid), "username": "alice", "uid": 1001},
    ):
        response = _request("get", "/api/v3/admin/get_user?username=alice")
    assert response.status_code == 200
    assert response.json()["id"] == uid
    assert response.json()["username"] == "alice"


def test_live_admin_recheck_blocks_stale_scope():
    response = _request("get", "/api/v3/admin/list_users", admin_ok=False)
    assert response.status_code == 403


def test_missing_admin_scope_is_403():
    response = _request(
        "get",
        "/api/v3/admin/list_users",
        principal=_principal(scopes=("jobs:read",)),
    )
    assert response.status_code == 403


def test_create_user_201():
    with patch.object(admin_router.user, "add_user", return_value=True) as add:
        response = _request(
            "post",
            "/api/v3/admin/create_user",
            json={"username": "bob", "uid": 1002, "password": "x"},
        )
    assert response.status_code == 201
    assert response.json() == {"username": "bob"}
    assert add.call_args.kwargs["username"] == "bob"


def test_update_user_self_rename_is_403():
    response = _request(
        "post",
        "/api/v3/admin/update_user",
        json={"username": "admin", "new_username": "root"},
    )
    assert response.status_code == 403


def test_delete_user_self_is_403():
    response = _request(
        "post", "/api/v3/admin/delete_user", json={"username": "admin"}
    )
    assert response.status_code == 403


def test_delete_user_post_revoke_failure_is_503():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router, "revoke_user_sessions", AsyncMock(side_effect=RuntimeError("redis"))
    ), patch.object(admin_router.common, "delete_user_cascade", return_value=True) as delete:
        response = _request(
            "post", "/api/v3/admin/delete_user", json={"username": "bob"}
        )
    assert response.status_code == 503
    assert delete.called


def test_update_user_post_revoke_failure_is_503():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router, "revoke_user_sessions", AsyncMock(side_effect=RuntimeError("redis"))
    ), patch.object(admin_router.user, "update_user", return_value=True) as update:
        response = _request(
            "post",
            "/api/v3/admin/update_user",
            json={"username": "bob", "new_username": "bobby"},
        )
    assert response.status_code == 503
    assert update.called


def test_create_user_value_error_is_stable():
    with patch.object(
        admin_router.user, "add_user", side_effect=ValueError("secret backend detail")
    ):
        response = _request(
            "post",
            "/api/v3/admin/create_user",
            json={"username": "bob", "password": "x"},
        )
    assert response.status_code == 400
    assert response.json()["detail"] == "User creation failed"


def test_get_user_permissions_db_error_is_500():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "alice"}
    ), patch.object(
        admin_router.permission,
        "query_user_permissions",
        side_effect=RuntimeError("db down"),
    ):
        response = _request(
            "get", "/api/v3/admin/get_user_permissions?username=alice"
        )
    assert response.status_code == 500


def test_get_users_by_permission_db_error_is_500():
    with patch.object(
        admin_router.permission,
        "get_users_by_permission_including_groups",
        side_effect=RuntimeError("db down"),
    ):
        response = _request(
            "get", "/api/v3/admin/get_users_by_permission?permission=admin"
        )
    assert response.status_code == 500


def test_delete_user_post_revoke_failure_is_503_and_tombstone_remains():
    mark = AsyncMock()
    clear = AsyncMock()
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "delete_user_cascade", return_value=True
    ), patch.object(
        admin_router,
        "revoke_user_sessions",
        AsyncMock(side_effect=RuntimeError("redis")),
    ):
        response = _request(
            "post",
            "/api/v3/admin/delete_user",
            json={"username": "bob"},
            mark_deleted=mark,
            clear_deleted=clear,
        )
    assert response.status_code == 503
    mark.assert_awaited_once_with("bob")
    clear.assert_not_called()


def test_delete_other_user_revokes_sessions():
    mark = AsyncMock()
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "delete_user_cascade", return_value=True
    ), patch.object(
        admin_router, "revoke_user_sessions", AsyncMock()
    ) as revoke:
        response = _request(
            "post",
            "/api/v3/admin/delete_user",
            json={"username": "bob"},
            mark_deleted=mark,
        )
    assert response.status_code == 200
    assert response.json()["sessions_revoked"] is True
    assert revoke.await_count == 1
    revoke.assert_awaited_once_with("bob")
    mark.assert_awaited_once_with("bob")


def test_remove_own_admin_permission_is_403():
    response = _request(
        "post",
        "/api/v3/admin/delete_user_permission",
        json={"username": "admin", "permission": "admin"},
    )
    assert response.status_code == 403


def test_delete_builtin_admin_permission_is_403():
    response = _request(
        "post",
        "/api/v3/admin/delete_permission",
        json={"permission": "admin"},
    )
    assert response.status_code == 403


def test_delete_admin_group_source_is_guarded():
    with patch.object(
        admin_router.permission,
        "can_remove_group_admin_source",
        return_value=False,
    ):
        response = _request(
            "post",
            "/api/v3/admin/delete_group_permission",
            json={"group_name": "admin-group", "permission": "admin"},
        )
    assert response.status_code == 403


def test_list_group_permissions_filters():
    with patch.object(
        admin_router.common,
        "get_all_group_permissions",
        return_value=[
            {"group_name": "a", "permission_id": str(uuid.uuid4())},
            {"group_name": "b", "permission_id": str(uuid.uuid4())},
        ],
    ):
        response = _request(
            "get", "/api/v3/admin/list_group_permissions?group=a"
        )
    assert response.status_code == 200
    assert [item["group_name"] for item in response.json()] == ["a"]


def test_add_user_permission_unknown_user_is_404():
    mark = AsyncMock()
    with patch.object(admin_router.user, "get_user", return_value={}):
        response = _request(
            "post",
            "/api/v3/admin/add_user_permission",
            json={"username": "nobody", "permission": "cpu"},
            mark_deleted=mark,
        )
    assert response.status_code == 404
    assert not mark.called


def test_add_user_permission_unknown_permission_is_404():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "get_permission", side_effect=NoResultFound()
    ):
        response = _request(
            "post",
            "/api/v3/admin/add_user_permission",
            json={"username": "bob", "permission": "missing"},
        )
    assert response.status_code == 404


def test_add_user_permission_conflict_is_409():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "get_permission", return_value={"id": "p"}
    ), patch.object(
        admin_router.permission, "add_user_permission", return_value=False
    ):
        response = _request(
            "post",
            "/api/v3/admin/add_user_permission",
            json={"username": "bob", "permission": "cpu"},
        )
    assert response.status_code == 409


def test_create_permission_conflict_is_409():
    with patch.object(admin_router.permission, "add_permission", return_value=False):
        response = _request(
            "post", "/api/v3/admin/create_permission", json={"permission": "cpu"}
        )
    assert response.status_code == 409


def test_delete_permission_concurrent_miss_is_404():
    with patch.object(
        admin_router.common, "get_permission", return_value={"id": "p"}
    ), patch.object(
        admin_router.permission, "delete_permission", return_value=False
    ):
        response = _request(
            "post", "/api/v3/admin/delete_permission", json={"permission": "cpu"}
        )
    assert response.status_code == 404


def test_update_user_without_fields_is_400():
    response = _request(
        "post", "/api/v3/admin/update_user", json={"username": "bob"}
    )
    assert response.status_code == 400


def test_update_rename_failure_does_not_revoke_new_name():
    revoke = AsyncMock()
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.user, "update_user", return_value=False
    ), patch.object(
        admin_router, "revoke_user_sessions", revoke
    ):
        response = _request(
            "post",
            "/api/v3/admin/update_user",
            json={"username": "bob", "new_username": "bobby"},
        )
    assert response.status_code == 409
    assert revoke.await_args_list == []


def test_delete_user_concurrent_miss_is_404_and_tombstone_remains():
    mark = AsyncMock()
    clear = AsyncMock()
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "delete_user_cascade", return_value=False
    ):
        response = _request(
            "post",
            "/api/v3/admin/delete_user",
            json={"username": "bob"},
            mark_deleted=mark,
            clear_deleted=clear,
        )
    assert response.status_code == 404
    assert mark.called
    assert not clear.called


def test_delete_user_permission_not_assigned_is_404():
    with patch.object(
        admin_router.user, "get_user", return_value={"username": "bob", "id": "u"}
    ), patch.object(
        admin_router.common, "get_permission", return_value={"id": "p"}
    ), patch.object(
        admin_router.common, "get_user_permission", side_effect=NoResultFound()
    ):
        response = _request(
            "post",
            "/api/v3/admin/delete_user_permission",
            json={"username": "bob", "permission": "cpu"},
        )
    assert response.status_code == 404


def test_delete_group_permission_not_found_is_404():
    with patch.object(
        admin_router.common, "get_permission", return_value={"id": "p"}
    ), patch.object(
        admin_router.common, "get_all_group_permissions", return_value=[]
    ):
        response = _request(
            "post",
            "/api/v3/admin/delete_group_permission",
            json={"group_name": "g", "permission": "cpu"},
        )
    assert response.status_code == 404


def test_admin_live_check_db_error_is_500():
    async def fake_session(token):
        return _principal()

    with patch(
        "fastink.routers.v3.middleware.validate_session", fake_session
    ), patch.object(
        admin_router.permission,
        "check_user_permission",
        side_effect=RuntimeError("db down"),
    ):
        response = TestClient(_app()).get(
            "/api/v3/admin/list_users",
            headers={"Authorization": "Bearer test"},
        )
    assert response.status_code == 500


def test_get_user_token_is_not_mounted():
    response = _request("get", "/api/v3/admin/get_user_token?username=alice")
    assert response.status_code == 404
