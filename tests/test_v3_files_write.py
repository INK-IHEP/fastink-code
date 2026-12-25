import asyncio
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.common.exception import TokenExpiredException
from fastink.routers.v3.middleware import SmallBodyLimitMiddleware
from fastink.routers.v3 import files as files_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


def _principal(scopes=("files:read", "files:write", "files:delete")):
    return Principal(
        username="alice",
        issuer="session",
        subject="alice",
        auth_method="krb5",
        scopes=list(scopes),
        credential_class="session",
    )


def _app():
    app = FastAPI()
    app.add_middleware(BearerAuthMiddleware, public_paths=[])
    app.include_router(files_router.router, prefix="/api/v3")
    return app


def _request(method, url, principal=None, **kwargs):
    async def fake_session(token):
        return principal or _principal()

    with patch("fastink.routers.v3.middleware.validate_session", fake_session):
        return getattr(TestClient(_app()), method)(
            url, headers={"Authorization": "Bearer test"}, **kwargs
        )


def test_create_file_v3():
    with patch.object(
        files_router.storage,
        "path_exist",
        AsyncMock(return_value=(False, None)),
    ), patch.object(
        files_router.storage, "upload_file_from_path", AsyncMock(return_value=None)
    ) as upload, patch.object(
        files_router.storage, "chmod", AsyncMock(return_value=True)
    ) as chmod:
        response = _request(
            "post", "/api/v3/files/create?path=/data/new.txt&mode=640"
        )
    assert response.status_code == 201
    assert response.json()["created"] is True
    assert upload.await_args.kwargs["dst"] == "/data/new.txt"
    assert upload.await_args.kwargs["overwrite"] is False
    assert chmod.await_args.kwargs["mode"] == "640"


def test_create_file_existing_is_409():
    with patch.object(
        files_router.storage,
        "path_exist",
        AsyncMock(return_value=(True, files_router.PathType.FILE)),
    ), patch.object(
        files_router.storage, "upload_file_from_path", AsyncMock()
    ) as upload:
        response = _request("post", "/api/v3/files/create?path=/data/a")
    assert response.status_code == 409
    assert not upload.called


def test_create_file_race_is_409():
    with patch.object(
        files_router.storage,
        "path_exist",
        AsyncMock(return_value=(False, None)),
    ), patch.object(
        files_router.storage,
        "upload_file_from_path",
        AsyncMock(side_effect=FileExistsError()),
    ):
        response = _request("post", "/api/v3/files/create?path=/data/a")
    assert response.status_code == 409


def test_create_file_chmod_failure_does_not_delete():
    with patch.object(
        files_router.storage,
        "path_exist",
        AsyncMock(return_value=(False, None)),
    ), patch.object(
        files_router.storage, "upload_file_from_path", AsyncMock(return_value=None)
    ), patch.object(
        files_router.storage, "chmod", AsyncMock(return_value=False)
    ), patch.object(
        files_router.storage, "delete_path", AsyncMock(return_value=True)
    ) as delete:
        response = _request("post", "/api/v3/files/create?path=/data/a")
    assert response.status_code == 502
    assert not delete.called


def test_create_file_rejects_bad_mode_and_parent_path():
    assert _request(
        "post", "/api/v3/files/create?path=/data/a&mode=999"
    ).status_code == 400
    assert _request(
        "post", "/api/v3/files/create?path=/data/a&mode=4755"
    ).status_code == 400
    assert _request(
        "post", "/api/v3/files/create?path=/data/../etc/a"
    ).status_code == 400


def test_create_file_normalizes_leading_zero_mode():
    with patch.object(
        files_router.storage,
        "path_exist",
        AsyncMock(return_value=(False, None)),
    ), patch.object(
        files_router.storage, "upload_file_from_path", AsyncMock(return_value=None)
    ), patch.object(
        files_router.storage, "chmod", AsyncMock(return_value=True)
    ) as chmod:
        response = _request(
            "post", "/api/v3/files/create?path=/data/new.txt&mode=0644"
        )
    assert response.status_code == 201
    assert response.json()["mode"] == "644"
    assert chmod.await_args.kwargs["mode"] == "644"


def test_chmod_v3():
    with patch.object(
        files_router.storage, "chmod", AsyncMock(return_value=True)
    ) as chmod:
        response = _request(
            "post", "/api/v3/files/chmod?path=/data/a&mode=600"
        )
    assert response.status_code == 200
    assert response.json()["changed"] is True
    assert chmod.await_args.kwargs["fname"] == "/data/a"


def test_chmod_invalid_mode_is_400():
    response = _request("post", "/api/v3/files/chmod?path=/data/a&mode=abc")
    assert response.status_code == 400


def test_batch_delete_partial_results():
    calls = {
        "/data/a": True,
        "/data/b": False,
        "/data/c": PermissionError(),
    }

    async def fake_delete(name, username, mgm):
        result = calls[name]
        if isinstance(result, Exception):
            raise result
        return result

    async def fake_path_exist(name, username, **kwargs):
        return (True, files_router.PathType.FILE) if name == "/data/b" else (False, None)

    with patch.object(files_router.storage, "delete_path", fake_delete), patch.object(
        files_router.storage, "path_exist", fake_path_exist
    ):
        response = _request(
            "post",
            "/api/v3/files/delete",
            json={"paths": ["/data/a", "/data/b", "/data/c"]},
        )
    assert response.status_code == 200
    data = response.json()
    assert data["deleted"] == ["/data/a"]
    assert [item["path"] for item in data["errors"]] == ["/data/b", "/data/c"]
    assert data["errors"][0]["error"] == "delete failed"


def test_batch_delete_inner_timeout_is_not_deleted():
    async def fake_delete(name, username, mgm):
        if name == "/data/b":
            raise asyncio.TimeoutError()
        return True

    with patch.object(files_router.storage, "delete_path", fake_delete):
        response = _request(
            "post",
            "/api/v3/files/delete",
            json={"paths": ["/data/a", "/data/b"]},
        )
    data = response.json()
    assert data["deleted"] == ["/data/a"]
    assert data["errors"] == [{"path": "/data/b", "error": "delete timed out"}]


def test_batch_delete_body_path_is_not_url_decoded():
    with patch.object(
        files_router.storage, "delete_path", AsyncMock(return_value=True)
    ) as delete:
        response = _request(
            "post",
            "/api/v3/files/delete",
            json={"paths": ["/data/report%2Etxt"]},
        )
    assert response.status_code == 200
    assert response.json()["errors"][0]["error"] == "path contains encoded traversal"
    assert not delete.called


def test_batch_delete_expired_credentials_is_401():
    with patch.object(
        files_router.storage,
        "delete_path",
        AsyncMock(side_effect=TokenExpiredException("expired")),
    ):
        response = _request(
            "post", "/api/v3/files/delete", json={"paths": ["/data/a"]}
        )
    assert response.status_code == 401


def test_delete_body_limit():
    app = FastAPI()
    app.add_middleware(
        SmallBodyLimitMiddleware, path="/delete", limit=1024
    )

    @app.post("/delete")
    async def delete():
        return {"ok": True}

    client = TestClient(app)
    assert client.post("/delete", content=b"x" * 2048).status_code == 413


def test_batch_delete_limit_and_parent_path():
    response = _request(
        "post",
        "/api/v3/files/delete",
        json={"paths": ["/data/../etc/passwd"]},
    )
    assert response.status_code == 200
    assert response.json()["errors"][0]["error"] == "path must not contain '..'"

    response = _request(
        "post",
        "/api/v3/files/delete",
        json={"paths": [f"/data/{i}" for i in range(101)]},
    )
    assert response.status_code == 400
