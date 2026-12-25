import os
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.routers.v3 import files as files_router
from fastink.routers.v3 import jobs as jobs_router
from fastink.routers.v3.middleware import BearerAuthMiddleware
from fastink.storage.utils import PathType


def _principal(scopes=("jobs:read", "files:read")):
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
    app.include_router(jobs_router.router, prefix="/api/v3")
    app.include_router(files_router.router, prefix="/api/v3")
    return app


def _request(method, url, principal=None, **kwargs):
    async def fake_session(token):
        return principal or _principal()

    with patch("fastink.routers.v3.middleware.validate_session", fake_session):
        return getattr(TestClient(_app()), method)(
            url, headers={"Authorization": "Bearer test"}, **kwargs
        )


def test_job_types_v3():
    with patch.object(
        jobs_router,
        "list_job_type_capabilities",
        lambda: {"job_types": [{"name": "vscode"}], "clusters": ["slurm"]},
    ):
        response = _request("get", "/api/v3/jobs/types")
    assert response.status_code == 200
    assert response.json()["job_types"][0]["name"] == "vscode"


def test_prepare_job_v3():
    body = {"job_type": "vscode", "cluster_id": "slurm"}
    with patch.object(
        jobs_router,
        "prepare_job_request",
        lambda job_type, cluster_id, overrides: {
            "job_type": job_type,
            "cluster_id": cluster_id,
        },
    ):
        response = _request("post", "/api/v3/jobs/prepare", json=body)
    assert response.status_code == 200
    assert response.json()["cluster_id"] == "slurm"


def test_assoc_v3():
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router.hpc_get_user_assoc,
        "get_user_assoc",
        AsyncMock(return_value=("acct", "qos", "cpu")),
    ):
        response = _request("get", "/api/v3/jobs/assoc?cluster_id=slurm")
    assert response.status_code == 200
    assert response.json() == {
        "cluster": "slurm",
        "account": "acct",
        "qos": "qos",
        "partition": "cpu",
    }


def test_assoc_htcondor_is_501():
    response = _request("get", "/api/v3/jobs/assoc?cluster_id=htcondor")
    assert response.status_code == 501


def test_job_dir_v3():
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router,
        "get_config",
        lambda *args, **kwargs: "htcondor,slurm",
    ), patch.object(
        jobs_router,
        "get_user_jobs_dir",
        lambda username, uid, cluster_id: f"/ink/{cluster_id}",
    ):
        response = _request("get", "/api/v3/jobs/dir")
    assert response.status_code == 200
    assert response.json() == {
        "htcondor_jobs_dir": "/ink/htcondor",
        "slurm_jobs_dir": "/ink/slurm",
    }


def test_files_home_v3():
    response = _request("get", "/api/v3/files/home")
    assert response.status_code == 200
    assert response.json()["home"] == os.path.expanduser("~alice")


def test_files_list_recursive_is_deferred():
    response = _request("get", "/api/v3/files?path=/data&recursive=true")
    assert response.status_code == 501
    assert "recursive" in response.json()["detail"].lower()


def test_download_archive_v3():
    async def fake_stream(path):
        yield b"zipdata"

    with patch.object(files_router.storage, "fs_backend", "xrootd"), patch.object(
        files_router,
        "_path_exist",
        AsyncMock(return_value=(True, PathType.DIR)),
    ), patch.object(
        files_router.storage,
        "list_path",
        AsyncMock(return_value=[{"path": "/data/a", "size": 3}]),
    ), patch.object(
        files_router.storage, "build_archive", AsyncMock(return_value="/tmp/a.zip")
    ), patch.object(
        files_router.storage, "stream_archive", fake_stream
    ), patch.object(
        files_router, "get_config", lambda *args, **kwargs: 100
    ):
        response = _request("get", "/api/v3/files/download-archive?path=/data")
    assert response.status_code == 200
    assert response.content == b"zipdata"
    assert response.headers["content-type"].startswith("application/zip")


def test_download_archive_build_failure_is_not_200():
    with patch.object(files_router.storage, "fs_backend", "xrootd"), patch.object(
        files_router,
        "_path_exist",
        AsyncMock(return_value=(True, PathType.DIR)),
    ), patch.object(
        files_router.storage,
        "list_path",
        AsyncMock(return_value=[{"path": "/data/a", "size": 3}]),
    ), patch.object(
        files_router.storage,
        "build_archive",
        AsyncMock(side_effect=RuntimeError("Archive preparation failed")),
    ), patch.object(
        files_router, "get_config", lambda *args, **kwargs: 100
    ):
        response = _request("get", "/api/v3/files/download-archive?path=/data")
    assert response.status_code == 502
    assert "archive" in response.json()["detail"].lower()


def test_download_archive_rejects_traversal_name():
    with patch.object(files_router.storage, "fs_backend", "xrootd"), patch.object(
        files_router,
        "_path_exist",
        AsyncMock(return_value=(True, PathType.DIR)),
    ):
        response = _request(
            "get", "/api/v3/files/download-archive?path=/data&names=../secret"
        )
    assert response.status_code == 400
