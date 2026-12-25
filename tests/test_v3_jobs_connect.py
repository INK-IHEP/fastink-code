from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.exc import NoResultFound

from fastink.auth.principal import Principal
from fastink.routers.v3 import jobs as jobs_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


def _principal(scopes=("jobs:read", "jobs:connect")):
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
    return app


def _request(url, principal=None):
    async def fake_session(token):
        return principal or _principal()

    with patch("fastink.routers.v3.middleware.validate_session", fake_session):
        return TestClient(_app()).get(
            url, headers={"Authorization": "Bearer test"}
        )


class FakeApp:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    async def connect(self, job_id, uid, cluster_id):
        self.calls.append((job_id, uid, cluster_id))
        if self.error:
            raise self.error
        if self.result is not None:
            return self.result
        return SimpleNamespace(
            to_response=lambda jid: {"host": "node1", "jobId": jid}
        )


def test_connect_job_v3():
    fake = FakeApp()
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 200
    assert response.json()["host"] == "node1"
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["pragma"] == "no-cache"
    assert fake.calls == [(123, 123, "slurm")]


def test_connect_unowned_job_is_404_and_does_not_connect():
    fake = FakeApp()
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", side_effect=NoResultFound()
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 404
    assert fake.calls == []


def test_connect_rejects_job_type_mismatch():
    fake = FakeApp()
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("jupyter", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 400
    assert fake.calls == []


def test_connect_requires_scope():
    response = _request(
        "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm",
        _principal(scopes=("jobs:read",)),
    )
    assert response.status_code == 403


def test_connect_rejects_non_numeric_or_zero_job_id():
    for job_id in ("not-a-number", "0"):
        response = _request(
            f"/api/v3/jobs/{job_id}/connect?job_type=vscode&cluster_id=slurm"
        )
        assert response.status_code == 400


def test_connect_unknown_app_is_400():
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: None):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 400


def test_connect_app_500_is_502():
    fake = FakeApp(error=HTTPException(status_code=500, detail="not ready"))
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 502


def test_connect_app_4xx_is_preserved():
    fake = FakeApp(error=HTTPException(status_code=409, detail="not running"))
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 409


def test_connect_downstream_failure_is_502():
    fake = FakeApp(error=RuntimeError("boom"))
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 502


def test_connect_bad_app_result_is_502():
    fake = FakeApp(result=None)
    fake.result = None
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        # result is None -> the FakeApp returns its default valid object; force
        # a broken object explicitly
        fake.result = object()
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 502


def test_connect_maps_not_implemented_to_501():
    fake = FakeApp(error=NotImplementedError())
    with patch.object(jobs_router, "change_username_to_uid", lambda name: 123), patch.object(
        jobs_router, "get_job_info", lambda *args: ("vscode", "RUNNING", 0, 0)
    ), patch.object(jobs_router.computing_registry, "try_get", lambda name: fake):
        response = _request(
            "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm"
        )
    assert response.status_code == 501


def test_jobs_connect_scope_not_grantable_to_api_keys():
    from fastink.routers.v3.apikeys import KNOWN_SCOPES

    assert "jobs:connect" not in KNOWN_SCOPES


def test_jobs_list_filters_cancelled_before_pagination():
    fake = SimpleNamespace(
        query_job=AsyncMock(
            return_value=[
                {"jobId": "1", "jobStatus": "CANCELLED by 123"},
                {"jobId": "2", "jobStatus": "RUNNING"},
                {"jobId": "3", "jobStatus": "COMPLETED"},
            ]
        )
    )
    with patch.object(jobs_router, "get_scheduler", lambda *args: fake):
        response = _request("/api/v3/jobs?cluster_id=slurm&page=2&limit=1")
    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 2
    assert [job["jobId"] for job in data["jobs"]] == ["3"]


def test_connect_api_key_is_forbidden():
    key_principal = Principal(
        username="service:monitor",
        issuer="apikey",
        subject="service:monitor",
        auth_method="apikey",
        scopes=["jobs:connect"],
        credential_class="service_key",
    )
    response = _request(
        "/api/v3/jobs/123/connect?job_type=vscode&cluster_id=slurm",
        key_principal,
    )
    assert response.status_code == 403
