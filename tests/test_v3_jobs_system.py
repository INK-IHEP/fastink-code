from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.routers.v3 import jobs as jobs_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


def test_system_jobs_v3():
    app = FastAPI()
    app.add_middleware(BearerAuthMiddleware, public_paths=[])
    app.include_router(jobs_router.router, prefix="/api/v3")

    async def fake_session(token):
        return Principal(
            username="alice",
            issuer="session",
            subject="alice",
            auth_method="krb5",
            scopes=["jobs:read"],
            credential_class="session",
        )

    with patch(
        "fastink.routers.v3.middleware.validate_session", fake_session
    ), patch.object(
        jobs_router.htc_system_jobs,
        "get_system_jobs",
        AsyncMock(return_value=[{"cluster": "htcondor", "total": 1}]),
    ):
        response = TestClient(app).get(
            "/api/v3/jobs/system", headers={"Authorization": "Bearer test"}
        )
    assert response.status_code == 200
    assert response.json()["job_total_list"][0]["cluster"] == "htcondor"
