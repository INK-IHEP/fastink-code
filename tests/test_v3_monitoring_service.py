from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.routers.v3 import apps as apps_router
from fastink.routers.v3 import monitoring as monitoring_router
from fastink.routers.v3 import service as service_router
from fastink.routers.v3 import status as status_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


def _principal(scopes=("monitoring:read", "service:openclaw", "files:read", "files:write")):
    return Principal(
        username="alice",
        issuer="session",
        subject="alice",
        auth_method="krb5",
        scopes=list(scopes),
        credential_class="session",
    )


def _app(*routers, public_paths=None):
    app = FastAPI()
    app.add_middleware(BearerAuthMiddleware, public_paths=public_paths or [])
    for router in routers:
        app.include_router(router.router, prefix="/api/v3")
    return app


def _request(app, method, url, principal=None, **kwargs):
    async def fake_session(token):
        return principal or _principal()

    with patch("fastink.routers.v3.middleware.validate_session", fake_session):
        headers = {"Authorization": "Bearer test"} if principal is not False else {}
        return getattr(TestClient(app), method)(url, headers=headers, **kwargs)


def test_status_is_public():
    app = _app(
        status_router,
        public_paths=["/api/v3/status", "/api/v3/status/fs-health"],
    )
    with patch.object(
        status_router,
        "_load_status_data",
        AsyncMock(return_value={"probes": [], "last_run": 0}),
    ):
        response = _request(app, "get", "/api/v3/status?limit=5", principal=False)
    assert response.status_code == 200
    assert response.json()["prober_stale"] is True


def test_fs_health_is_public_aggregate():
    app = _app(
        status_router,
        public_paths=["/api/v3/status/fs-health"],
    )
    with patch.object(
        status_router, "get_config_paths", return_value=["/data1", "/data2"]
    ), patch.object(
        status_router,
        "_check_fs_paths",
        return_value={
            "all_ok": False,
            "paths": [
                {"path": "/data1", "ok": True, "reason": ""},
                {"path": "/data2", "ok": False, "reason": "missing"},
            ],
        },
    ):
        response = _request(
            app, "get", "/api/v3/status/fs-health", principal=False
        )
    assert response.status_code == 200
    assert response.json() == {
        "total": 2,
        "healthy": 1,
        "unhealthy": 1,
        "all_ok": False,
    }


def test_monitoring_statistics_and_stackjobs():
    plugin = SimpleNamespace(
        get_cluster_stack_data=AsyncMock(return_value={"nodes": 2}),
    )
    app = _app(monitoring_router)
    with patch.object(
        monitoring_router, "get_config", return_value="test.plugin"
    ), patch.object(
        monitoring_router, "_resolve_app_plugin_module", return_value=plugin
    ):
        stats = _request(
            app,
            "get",
            "/api/v3/monitoring/jobs/statistics?cluster_id=slurm",
        )
    with patch.object(
        monitoring_router,
        "get_job_stack_data",
        AsyncMock(return_value={"vscode": {"1761609600:1761611400": 1}}),
    ):
        stacks = _request(app, "get", "/api/v3/monitoring/stackjobs")
    assert stats.status_code == 200
    assert stats.json() == {"nodes": 2}
    assert stacks.status_code == 200
    assert stacks.json() == {"vscode": {"1761609600:1761611400": 1}}


def test_monitoring_statistics_without_plugin_is_null():
    app = _app(monitoring_router)
    with patch.object(monitoring_router, "get_config", return_value=""):
        response = _request(
            app,
            "get",
            "/api/v3/monitoring/jobs/statistics?cluster_id=slurm",
        )
    assert response.status_code == 200
    assert response.json() is None


def test_monitoring_requires_scope():
    app = _app(monitoring_router)
    response = _request(
        app,
        "get",
        "/api/v3/monitoring/stackjobs",
        principal=_principal(scopes=("jobs:read",)),
    )
    assert response.status_code == 403


def test_service_rootfile_and_monitor_urls():
    app = _app(service_router)
    with patch.object(
        service_router, "access_rootfile", AsyncMock(return_value="https://root")
    ), patch.object(
        service_router, "get_monitor_url", return_value="https://monitor"
    ), patch.object(
        service_router, "get_job_monitor_url", return_value="https://job-monitor"
    ):
        root = _request(
            app,
            "post",
            "/api/v3/service/access_rootfile",
            json={"workdir": "/data", "filename": "a.root"},
        )
        monitor = _request(app, "get", "/api/v3/service/monitor-url")
        job = _request(
            app, "post", "/api/v3/service/jobs-monitor-url", json={"job_id": 7}
        )
    assert root.json() == {"url": "https://root"}
    assert monitor.json() == {"url": "https://monitor"}
    assert job.json() == {"url": "https://job-monitor"}


def test_rootfile_empty_workdir_is_422():
    app = _app(service_router)
    response = _request(
        app,
        "post",
        "/api/v3/service/access_rootfile",
        json={"workdir": "   ", "filename": "a.root"},
    )
    assert response.status_code == 422


def test_openclaw_endpoints():
    app = _app(service_router)
    with patch.object(
        service_router, "get_openclaw_template", AsyncMock(return_value={"a": 1})
    ), patch.object(
        service_router, "sync_openclaw_models", AsyncMock(return_value={"b": 2})
    ), patch.object(
        service_router, "ensure_code_datadir", AsyncMock(return_value={"c": 3})
    ):
        template = _request(app, "get", "/api/v3/service/openclaw/template")
        sync = _request(
            app,
            "post",
            "/api/v3/service/openclaw/sync-models",
            json={
                "base_url": "https://api",
                "api_key": "key",
                "api_name": "name",
                "add_experiment_data": False,
                "model_id": "m",
            },
        )
        datadir = _request(app, "post", "/api/v3/service/code/ensure-datadir")
    assert template.json() == {"a": 1}
    assert sync.json() == {"b": 2}
    assert datadir.json() == {"c": 3}


def test_drawio_create_requires_write_scope():
    app = _app(apps_router)
    with patch.object(
        apps_router.drawio, "draw", AsyncMock(return_value=HTMLResponse("ok"))
    ):
        allowed = _request(
            app, "get", "/api/v3/apps/drawio?TargetPath=/data/a.drawio&create=true"
        )
        denied = _request(
            app,
            "get",
            "/api/v3/apps/drawio?TargetPath=/data/a.drawio&create=true",
            principal=_principal(scopes=("files:read",)),
        )
    assert allowed.status_code == 200
    assert denied.status_code == 403
