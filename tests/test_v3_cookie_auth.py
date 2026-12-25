from unittest.mock import AsyncMock, Mock, patch

import base64
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal
from fastink.routers.v3 import auth as auth_router
from fastink.routers.v3.middleware import BearerAuthMiddleware


@pytest.fixture
def cookie_config():
    def fake_get(section, option, fallback=None):
        values = {
            ("auth", "cookie_enabled"): True,
            ("auth", "cookie_name"): "__Host-fastink_session",
            ("auth", "cookie_samesite"): "Lax",
            ("auth", "cookie_secure"): False,
            ("auth", "csrf_header"): "X-FastINK-CSRF",
            ("auth", "origin_allowlist"): ["http://test"],
        }
        return values.get((section, option), fallback)

    return fake_get


@pytest.fixture
def app():
    app = FastAPI()
    app.add_middleware(
        BearerAuthMiddleware,
        public_paths=[
            "/api/v3/auth/login",
        ],
    )
    app.include_router(auth_router.router, prefix="/api/v3")
    return app


@pytest.fixture(autouse=True)
def allow_context(monkeypatch):
    monkeypatch.setattr(auth_router.ratelimit, "reserve_context", lambda username: None)


def _principal(scopes=("jobs:read",)):
    return Principal(
        username="alice",
        issuer="session",
        subject="alice",
        auth_method="password",
        scopes=list(scopes),
        credential_class="session",
    )


def test_login_web_sets_cookie(app, cookie_config):
    canonical_user = {"id": "bfce17b4-2cd1-4216-ac0c-9cbd6f1710bb", "username": "alice"}

    async def fake_session(username, scopes, auth_method, **kwargs):
        return "cookie-token", 43200

    with patch.object(auth_router, "get_config", cookie_config), patch.object(
        auth_router, "create_session", AsyncMock(side_effect=fake_session)
    ), patch.object(auth_router, "ratelimit") as rl, patch.object(
        auth_router, "get_auth_backend"
    ) as backend, patch.object(
        auth_router.user_mod, "get_user", return_value=canonical_user
    ), patch.object(
        auth_router.permission_mod, "check_user_permission", return_value=False
    ):
        rl.normalize_login_username.return_value = "alice"
        rl.client_ip.return_value = "127.0.0.1"
        rl.reserve.return_value = None
        backend.return_value.create_token.return_value = {"token": "ok"}

        response = TestClient(app).post(
            "/api/v3/auth/login",
            json={"username": "alice", "password": "x"},
            headers={"X-FastINK-Client": "web", "Origin": "http://test"},
        )
    assert response.status_code == 200
    assert "access_token" not in response.json()
    cookie = response.headers["set-cookie"]
    assert cookie.startswith("__Host-fastink_session=cookie-token")
    assert "HttpOnly" in cookie
    assert "SameSite=Lax" in cookie
    assert "Path=/" in cookie
    assert "Max-Age=604800" in cookie


def test_login_web_without_origin_is_403(app, cookie_config):
    canonical_user = {"id": "bfce17b4-2cd1-4216-ac0c-9cbd6f1710bb", "username": "alice"}

    with patch.object(auth_router, "get_config", cookie_config), patch.object(
        auth_router, "create_session", AsyncMock(return_value=("token", 43200))
    ), patch.object(auth_router, "ratelimit") as rl, patch.object(
        auth_router, "get_auth_backend"
    ) as backend, patch.object(
        auth_router.user_mod, "get_user", return_value=canonical_user
    ), patch.object(
        auth_router.permission_mod, "check_user_permission", return_value=False
    ):
        rl.normalize_login_username.return_value = "alice"
        rl.client_ip.return_value = "127.0.0.1"
        rl.reserve.return_value = None
        backend.return_value.create_token.return_value = {"token": "ok"}
        response = TestClient(app).post(
            "/api/v3/auth/login",
            json={"username": "alice", "password": "x"},
            headers={"X-FastINK-Client": "web"},
        )
    assert response.status_code == 403


def test_cookie_get_and_mutation_csrf(app, cookie_config):
    async def fake_validate(token):
        return _principal()

    @app.get("/api/v3/ping")
    async def ping():
        return {"ok": True}

    @app.post("/api/v3/ping")
    async def post_ping():
        return {"ok": True}

    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        assert client.get("/api/v3/ping").status_code == 200
        assert client.post("/api/v3/ping").status_code == 403
        assert (
            client.post(
                "/api/v3/ping",
                headers={"Origin": "http://test", "X-FastINK-CSRF": "1"},
            ).status_code
            == 200
        )


def test_cookie_and_bearer_conflict_and_api_key_cookie(app, cookie_config):
    async def fake_validate(token):
        return None

    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.get(
            "/api/v3/auth/userinfo", headers={"Authorization": "Bearer other"}
        )
        assert response.status_code == 401
        client.cookies.set("__Host-fastink_session", "ink_apikey")
        response = client.get("/api/v3/auth/userinfo")
        assert response.status_code == 401


def test_context_maps_platform_permissions(app, cookie_config):
    async def fake_validate(token):
        return _principal()

    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ), patch.object(
        auth_router.permission_mod,
        "query_user_permissions",
        return_value=["AlmaLinux9", "cpu"],
    ), patch.object(
        auth_router.permission_mod, "check_user_permission", return_value=True
    ):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.get("/api/v3/auth/context")
    assert response.status_code == 200
    data = response.json()
    assert data["default"] == "AlmaLinux9"
    assert data["identity"] == ["admin", "user"]
    assert data["scopes"] == ["jobs:read"]


def test_context_rate_limited_before_permission_queries(app, cookie_config, monkeypatch):
    async def fake_validate(token):
        return _principal()

    query = Mock()
    reserve = Mock(return_value=30)
    monkeypatch.setattr(auth_router.ratelimit, "reserve_context", reserve)
    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ), patch.object(auth_router.permission_mod, "query_user_permissions", query):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.get("/api/v3/auth/context")
    assert response.status_code == 429
    assert response.headers["retry-after"] == "30"
    reserve.assert_called_once_with("alice")
    query.assert_not_called()


def test_context_allowed_passes_principal_username(app, cookie_config, monkeypatch):
    async def fake_validate(token):
        return _principal()

    reserve = Mock(return_value=None)
    monkeypatch.setattr(auth_router.ratelimit, "reserve_context", reserve)
    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ), patch.object(
        auth_router.permission_mod,
        "query_user_permissions",
        return_value=["AlmaLinux9"],
    ), patch.object(auth_router.permission_mod, "check_user_permission", return_value=False):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.get("/api/v3/auth/context")
    assert response.status_code == 200
    reserve.assert_called_once_with("alice")


def test_logout_deletes_cookie(app, cookie_config):
    async def fake_validate(token):
        return _principal()

    with patch(
        "fastink.routers.v3.middleware.get_config", cookie_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ), patch.object(auth_router, "revoke_session", AsyncMock()):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.post(
            "/api/v3/auth/logout",
            headers={"Origin": "http://test", "X-FastINK-CSRF": "1"},
        )
    assert response.status_code == 204
    cookie = response.headers["set-cookie"]
    assert cookie.startswith("__Host-fastink_session=")
    assert "expires=" in cookie.lower() or "max-age=0" in cookie.lower()







def test_logout_cookie_delete_preserves_secure_flag(app):
    def secure_config(section, option, fallback=None):
        values = {
            ("auth", "cookie_enabled"): True,
            ("auth", "cookie_name"): "__Host-fastink_session",
            ("auth", "cookie_samesite"): "Lax",
            ("auth", "cookie_secure"): True,
            ("auth", "csrf_header"): "X-FastINK-CSRF",
            ("auth", "origin_allowlist"): ["http://test"],
        }
        return values.get((section, option), fallback)

    async def fake_validate(token):
        return _principal()

    with patch(
        "fastink.routers.v3.middleware.get_config", secure_config
    ), patch(
        "fastink.routers.v3.middleware.validate_session", fake_validate
    ), patch.object(auth_router, "revoke_session", AsyncMock()):
        client = TestClient(app)
        client.cookies.set("__Host-fastink_session", "token")
        response = client.post(
            "/api/v3/auth/logout",
            headers={"Origin": "http://test", "X-FastINK-CSRF": "1"},
        )
    assert response.status_code == 204
    assert "Secure" in response.headers["set-cookie"]










def test_login_web_disabled_or_bad_origin_creates_no_session(app, cookie_config):
    def disabled(section, option, fallback=None):
        if (section, option) == ("auth", "cookie_enabled"):
            return False
        return cookie_config(section, option, fallback)

    async def fake_session(username, scopes, auth_method, **kwargs):
        return "token", 43200

    create = AsyncMock(side_effect=fake_session)
    with patch.object(auth_router, "get_config", disabled), patch.object(
        auth_router, "create_session", create
    ):
        response = TestClient(app).post(
            "/api/v3/auth/login",
            json={"username": "alice", "password": "x"},
            headers={"X-FastINK-Client": "web", "Origin": "http://test"},
        )
    assert response.status_code == 501
    assert not create.called

    with patch.object(auth_router, "get_config", cookie_config), patch.object(
        auth_router, "create_session", create
    ):
        response = TestClient(app).post(
            "/api/v3/auth/login",
            json={"username": "alice", "password": "x"},
            headers={"X-FastINK-Client": "web"},
        )
    assert response.status_code == 403
    assert not create.called



def test_host_prefixed_cookie_forces_secure(app):
    canonical_user = {"id": "bfce17b4-2cd1-4216-ac0c-9cbd6f1710bb", "username": "alice"}

    def insecure_config(section, option, fallback=None):
        values = {
            ("auth", "cookie_enabled"): True,
            ("auth", "cookie_name"): "__Host-fastink_session",
            ("auth", "cookie_samesite"): "Lax",
            ("auth", "cookie_secure"): False,
            ("auth", "csrf_header"): "X-FastINK-CSRF",
            ("auth", "origin_allowlist"): ["http://test"],
        }
        return values.get((section, option), fallback)

    async def fake_session(username, scopes, auth_method, **kwargs):
        return "cookie-token", 43200

    with patch.object(auth_router, "get_config", insecure_config), patch.object(
        auth_router, "create_session", AsyncMock(side_effect=fake_session)
    ), patch.object(auth_router, "ratelimit") as rl, patch.object(
        auth_router, "get_auth_backend"
    ) as backend, patch.object(
        auth_router.user_mod, "get_user", return_value=canonical_user
    ), patch.object(
        auth_router.permission_mod, "check_user_permission", return_value=False
    ):
        rl.normalize_login_username.return_value = "alice"
        rl.client_ip.return_value = "127.0.0.1"
        rl.reserve.return_value = None
        backend.return_value.create_token.return_value = {"token": "ok"}
        response = TestClient(app).post(
            "/api/v3/auth/login",
            json={"username": "alice", "password": "x"},
            headers={"X-FastINK-Client": "web", "Origin": "http://test"},
        )
    assert "Secure" in response.headers["set-cookie"]









def test_auth_router_has_no_sso_routes(app):
    from fastink.common.plugin_interface import PluginManager
    from fastink.main import app as main_app

    paths = {
        path for _, _, path in PluginManager._collect_effective_routes(app.routes)
    }
    assert "/api/v3/auth/sso/start" not in paths
    assert "/api/v3/auth/sso/callback" not in paths
    main_paths = {
        path for _, _, path in PluginManager._collect_effective_routes(main_app.routes)
    }
    assert "/api/v3/auth/sso/start" not in main_paths
    assert "/api/v3/auth/sso/callback" not in main_paths
