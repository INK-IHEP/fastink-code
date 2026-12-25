from fastapi import FastAPI
from fastapi.testclient import TestClient

from fastink.routers.status import InkStatus
from fastink.routers.v2 import auth_manager


def _app():
    app = FastAPI()
    app.include_router(auth_manager.router, prefix="/api/v2/auth")
    return app


def _call(monkeypatch, add_error):
    calls = []

    monkeypatch.setattr(auth_manager.user, "get_user", lambda **kwargs: None)
    monkeypatch.setattr(auth_manager, "get_config", lambda *args, **kwargs: "password")

    def add_user(**kwargs):
        raise add_error

    monkeypatch.setattr(auth_manager.user, "add_user", add_user)
    monkeypatch.setattr(auth_manager.ratelimit, "reserve", lambda ip, user: None)
    monkeypatch.setattr(
        auth_manager.ratelimit, "refund", lambda ip, user: calls.append(user)
    )

    response = TestClient(_app()).post(
        "/api/v2/auth/create_and_get_token",
        json={"username": " new-user ", "password": "wrong"},
    )
    return response, calls


def test_v2_bad_password_on_new_user_keeps_reservation(monkeypatch):
    response, calls = _call(monkeypatch, ValueError("bad credentials"))
    assert response.status_code == 200
    assert response.json()["status"] == InkStatus.USER_CREATION_FAILURE
    assert calls == []


def test_v2_provisioning_service_error_refunds(monkeypatch):
    response, calls = _call(monkeypatch, RuntimeError("db down"))
    assert response.status_code == 200
    assert response.json()["status"] == InkStatus.USER_CREATION_FAILURE
    assert calls == ["new-user"]


def test_token_endpoints_fail_before_credentials_when_rate_limit_unavailable(monkeypatch):
    calls = []

    def unavailable(*args, **kwargs):
        raise RuntimeError("rate limit store unavailable")

    monkeypatch.setattr(auth_manager.ratelimit, "reserve", unavailable)
    monkeypatch.setattr(auth_manager.ratelimit, "normalize_login_username", lambda name: name)
    monkeypatch.setattr(auth_manager.ratelimit, "client_ip", lambda request: "127.0.0.1")
    monkeypatch.setattr(auth_manager.user, "get_user", lambda **kwargs: calls.append("lookup"))
    monkeypatch.setattr(auth_manager.user, "add_user", lambda **kwargs: calls.append("provision"))
    monkeypatch.setattr(auth_manager, "get_auth_backend", lambda *args: calls.append("backend"))
    client = TestClient(_app())

    for endpoint in ("create_token", "create_and_get_token"):
        response = client.post(
            f"/api/v2/auth/{endpoint}",
            json={"username": "alice", "password": "secret"},
        )
        assert response.status_code == 200
        assert response.json() == {
            "status": InkStatus.TOKEN_CREATION_FAILURE,
            "msg": "Authentication service unavailable",
            "data": None,
        }
    assert calls == []
