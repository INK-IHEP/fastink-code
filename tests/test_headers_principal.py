"""Principal/header helpers used by every v2 router.

These cases survived the OIDC removal: v2 still sets a legacy principal from
Ink-Username/Ink-Token, and get_username/get_token must keep their contract.
"""

import asyncio

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from fastink.auth.principal import Principal, get_current_principal
from fastink.routers.headers import (
    UserValidationMiddleware,
    get_token,
    get_username,
    request_authenticated,
)
from fastink.routers.status import InkStatus

INK_HEADERS = {"Ink-Username": "alice", "Ink-Token": "ink-token"}


def _build_app():
    app = FastAPI()
    app.add_middleware(UserValidationMiddleware, skip_routers=[])

    @app.get("/api/protected")
    async def protected(request: Request):
        principal = getattr(request.state, "principal", None)
        return {
            "status": InkStatus.SUCCESS,
            "principal": None if principal is None else {
                "username": principal.username,
                "auth_method": principal.auth_method,
            },
        }

    return TestClient(app)


def test_legacy_ignores_authorization_header(monkeypatch):
    monkeypatch.setattr(
        "fastink.routers.headers.validate_token", lambda username, token: True
    )
    response = _build_app().get(
        "/api/protected",
        headers={**INK_HEADERS, "Authorization": "Bearer must-not-be-read"},
    )

    assert response.status_code == 200
    assert response.json()["status"] == InkStatus.SUCCESS
    assert response.json()["principal"]["username"] == "alice"


def test_legacy_sets_principal_with_auth_method_legacy(monkeypatch):
    monkeypatch.setattr(
        "fastink.routers.headers.validate_token", lambda username, token: True
    )

    response = _build_app().get("/api/protected", headers=INK_HEADERS)

    assert response.status_code == 200
    principal = response.json()["principal"]
    assert principal is not None, "legacy path must set request.state.principal"
    assert principal["username"] == "alice"
    assert principal["auth_method"] == "legacy"


def test_get_current_principal_requires_middleware_state():
    from starlette.requests import Request as StarletteRequest

    request = StarletteRequest({"type": "http", "headers": [], "state": {}})

    with pytest.raises(Exception) as error:
        get_current_principal(request)

    assert getattr(error.value, "status_code", None) == 401


def test_get_username_prefers_principal_over_header():
    request = Request({"type": "http", "headers": [(b"ink-username", b"mallory")], "state": {}})
    request.state.principal = Principal(
        username="alice", issuer="legacy", subject="alice", auth_method="legacy",
        credential_class="session",
    )
    assert get_username(request) == "alice"


def test_get_username_falls_back_to_ink_header_without_principal():
    request = Request({
        "type": "http",
        "headers": [(b"ink-username", b"bob"), (b"ink-token", b"tok")],
        "state": {},
    })
    assert get_username(request) == "bob"


def test_get_token_returns_ink_token_for_legacy_principal():
    request = Request({"type": "http", "headers": [(b"ink-token", b"legacy-token")], "state": {}})
    request.state.principal = Principal(
        username="alice", issuer="legacy", subject="alice", auth_method="legacy",
        credential_class="session",
    )
    assert get_token(request) == "legacy-token"


def test_get_token_falls_back_to_ink_token_without_principal():
    request = Request({"type": "http", "headers": [(b"ink-token", b"legacy-token")], "state": {}})
    assert get_token(request) == "legacy-token"


def test_get_token_keeps_legacy_contract_with_bearer_present():
    request = Request({
        "type": "http",
        "headers": [
            (b"authorization", b"Bearer unrelated"),
            (b"ink-token", b"legacy-token"),
        ],
        "state": {},
    })
    request.state.principal = Principal(
        username="alice", issuer="legacy", subject="alice", auth_method="legacy",
        credential_class="session",
    )
    assert get_token(request) == "legacy-token"


def test_get_token_returns_bearer_for_non_legacy_principal():
    request = Request({
        "type": "http",
        "headers": [(b"authorization", b"Bearer session-token")],
        "state": {},
    })
    request.state.principal = Principal(
        username="alice", issuer="session", subject="alice", auth_method="password",
        credential_class="session",
    )
    assert get_token(request) == "session-token"


def test_get_token_endpoint_ignores_query_param_when_principal_set(monkeypatch):
    from fastink.routers.v2.auth_manager import get_token as endpoint

    principal = Principal(
        username="alice", issuer="legacy", subject="alice", auth_method="legacy",
        credential_class="session",
    )
    request = type("R", (), {
        "state": type("S", (), {"principal": principal})(),
    })()

    called_with = []

    class FakeBackend:
        def get_token(self, username):
            called_with.append(username)
            return "tok"

    monkeypatch.setattr(
        "fastink.routers.v2.auth_manager.get_auth_backend", lambda: FakeBackend()
    )
    monkeypatch.setattr(
        "fastink.routers.v2.auth_manager.get_config",
        lambda *a, **kw: "krb5",
    )

    result = asyncio.run(endpoint(request, username="mallory"))

    assert called_with == ["alice"]
    assert result["status"] == InkStatus.SUCCESS


def test_request_authenticated_true_with_principal():
    request = Request({"type": "http", "headers": [], "state": {}})
    request.state.principal = Principal(
        username="alice", issuer="legacy", subject="alice", auth_method="legacy",
        credential_class="session",
    )
    assert request_authenticated(request) is True


def test_request_authenticated_false_without_principal():
    request = Request({"type": "http", "headers": [], "state": {}})
    assert request_authenticated(request) is False
