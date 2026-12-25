import time
import asyncio
import json
from functools import partial
from datetime import datetime, timedelta
import anyio
from sqlalchemy.exc import IntegrityError

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.concurrency import run_in_threadpool

from fastink.auth import permission as permission_mod
from fastink.auth import ratelimit
from fastink.auth import user as user_mod
from fastink.auth import common as auth_common
from fastink.auth.local_login import verify_local_login
from fastink.auth.backends.registry import get_auth_backend
from fastink.auth.principal import Principal, get_current_principal
from fastink.auth.scopes import require_scope
from fastink.auth.scope_registry import get_scope_definitions
from fastink.auth.session import (
    DEFAULT_ABSOLUTE_TTL,
    DEFAULT_IDLE_TTL,
    DEFAULT_SCOPES,
    create_session,
    revoke_session,
)
from fastink.common.config import get_config
from fastink.common.logger import logger

router = APIRouter(tags=["auth"])
USER_API_KEY_ISSUE_TIMEOUT = 3.0

def _cookie_config() -> dict:
    name = get_config("auth", "cookie_name", fallback="__Host-fastink_session")
    secure = bool(get_config("auth", "cookie_secure", fallback=True))
    if name.startswith("__Host-") and not secure:
        logger.warning("auth.cookie_secure=false with __Host- cookie name; forcing Secure")
        secure = True
    return {
        "enabled": bool(get_config("auth", "cookie_enabled", fallback=False)),
        "name": name,
        "samesite": get_config("auth", "cookie_samesite", fallback="Lax"),
        "secure": secure,
        "csrf_header": get_config("auth", "csrf_header", fallback="X-FastINK-CSRF"),
        "origins": get_config("auth", "origin_allowlist", fallback=[]) or [],
    }


def _is_web_login(request: Request) -> bool:
    return request.headers.get("x-fastink-client", "").lower() == "web"


def _check_web_origin(request: Request) -> None:
    origins = _cookie_config()["origins"]
    origin = request.headers.get("origin")
    if not origin or origin not in origins:
        raise HTTPException(status_code=403, detail="Origin is not allowed")


def _set_session_cookie(response: Response, token: str, ttl: int) -> None:
    cfg = _cookie_config()
    response.set_cookie(
        cfg["name"],
        token,
        max_age=ttl,
        httponly=True,
        secure=cfg["secure"],
        samesite=cfg["samesite"],
        path="/",
    )


def _cookie_secure(name: str, configured: bool) -> bool:
    return bool(configured) or name.startswith("__Host-")


def _delete_cookie(response: Response, name: str) -> None:
    cfg = _cookie_config()
    response.delete_cookie(
        name,
        path="/",
        secure=_cookie_secure(name, cfg["secure"]),
        httponly=True,
        samesite=cfg["samesite"],
    )


class LoginRequest(BaseModel):
    username: str
    password: str


class UnlockRequest(BaseModel):
    username: str
    ip: str | None = None


class UserApiKeyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=1, max_length=255)
    password: str = Field(min_length=1, max_length=1024)
    name: str = Field(min_length=1, max_length=256)
    scopes: list[str] | None = Field(
        default=None, max_length=256,
        description="Omitted or null selects basic_readonly; [] deliberately selects no data scopes.",
    )
    template: str | None = None
    template_version: int | None = Field(default=None, ge=1, strict=True)
    template_scopes: list[str] | None = Field(default=None, max_length=256)
    accept_template_subset: bool = False
    expires_in_days: int = Field(default=30, ge=1, le=365, strict=True)

    @field_validator("template_scopes")
    @classmethod
    def unique_template_scopes(cls, value):
        if value is not None and len(value) != len(set(value)):
            raise ValueError("template_scopes must not contain duplicates")
        return value


@router.post("/auth/apikey", status_code=201)
async def issue_user_api_key(body: UserApiKeyRequest, request: Request, response: Response):
    if _is_web_login(request) or "origin" in request.headers:
        _check_web_origin(request)
        csrf_header = _cookie_config()["csrf_header"]
        if request.headers.get(csrf_header) != "1":
            raise HTTPException(status_code=403, detail="CSRF validation failed")
    if body.template is None and (
        body.template_version is not None
        or body.template_scopes is not None
        or body.accept_template_subset
    ):
        raise HTTPException(
            status_code=400,
            detail="Template version, scopes, and subset consent require an explicit template",
        )
    if body.template is not None and (
        body.template_version is None or body.template_scopes is None
    ):
        raise HTTPException(
            status_code=400,
            detail="Explicit API key templates require a version and exact scopes",
        )
    name = body.name.strip()
    if not name or len(name) > 64:
        raise HTTPException(status_code=400, detail="Invalid API key name")
    if body.scopes is not None and body.template is not None:
        raise HTTPException(status_code=400, detail="Specify scopes or template, not both")
    if body.scopes is not None:
        definitions = {item.name: item for item in get_scope_definitions()}
        if len(body.scopes) != len(set(body.scopes)) or len(body.scopes) > len(definitions):
            raise HTTPException(status_code=400, detail="Too many API key scopes")
        if any(
            scope not in definitions
            or not definitions[scope].self_issue
            or "user_key" not in definitions[scope].credential_classes
            for scope in body.scopes
        ):
            raise HTTPException(status_code=400, detail="Invalid API key scope")
    ip = ratelimit.client_ip(request)
    user, username, _ = await verify_local_login(
        body.username,
        body.password,
        ip,
        check_account_status=True,
        config_getter=get_config,
        backend_getter=get_auth_backend,
    )
    try:
        if not isinstance(user, dict) or not user.get("id") or user.get("username") != username:
            raise RuntimeError("invalid canonical user record")
        template_name = template_version = None
        scopes = body.scopes
        deadline = time.monotonic() + USER_API_KEY_ISSUE_TIMEOUT
        if body.template is not None:
            from fastink.auth.scope_templates import apply_scope_template
            from fastink.auth.principal import Principal
            applied = await asyncio.wait_for(
                anyio.to_thread.run_sync(
                    partial(
                        apply_scope_template,
                        Principal(username=username, issuer="session", subject=username,
                                  credential_class="session"),
                        body.template, body.accept_template_subset,
                        expected_version=body.template_version,
                        expected_scopes=body.template_scopes,
                    ),
                    abandon_on_cancel=True,
                ),
                timeout=USER_API_KEY_ISSUE_TIMEOUT,
            )
            scopes = applied["scopes"]
            template_name, template_version = applied["name"], applied["version"]
        elif scopes is None:
            from fastink.auth.scope_templates import get_templates
            template = get_templates()[0]
            from fastink.auth.scope_templates import apply_scope_template
            from fastink.auth.principal import Principal
            applied = await asyncio.wait_for(
                anyio.to_thread.run_sync(
                    partial(
                        apply_scope_template,
                        Principal(username=username, issuer="session", subject=username,
                                  credential_class="session"),
                        template["name"], False,
                    ),
                    abandon_on_cancel=True,
                ),
                timeout=USER_API_KEY_ISSUE_TIMEOUT,
            )
            scopes = applied["scopes"]
            template_name, template_version = applied["name"], applied["version"]
        expires_at = datetime.utcnow() + timedelta(days=body.expires_in_days)
        token, record = await asyncio.wait_for(
            run_in_threadpool(
                auth_common.create_user_api_key,
                str(user["id"]),
                username,
                user.get("uid"),
                name,
                scopes,
                expires_at,
                template_name=template_name,
                template_version=template_version,
                deadline=deadline,
            ),
            timeout=max(0, deadline - time.monotonic()),
        )
    except IntegrityError:
        await run_in_threadpool(ratelimit.refund, ip, username)
        raise HTTPException(status_code=409, detail="API key name already exists")
    except json.JSONDecodeError:
        await run_in_threadpool(ratelimit.refund, ip, username)
        raise HTTPException(status_code=503, detail="API key store unavailable")
    except ValueError as error:
        await run_in_threadpool(ratelimit.refund, ip, username)
        raise HTTPException(status_code=409, detail=str(error))
    except Exception:
        await run_in_threadpool(ratelimit.refund, ip, username)
        raise HTTPException(status_code=503, detail="API key store unavailable")

    try:
        await run_in_threadpool(ratelimit.succeed, ip, username)
    except Exception:
        await run_in_threadpool(ratelimit.refund, ip, username)
    response.headers["Cache-Control"] = "no-store"
    return {"api_key": token, **record}


@router.post("/auth/login")
async def login(body: LoginRequest, request: Request, response: Response):
    if _is_web_login(request):
        if not _cookie_config()["enabled"]:
            raise HTTPException(
                status_code=501, detail="Browser cookie login is not enabled"
            )
        _check_web_origin(request)
    ip = ratelimit.client_ip(request)
    user, body.username, auth_type = await verify_local_login(
        body.username, body.password, ip,
        config_getter=get_config, backend_getter=get_auth_backend,
    )

    absolute_ttl, idle_ttl = DEFAULT_ABSOLUTE_TTL, DEFAULT_IDLE_TTL

    scopes = list(DEFAULT_SCOPES)
    try:
        if await run_in_threadpool(
            permission_mod.check_user_permission,
            username=body.username,
            permission="admin",
        ):
            scopes.append("admin")
    except Exception as error:
        logger.debug("Admin scope check failed for %s: %s", body.username, error)

    try:
        token, expires_in = await create_session(
            body.username,
            scopes,
            auth_type,
            user_id=user["id"],
            absolute_ttl=absolute_ttl,
            idle_ttl=idle_ttl,
        )
    except RuntimeError:
        await run_in_threadpool(ratelimit.refund, ip, body.username)
        raise HTTPException(
            status_code=503, detail="Authentication service unavailable"
        )
    await run_in_threadpool(ratelimit.succeed, ip, body.username)
    if _is_web_login(request):
        _set_session_cookie(response, token, absolute_ttl)
        return {
            "username": body.username,
            "scopes": scopes,
            "idle_ttl": idle_ttl,
            "absolute_ttl": absolute_ttl,
        }
    return {
        "access_token": token,
        "token_type": "Bearer",
        "expires_in": expires_in,
        "scope": " ".join(scopes),
    }


@router.post("/auth/unlock")
async def unlock(
    body: UnlockRequest,
    principal: Principal = require_scope("admin", user_only=True),
):
    try:
        body.username = ratelimit.normalize_login_username(body.username)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error))
    if body.ip:
        body.ip = body.ip.strip()
    try:
        allowed = await run_in_threadpool(
            permission_mod.check_user_permission,
            username=principal.username,
            permission="admin",
        )
    except Exception as error:
        logger.exception("admin permission check failed: %s", error)
        raise HTTPException(
            status_code=503, detail="Permission check unavailable"
        )
    if not allowed:
        raise HTTPException(status_code=403, detail="Admin permission required")
    unlocked = await run_in_threadpool(ratelimit.unlock, body.username, body.ip)
    if not unlocked:
        raise HTTPException(
            status_code=503, detail="Rate limit store unavailable"
        )
    return {"username": body.username, "unlocked": True}


@router.post("/auth/logout", status_code=204)
async def logout(request: Request, response: Response):
    authorization = request.headers.get("Authorization", "")
    if authorization.startswith("Bearer "):
        token = authorization[7:].strip()
        if token.startswith("ink_"):
            raise HTTPException(
                status_code=400,
                detail="API keys cannot be logged out; revoke via /api/v3/apikeys",
            )
        try:
            await revoke_session(token)
        except RuntimeError:
            raise HTTPException(
                status_code=503, detail="Authentication service unavailable"
            )
        return Response(status_code=204)

    cookie_name = _cookie_config()["name"]
    token = request.cookies.get(cookie_name)
    if token:
        try:
            await revoke_session(token)
        except RuntimeError:
            raise HTTPException(
                status_code=503, detail="Authentication service unavailable"
            )
        _delete_cookie(response, cookie_name)
        response.status_code = 204
        return response
    return Response(status_code=204)


@router.post("/auth/validate")
async def validate_token(request: Request):
    principal = get_current_principal(request)
    return {"valid": True, "username": principal.username}


@router.get("/auth/userinfo")
async def userinfo(request: Request):
    principal = get_current_principal(request)
    return {
        "sub": principal.subject,
        "preferred_username": principal.username,
        "groups": principal.groups or [],
        "scopes": principal.scopes or [],
    }


@router.get("/auth/permissions")
async def permissions(request: Request):
    principal = get_current_principal(request)
    return {
        "username": principal.username,
        "scopes": principal.scopes or [],
        "auth_method": principal.auth_method,
    }

@router.get("/auth/context")
async def context(request: Request):
    principal = get_current_principal(request)
    retry_after = await run_in_threadpool(ratelimit.reserve_context, principal.username)
    if retry_after is not None:
        raise HTTPException(
            status_code=429,
            detail="Too many context requests",
            headers={"Retry-After": str(retry_after)},
        )
    try:
        permissions = await run_in_threadpool(
            permission_mod.query_user_permissions, username=principal.username
        )
    except Exception:
        logger.exception("v3 context permission query failed for %s", principal.username)
        raise HTTPException(status_code=503, detail="Permission service unavailable")
    if not permissions:
        raise HTTPException(status_code=404, detail="No permissions found")
    try:
        is_admin = await run_in_threadpool(
            permission_mod.check_user_permission,
            username=principal.username,
            permission="admin",
        )
    except Exception:
        is_admin = False
    return {
        "username": principal.username,
        "scopes": principal.scopes or [],
        "auth_method": principal.auth_method,
        "permissions": permissions,
        "default": permissions[0],
        "identity": ["admin", "user"] if is_admin else ["user"],
        "effective_at": int(time.time()),
    }
