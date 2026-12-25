from pydantic import BaseModel, Field
from fastapi import APIRouter, Depends, HTTPException
import time
from starlette.concurrency import run_in_threadpool
from sqlalchemy.exc import SQLAlchemyError

from fastink.auth.scope_admin import (
    ScopeAuthorizationError, ScopeValidationError, edit_key_scopes, get_key_scopes,
)
from fastink.auth.principal import Principal, get_current_principal
from fastink.auth.account import AccountStatusUnavailable
from fastink.auth.scope_options import get_key_options
from fastink.auth.scopes import require_scope
from fastink.routers.v3.apikeys import _ensure_admin

router = APIRouter()


def _require_session_identity(principal):
    if not principal.user_id:
        raise HTTPException(
            status_code=401, detail="Reauthenticate to manage API key scopes"
        )


@router.get("/authz/key-options")
async def key_options(principal: Principal = Depends(get_current_principal)):
    try:
        return await get_key_options(principal)
    except AccountStatusUnavailable:
        raise HTTPException(status_code=503, detail="API key scope options unavailable")


@router.get("/authz/keys/{key_id}/scopes")
async def key_scopes(
    key_id: str,
    principal: Principal = require_scope("admin", user_only=True),
):
    _require_session_identity(principal)
    await _ensure_admin(principal)
    try:
        result = await run_in_threadpool(get_key_scopes, key_id, principal.user_id)
    except Exception:
        raise HTTPException(status_code=503, detail="API key scope store unavailable")
    if result is None:
        raise HTTPException(status_code=404, detail="API key not found")
    return result


class ScopeEdit(BaseModel):
    add: list[str] = Field(default_factory=list)
    remove: list[str] = Field(default_factory=list)
    reason: str = Field(min_length=1, max_length=1024)


@router.post("/authz/keys/{key_id}/scopes")
async def update_key_scopes(
    key_id: str,
    body: ScopeEdit,
    principal: Principal = require_scope("admin", user_only=True),
):
    _require_session_identity(principal)
    await _ensure_admin(principal)
    reason = body.reason.strip()
    if not reason:
        raise HTTPException(status_code=400, detail="reason is required")
    try:
        result = await run_in_threadpool(
            edit_key_scopes, key_id, body.add, body.remove, reason,
            principal.username, principal.user_id,
            actor_credential_class=principal.credential_class,
            actor_key_id=principal.key_id,
            deadline=time.monotonic() + 3.0,
        )
    except ScopeValidationError as error:
        raise HTTPException(status_code=400, detail=str(error))
    except ScopeAuthorizationError:
        raise HTTPException(status_code=403, detail="Admin permission required")
    except (RuntimeError, SQLAlchemyError, TimeoutError):
        raise HTTPException(status_code=503, detail="API key scope audit schema unavailable")
    except Exception:
        raise HTTPException(status_code=503, detail="API key scope store unavailable")
    if result is None:
        raise HTTPException(status_code=404, detail="API key not found")
    return result
