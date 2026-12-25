"""Validation for database-backed user API keys."""
import hashlib
import json
import asyncio
import logging
from datetime import datetime

from starlette.concurrency import run_in_threadpool

from fastink.auth import common
from fastink.auth.account import read_account_status_bounded
from fastink.auth.principal import Principal
from fastink.auth.scope_registry import get_scope_definitions

PREFIX = "ink_user_"
logger = logging.getLogger(__name__)


def _lookup(digest):
    row = common.get_user_api_key_by_digest(digest)
    if row is None:
        return None
    scopes = row["scopes"]
    if not isinstance(scopes, list) or any(type(scope) is not str for scope in scopes):
        raise RuntimeError("corrupt user API key scopes")
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    effective_scopes = []
    for scope in scopes:
        definition = definitions.get(scope)
        if (definition is None or not definition.enabled
                or "user_key" not in definition.credential_classes):
            logger.warning("Ignoring unavailable scope %r on user API key", scope)
            continue
        effective_scopes.append(scope)
    if row["revoked_at"] is not None or row["expires_at"] <= datetime.utcnow():
        return None
    return row["username"], row["user_id"], row["key_id"], effective_scopes


async def validate_user_api_key(token: str) -> Principal | None:
    if not token.startswith(PREFIX):
        return None
    if len(token) <= len(PREFIX) + 42:
        return None
    try:
        identity = await asyncio.wait_for(
            run_in_threadpool(_lookup, hashlib.sha256(token.encode()).hexdigest()),
            timeout=2.0,
        )
    except Exception as error:
        if isinstance(error, RuntimeError):
            raise
        raise RuntimeError("user API key database unavailable") from error
    if identity is None:
        return None
    username, user_id, key_id, scopes = identity
    try:
        status = await read_account_status_bounded(username)
    except Exception as error:
        raise RuntimeError("account status unavailable") from error
    if status.get("account_valid") is False:
        return None
    if type(status.get("account_valid")) is not bool or type(status.get("password_valid")) is not bool:
        raise RuntimeError("malformed account status")
    return Principal(username=username, issuer="user_apikey", subject=user_id,
                     auth_method="apikey", scopes=scopes,
                     credential_class="user_key", user_id=user_id, key_id=key_id)
