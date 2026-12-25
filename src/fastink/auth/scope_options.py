"""Build current user-key scope options from source declarations and grants."""
import importlib

import asyncio
import anyio
from sqlalchemy.exc import NoResultFound

from fastink.auth import permission
from fastink.auth.account import AccountStatusUnavailable, read_account_status_bounded
from fastink.auth.scope_registry import get_scope_definitions


TEMPLATES = (
    {"name": "basic_readonly", "version": 1,
     "scopes": ["jobs:read", "files:read", "monitoring:read"]},
)


def _has_scope_grant(principal, scope, session=None, *, prelocked=False, cache=None):
    key = (scope.grant_policy, scope.permission)
    if cache is not None and key in cache:
        return cache[key]

    if scope.grant_policy == "account":
        result = True
    elif scope.grant_policy == "bes_user":
        try:
            auth = importlib.import_module("ihep_plugin.bes.auth")
        except ImportError:
            result = False
        else:
            if prelocked and session is not None:
                result = bool(auth.is_bes_user(
                    principal.username, session=session, prelocked=True
                ))
            elif session is not None:
                result = bool(auth.is_bes_user(
                    principal.username, session=session, read_only=True
                ))
            else:
                result = bool(auth.is_bes_user(
                    principal.username, read_only=True
                ))
    elif scope.grant_policy == "bes_admin":
        try:
            auth = importlib.import_module("ihep_plugin.bes.auth")
        except ImportError:
            result = False
        else:
            if prelocked and session is not None:
                result = bool(auth.is_bes_admin(
                    principal.username, session=session, prelocked=True
                ))
            elif session is not None:
                result = bool(auth.is_bes_admin(
                    principal.username, session=session, read_only=True
                ))
            else:
                result = bool(auth.is_bes_admin(
                    principal.username, read_only=True
                ))
    elif scope.grant_policy == "admin":
        if session is not None and not prelocked:
            result = permission.check_user_permission_for_read(
                principal.username, "admin", session=session
            )
        elif session is None:
            result = permission.check_user_permission(principal.username, "admin")
        else:
            result = permission.check_user_permission_for_issuance(
                principal.username, "admin", session=session
            )
    elif scope.permission:
        if session is not None and not prelocked:
            result = permission.check_user_permission_for_read(
                principal.username, scope.permission, session=session
            )
        elif session is None:
            result = permission.check_user_permission(
                principal.username, scope.permission
            )
        else:
            result = permission.check_user_permission_for_issuance(
                principal.username, scope.permission, session=session
            )
    else:
        result = False
    result = bool(result)
    if cache is not None:
        cache[key] = result
    return result


def _build_key_options(principal, account_reason):
    definitions = get_scope_definitions()
    identity = principal.username
    options = []
    grant_cache = {}
    for scope in definitions:
        reason = None
        if principal.credential_class == "service_key":
            reason = "Service credentials cannot access user resources"
        elif account_reason:
            reason = account_reason
        elif "user_key" not in scope.credential_classes:
            reason = "Credential class is not allowed"
        elif not scope.enabled:
            reason = scope.reason or "Scope is disabled"
        elif not scope.self_issue:
            reason = scope.reason or "Self-service issuance is not allowed"
        else:
            try:
                if not _has_scope_grant(principal, scope, cache=grant_cache):
                    reason = "Current user or group grant is missing"
            except NoResultFound:
                reason = "Current user or group grant is missing"
            except Exception:
                reason = "Current user or group grant could not be verified"
        options.append({
            "name": scope.name, "label": scope.label, "source": scope.source,
            "risk": scope.risk, "selectable": reason is None, "reason": reason,
        })
    return {"templates": [dict(t, scopes=list(t["scopes"])) for t in TEMPLATES],
            "scopes": options}


async def get_key_options(principal):
    account_reason = None
    if principal.credential_class == "session":
        try:
            status = await read_account_status_bounded(principal.username)
            if (
                not isinstance(status, dict)
                or set(status) != {"account_valid", "password_valid"}
                or type(status["account_valid"]) is not bool
                or type(status["password_valid"]) is not bool
            ):
                raise AccountStatusUnavailable("malformed account status")
            if not status["account_valid"]:
                account_reason = "Account is not active"
        except Exception:
            account_reason = "Account status could not be verified"
    try:
        return await asyncio.wait_for(
            anyio.to_thread.run_sync(
                _build_key_options, principal, account_reason, abandon_on_cancel=True
            ),
            timeout=3.0,
        )
    except Exception as error:
        if isinstance(error, AccountStatusUnavailable):
            raise
        raise AccountStatusUnavailable("key options check timed out or failed") from error
