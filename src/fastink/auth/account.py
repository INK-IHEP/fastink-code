"""Strict local and site-provided account/password status checks."""

import time
import pwd
import spwd
import threading

import asyncio
import anyio

from fastink.common.config import get_config
from fastink.common.hooks import get_hook, hookable

_HOOK_NAME = "fastink.auth.account.validate_account_status"
_ACCOUNT_STATUS_CACHE_TTL = 30.0
_account_status_cache = {}
_account_status_cache_lock = threading.Lock()


def clear_account_status_cache() -> None:
    with _account_status_cache_lock:
        _account_status_cache.clear()


class AccountStatusUnavailable(RuntimeError):
    """Account status could not be determined safely."""


@hookable
def validate_account_status(username: str) -> dict:
    """Compatibility default for legacy callers without a site policy."""
    return {"account_valid": True, "password_valid": True}


def _local_account_status(username: str, *, password_policy: bool = True) -> dict:
    """Check POSIX account expiry and, when applicable, local password policy.

    Shadow account expiry (sp_expire) invalidates the account. When local
    password policy applies, locked hashes, forced changes, and expired
    passwords invalidate the password; password inactivity may also expire
    the account.
    """
    try:
        pwd.getpwnam(username)
    except KeyError:
        return {"account_valid": False, "password_valid": False}
    except Exception as error:
        raise AccountStatusUnavailable("local account status unavailable") from error
    try:
        shadow = spwd.getspnam(username)
    except Exception as error:
        raise AccountStatusUnavailable("local shadow status unavailable") from error

    today = int(time.time() // 86400)
    try:
        expire = shadow.sp_expire
        account_valid = expire < 0 or expire > today
        if not password_policy:
            return {
                "account_valid": account_valid,
                "password_valid": account_valid,
            }

        last_change = shadow.sp_lstchg
        max_days = shadow.sp_max
        inactive = shadow.sp_inact
        password_valid = shadow.sp_pwdp not in ("",) and not shadow.sp_pwdp.startswith(("!", "*"))
        if last_change == 0:
            password_valid = False
        if last_change > 0 and max_days >= 0 and today > last_change + max_days:
            password_valid = False
            if inactive >= 0 and today > last_change + max_days + inactive:
                account_valid = False
    except (AttributeError, TypeError, ValueError) as error:
        raise AccountStatusUnavailable("malformed local shadow data") from error
    return {"account_valid": account_valid, "password_valid": password_valid}


def read_account_status(username: str) -> dict:
    """Read strictly, requiring an external hook when configured."""
    now = time.monotonic()
    with _account_status_cache_lock:
        cached = _account_status_cache.get(username)
        if cached is not None:
            expires_at, status = cached
            if now < expires_at:
                return status.copy()
            del _account_status_cache[username]

    required = get_config("auth", "account_status_required", fallback=False)
    registered = get_hook(_HOOK_NAME)
    if required and registered is None:
        raise AccountStatusUnavailable("external account status hook is required")
    try:
        result = (
            validate_account_status(username=username)
            if registered is not None
            else _local_account_status(
                username,
                password_policy=get_config("auth", "type", fallback="krb5") != "krb5",
            )
        )
    except AccountStatusUnavailable:
        raise
    except Exception as error:
        raise AccountStatusUnavailable("account status hook failed") from error
    if (
        not isinstance(result, dict)
        or type(result.get("account_valid")) is not bool
        or type(result.get("password_valid")) is not bool
        or set(result) != {"account_valid", "password_valid"}
    ):
        raise AccountStatusUnavailable("malformed account status result")
    if result["account_valid"]:
        with _account_status_cache_lock:
            _account_status_cache[username] = (
                time.monotonic() + _ACCOUNT_STATUS_CACHE_TTL, result.copy()
            )
    return result


async def read_account_status_bounded(username: str, timeout: float = 2.0) -> dict:
    """Read status off-loop with a hard caller wait bound."""
    try:
        with _account_status_cache_lock:
            cached = _account_status_cache.get(username)
            if cached is not None:
                expires_at, status = cached
                if time.monotonic() < expires_at:
                    return status.copy()
                del _account_status_cache[username]
        return await asyncio.wait_for(
            anyio.to_thread.run_sync(
                read_account_status, username, abandon_on_cancel=True
            ),
            timeout=timeout,
        )
    except Exception as error:
        if isinstance(error, AccountStatusUnavailable):
            raise
        raise AccountStatusUnavailable("account status check timed out or failed") from error
