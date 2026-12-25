"""Credential verification shared by session login and future issuers."""

import asyncio

from starlette.concurrency import run_in_threadpool
from fastapi import HTTPException

from fastink.auth import ratelimit, user as user_mod
from fastink.auth.account import read_account_status_bounded
from fastink.auth.backends.errors import (
    AccountExpiredError, PasswordExpiredError, UserNotFoundError,
)
from fastink.auth.backends.registry import get_auth_backend
from fastink.common.config import get_config
from fastink.common.logger import logger

ALLOWED_LOGIN_BACKENDS = {"password", "krb5"}
DB_LOOKUP_TIMEOUT = 2.0
KRB5_BACKEND_TIMEOUT = 15.0


async def _bounded_user_db(func, *args, **kwargs):
    return await asyncio.wait_for(
        run_in_threadpool(func, *args, **kwargs),
        timeout=DB_LOOKUP_TIMEOUT,
    )


async def verify_local_login(username: str, password: str, ip: str, *,
                             check_account_status: bool = False,
                             config_getter=None, backend_getter=None):
    config_getter = config_getter or get_config
    backend_getter = backend_getter or get_auth_backend
    try:
        username = ratelimit.normalize_login_username(username)
    except ValueError:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    try:
        retry_after = await run_in_threadpool(ratelimit.reserve, ip, username)
    except RuntimeError:
        raise HTTPException(status_code=503, detail="Authentication service unavailable")
    if retry_after:
        raise HTTPException(status_code=429, detail="Too many failed attempts, try again later",
                            headers={"Retry-After": str(retry_after)})

    try:
        auth_type = config_getter("auth", "type", fallback="krb5")
        if auth_type not in ALLOWED_LOGIN_BACKENDS:
            raise HTTPException(status_code=501, detail="Login method not supported")
        backend = backend_getter(auth_type)
    except HTTPException:
        await run_in_threadpool(ratelimit.refund, ip, username)
        raise
    except Exception as error:
        await run_in_threadpool(ratelimit.refund, ip, username)
        logger.error("v3 login backend unavailable (%s)", error)
        raise HTTPException(status_code=503, detail="Authentication service unavailable")
    try:
        if auth_type == "password":
            valid = await run_in_threadpool(backend.validate_user, username, password)
            if not valid:
                raise ValueError("invalid credentials")
        else:
            token = await asyncio.wait_for(
                run_in_threadpool(backend.create_token, username, password),
                timeout=KRB5_BACKEND_TIMEOUT,
            )
            if not token:
                raise ValueError("backend did not produce credentials")
    except (ValueError, UserNotFoundError, PasswordExpiredError, AccountExpiredError) as error:
        logger.warning("v3 login failed for %s (method=%s): %s", username, auth_type, error)
        raise HTTPException(status_code=401, detail="Invalid username or password")
    except Exception as error:
        await run_in_threadpool(ratelimit.refund, ip, username)
        logger.error("v3 login backend error for %s (method=%s): %s", username, auth_type, error)
        raise HTTPException(status_code=503, detail="Authentication service unavailable")

    if auth_type == "password":
        try:
            user = await _bounded_user_db(user_mod.get_user, username=username)
            if not user:
                await _bounded_user_db(
                    user_mod.add_user, username, None, password=password
                )
                user = await _bounded_user_db(user_mod.get_user, username=username)
        except HTTPException:
            await run_in_threadpool(ratelimit.refund, ip, username)
            raise
        except Exception as error:
            await run_in_threadpool(ratelimit.refund, ip, username)
            logger.error("v3 login provisioning failed for %s: %s", username, error)
            raise HTTPException(status_code=503, detail="Authentication service unavailable")
    else:
        try:
            user = await _bounded_user_db(user_mod.get_user, username=username)
        except Exception as error:
            await run_in_threadpool(ratelimit.refund, ip, username)
            logger.error("v3 login user lookup failed for %s: %s", username, error)
            raise HTTPException(status_code=503, detail="Authentication service unavailable")
    if check_account_status:
        try:
            status = await read_account_status_bounded(username)
        except Exception:
            await run_in_threadpool(ratelimit.refund, ip, username)
            raise HTTPException(status_code=503, detail="Authentication service unavailable")
        if not status["account_valid"] or not status["password_valid"]:
            await run_in_threadpool(ratelimit.refund, ip, username)
            raise HTTPException(status_code=401, detail="Invalid username or password")
    return user, username, auth_type
