from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from fastink.auth.apikey import validate_api_key
from fastink.auth.session import validate_session
from fastink.auth.user_apikey import validate_user_api_key
from fastink.common.config import get_config
from fastink.storage.utils import DEFAULT_MAX_FILE_SIZE


class UploadSizeLimitMiddleware(BaseHTTPMiddleware):
    """Reject oversized uploads before Starlette spools the multipart body.

    Chunked requests (no Content-Length) are rejected: the backend cannot
    bound their body without a proxy/deployment limit.
    """

    def __init__(self, app, path: str = "/api/v3/files/upload", overhead: int = 1024 * 1024):
        super().__init__(app)
        self.path = path
        self.overhead = overhead

    async def dispatch(self, request: Request, call_next):
        if request.url.path == self.path:
            try:
                limit = int(
                    get_config(
                        "storage", "max_file_size", fallback=DEFAULT_MAX_FILE_SIZE
                    )
                    or DEFAULT_MAX_FILE_SIZE
                )
            except (TypeError, ValueError):
                return JSONResponse(
                    status_code=503,
                    content={"detail": "Invalid storage.max_file_size configuration"},
                )
            if limit <= 0:
                limit = DEFAULT_MAX_FILE_SIZE
            raw_length = request.headers.get("content-length")
            if not raw_length:
                return JSONResponse(
                    status_code=411,
                    content={"detail": "Content-Length is required for uploads"},
                )
            try:
                length = int(raw_length)
            except ValueError:
                return JSONResponse(
                    status_code=413, content={"detail": "Invalid Content-Length"}
                )
            if length > limit + self.overhead:
                return JSONResponse(
                    status_code=413,
                    content={"detail": "File exceeds max_file_size"},
                )
        return await call_next(request)


class SmallBodyLimitMiddleware(BaseHTTPMiddleware):
    """Bound small JSON bodies before Pydantic allocates them."""

    def __init__(self, app, path: str, limit: int = 64 * 1024):
        super().__init__(app)
        self.path = path
        self.limit = limit

    async def dispatch(self, request: Request, call_next):
        if request.url.path == self.path:
            raw_length = request.headers.get("content-length")
            if not raw_length:
                return JSONResponse(
                    status_code=411,
                    content={"detail": "Content-Length is required"},
                )
            try:
                length = int(raw_length)
            except ValueError:
                return JSONResponse(
                    status_code=413, content={"detail": "Invalid Content-Length"}
                )
            if length > self.limit:
                return JSONResponse(
                    status_code=413,
                    content={"detail": "Request body is too large"},
                )
        return await call_next(request)


class BearerAuthMiddleware(BaseHTTPMiddleware):
    SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}

    def __init__(self, app, public_paths: list[str] | None = None):
        super().__init__(app)
        self.public_paths = public_paths or []

    def _cookie_settings(self):
        return {
            "enabled": bool(get_config("auth", "cookie_enabled", fallback=False)),
            "name": get_config("auth", "cookie_name", fallback="__Host-fastink_session"),
            "csrf_header": get_config("auth", "csrf_header", fallback="X-FastINK-CSRF"),
            "origins": get_config("auth", "origin_allowlist", fallback=[]) or [],
        }

    def _csrf_ok(self, request: Request, csrf_header: str, origins: list[str]) -> bool:
        if request.method in self.SAFE_METHODS:
            return True
        origin = request.headers.get("origin")
        if not origin or origin not in origins:
            return False
        if not request.headers.get(csrf_header):
            return False
        return True

    async def dispatch(self, request: Request, call_next):
        if not request.url.path.startswith("/api/v3"):
            return await call_next(request)
        if request.url.path in self.public_paths:
            return await call_next(request)

        settings = self._cookie_settings()
        authorization = request.headers.get("Authorization", "")
        cookie_token = request.cookies.get(settings["name"])
        if authorization and cookie_token:
            return JSONResponse(
                status_code=401,
                content={"detail": "Ambiguous credentials"},
                headers={"WWW-Authenticate": "Bearer"},
            )
        if authorization:
            if not authorization.startswith("Bearer "):
                return JSONResponse(
                    status_code=401,
                    content={"detail": "Missing or invalid Authorization header"},
                    headers={"WWW-Authenticate": "Bearer"},
                )
            token = authorization[7:].strip()
            try:
                principal = await self._validate_bearer(token)
            except (RuntimeError, ValueError, KeyError):
                return JSONResponse(
                    status_code=503,
                    content={"detail": "Authentication service unavailable"},
                )
        elif settings["enabled"] and cookie_token:
            if cookie_token.startswith("ink_"):
                return JSONResponse(
                    status_code=401,
                    content={"detail": "API keys cannot be used as cookies"},
                )
            if not self._csrf_ok(
                request, settings["csrf_header"], settings["origins"]
            ):
                return JSONResponse(
                    status_code=403,
                    content={"detail": "CSRF or origin check failed"},
                )
            try:
                principal = await validate_session(cookie_token)
            except (RuntimeError, ValueError, KeyError):
                return JSONResponse(
                    status_code=503,
                    content={"detail": "Authentication service unavailable"},
                )
        else:
            return JSONResponse(
                status_code=401,
                content={"detail": "Missing or invalid Authorization header"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        if principal is None:
            return JSONResponse(
                status_code=401,
                content={"detail": "Invalid or expired token"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        request.state.principal = principal
        return await call_next(request)

    async def _validate_bearer(self, token: str):
        if token.startswith("ink_user_"):
            return await validate_user_api_key(token)
        try:
            principal = await validate_session(token)
            if principal is None:
                principal = await validate_api_key(token)
            return principal
        except (RuntimeError, ValueError, KeyError):
            raise

