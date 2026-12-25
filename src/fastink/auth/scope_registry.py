"""Read-only registry of capabilities which may be carried by user keys."""
from dataclasses import dataclass
from dataclasses import replace
import threading
import time
from typing import Optional


@dataclass(frozen=True)
class ScopeDefinition:
    name: str
    label: str
    source: str
    risk: str
    permission: Optional[str] = None
    credential_classes: tuple[str, ...] = ("user_key",)
    self_issue: bool = True
    enabled: bool = True
    reason: Optional[str] = None
    grant_policy: str = "unmapped"


CORE_SCOPES = (
    ScopeDefinition("jobs:read", "Read jobs", "core", "read", grant_policy="account"),
    ScopeDefinition("jobs:submit", "Submit jobs", "core", "execute", grant_policy="account"),
    ScopeDefinition("jobs:cancel", "Cancel jobs", "core", "execute", grant_policy="account"),
    ScopeDefinition("files:read", "Read files", "core", "read", grant_policy="account"),
    ScopeDefinition("files:write", "Write files", "core", "write", grant_policy="account"),
    ScopeDefinition("files:delete", "Delete files", "core", "destructive", grant_policy="account"),
    ScopeDefinition("monitoring:read", "Read monitoring data", "core", "read", grant_policy="account"),
    ScopeDefinition("jobs:connect", "Connect to job sessions", "core", "restricted", self_issue=False, grant_policy="account"),
    ScopeDefinition("service:openclaw", "Open service session", "core", "restricted", self_issue=False, grant_policy="account"),
    ScopeDefinition("admin", "Administrator capabilities", "core", "reserved",
                    self_issue=False, reason="Administrator capability cannot be self-issued",
                    grant_policy="admin"),
)


_CACHE_TTL_SECONDS = 5
_scope_definitions_lock = threading.Lock()
_scope_definitions_cache = None
_scope_definitions_cache_expires = 0.0


def get_scope_definitions():
    """Return fresh immutable declarations; config and database never add entries."""
    global _scope_definitions_cache, _scope_definitions_cache_expires
    now = time.monotonic()
    if _scope_definitions_cache is not None and now < _scope_definitions_cache_expires:
        return _scope_definitions_cache
    with _scope_definitions_lock:
        now = time.monotonic()
        if _scope_definitions_cache is None or now >= _scope_definitions_cache_expires:
            _scope_definitions_cache = _compute_scope_definitions()
            _scope_definitions_cache_expires = time.monotonic() + _CACHE_TTL_SECONDS
        return _scope_definitions_cache


def clear_scope_definitions_cache():
    """Invalidate cached plugin declarations after tests or plugin reloads."""
    global _scope_definitions_cache, _scope_definitions_cache_expires
    with _scope_definitions_lock:
        _scope_definitions_cache = None
        _scope_definitions_cache_expires = 0.0


def _compute_scope_definitions():
    from fastink.common.plugin_interface import plugin_manager

    scopes = list(CORE_SCOPES)
    for entry in plugin_manager.discover_authz_scope_declarations():
        declaration, activation_failure = (
            entry if isinstance(entry, tuple) and len(entry) == 2 else (entry, None)
        )
        if isinstance(declaration, ScopeDefinition):
            scope = declaration
        elif isinstance(declaration, dict):
            name = declaration.get("name")
            allowed = declaration.get(
                "credential_classes",
                declaration.get("allowed_credentials", "user_key"),
            )
            if isinstance(allowed, str):
                allowed = tuple(part.strip() for part in allowed.split(",") if part.strip())
            if (not isinstance(allowed, (tuple, list))
                    or any(not isinstance(value, str) for value in allowed)):
                raise TypeError("Plugin scope credential classes must be a tuple or list of strings")
            policy = declaration.get("self_issue_policy")
            if policy is not None and policy not in {"user", "self"}:
                raise ValueError("Plugin scope self-issue policy must be 'user' or 'self'")
            self_issue = declaration.get("self_issue", True)
            if policy is not None:
                self_issue = policy in {"user", "self"}
            enabled = declaration.get("enabled", True)
            if type(enabled) is not bool or type(self_issue) is not bool:
                raise TypeError("Plugin scope enabled/self-issue flags must be booleans")
            scope = ScopeDefinition(
                name=name,
                label=declaration.get("label") or declaration.get("description") or name,
                source=declaration.get("source") or declaration.get("owner_component") or "plugin",
                risk=declaration.get("risk", "restricted"),
                permission=declaration.get("permission"),
                credential_classes=tuple(allowed),
                self_issue=self_issue,
                enabled=enabled,
                reason=declaration.get("reason"),
                grant_policy=declaration.get("grant_policy") or "unmapped",
            )
        else:
            raise TypeError("Plugin scopes must be ScopeDefinition or dict declarations")
        if any(not isinstance(value, str) for value in (
                scope.name, scope.label, scope.source, scope.risk,
                scope.grant_policy)):
            raise TypeError("Plugin scope name, label, source, risk, and grant policy must be strings")
        if not scope.name:
            raise ValueError("Plugin scope names must be non-empty strings")
        if type(scope.enabled) is not bool or type(scope.self_issue) is not bool:
            raise TypeError("Plugin scope enabled/self-issue flags must be booleans")
        if (not isinstance(scope.credential_classes, (tuple, list))
                or any(not isinstance(value, str) for value in scope.credential_classes)):
            raise TypeError("Plugin scope credential classes must be a tuple or list of strings")
        if scope.source == "core":
            raise ValueError("Plugins cannot declare scopes owned by core")
        if activation_failure:
            scope = replace(
                scope,
                enabled=False,
                reason="Plugin activation failed or is not configured",
            )
        scopes.append(scope)
    names = [scope.name for scope in scopes]
    if len(names) != len(set(names)):
        raise ValueError("Duplicate scope declaration")
    return tuple(scopes)
