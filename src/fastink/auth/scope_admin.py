"""Administrative editing of existing user-key scopes."""
import uuid
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.exc import NoResultFound

from fastink.auth import common, permission
from fastink.auth.scope_options import _has_scope_grant
from fastink.auth.scope_registry import get_scope_definitions
from fastink.database.sqla import models
from fastink.database.sqla.session import read_session, transactional_session


class ScopeValidationError(ValueError):
    """A requested scope edit is invalid or no longer grantable."""


class ScopeAuthorizationError(PermissionError):
    """The acting principal lacks current administrator authority."""


def _stored_scope_names(scopes):
    if (not isinstance(scopes, list)
            or any(not isinstance(scope, str) for scope in scopes)
            or len(scopes) != len(set(scopes))):
        raise RuntimeError("Stored API key scopes are malformed")
    return scopes


def _permission_names(scopes):
    names = {
        scope.permission or ("admin" if scope.grant_policy == "admin" else None)
        for scope in scopes
    } - {None}
    for scope in scopes:
        if scope.grant_policy in {"bes_user", "bes_admin"}:
            try:
                from ihep_plugin.bes.auth import permission_names_for_policy
            except ImportError:
                pass
            else:
                names.update(permission_names_for_policy(scope.grant_policy))
    return names


def _has_grant(principal, scope, session, *, prelocked):
    if scope.grant_policy == "admin":
        return permission.check_user_permission_for_issuance(
            principal.username, "admin", session=session
        ) if prelocked else permission.check_user_permission_for_read(
            principal.username, "admin", session=session
        )
    if scope.permission:
        return permission.check_user_permission_for_issuance(
            principal.username, scope.permission, session=session
        ) if prelocked else permission.check_user_permission_for_read(
            principal.username, scope.permission, session=session
        )
    return _has_scope_grant(principal, scope, session, prelocked=prelocked)


def _scope_state(key, username, session, *, prelocked=False):
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    assigned = sorted(_stored_scope_names(key.scopes))
    blocked = {}
    for name in assigned:
        scope = definitions.get(name)
        reason = None
        if scope is None:
            reason = "Scope is no longer registered"
        elif not scope.enabled:
            reason = scope.reason or "Scope is disabled"
        elif "user_key" not in scope.credential_classes:
            reason = "Credential class is not allowed"
        else:
            try:
                from fastink.auth.principal import Principal
                p = Principal(username=username, issuer="session", subject=username,
                              credential_class="session")
                if not _has_grant(p, scope, session, prelocked=prelocked):
                    reason = "Current user or group grant is missing"
            except NoResultFound:
                reason = "Current user or group grant is missing"
        if reason:
            blocked[name] = reason
    effective = [s for s in assigned if s not in blocked]
    return {"assigned": assigned, "currently_available": effective,
            "effective": effective, "blocked": blocked}


@read_session
def get_key_scopes(key_id, actor_id, *, session):
    try:
        key_uuid = uuid.UUID(key_id)
    except (ValueError, TypeError, AttributeError):
        return None
    row = session.execute(select(models.ApiKeys, models.Users.username).join(
        models.Users, models.Users.id == models.ApiKeys.user_id
    ).where(models.ApiKeys.id == key_uuid, models.ApiKeys.revoked_at.is_(None),
            models.ApiKeys.expires_at > datetime.utcnow())).one_or_none()
    if row is None:
        return None
    key, username = row
    if str(key.user_id) != str(actor_id):
        return None
    return {"key_id": str(key.id), **_scope_state(key, username, session)}


@transactional_session
def _edit_key_scopes_transaction(
    key_id, add, remove, reason, actor, actor_id, actor_credential_class,
    actor_key_id, *, session, deadline=None,
):
    from fastink.database.sqla.session import check_deadline, set_lock_wait_for_deadline
    check_deadline(deadline)
    try:
        key_uuid = uuid.UUID(key_id)
    except (ValueError, TypeError, AttributeError):
        return None
    # Unlocked discovery only; durable lock order is Users -> Permissions -> ApiKeys.
    discovery = session.execute(select(
        models.ApiKeys.user_id, models.ApiKeys.scopes
    ).where(models.ApiKeys.id == key_uuid)).one_or_none()
    if discovery is None or str(discovery.user_id) != str(actor_id):
        return None
    before = sorted(_stored_scope_names(discovery.scopes))
    target_id = discovery.user_id
    user_ids = sorted({str(target_id), str(actor_id)})
    users = {}
    for user_id in user_ids:
        check_deadline(deadline)
        set_lock_wait_for_deadline(session, deadline)
        row = session.execute(select(models.Users).where(
            models.Users.id == user_id
        ).with_for_update()).scalar_one_or_none()
        if row is None:
            return None
        users[str(row.id)] = row
    user = users[str(target_id)]
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    if set(add) - definitions.keys():
        raise ScopeValidationError("unknown scope")
    add, remove = list(dict.fromkeys(add)), list(dict.fromkeys(remove))
    if set(remove) - set(before):
        raise ScopeValidationError("scope is not assigned to this key")
    if set(add) & set(remove):
        raise ScopeValidationError("a scope cannot be added and removed together")
    after = (set(before) - set(remove)) | set(add)
    validating = [definitions[name] for name in sorted(set(before) | after)
                  if name in definitions]
    additions = [definitions[name] for name in sorted(after - set(before))]
    if any(not scope.enabled or "user_key" not in scope.credential_classes
           for scope in additions):
        raise ScopeValidationError("scope is not currently available")
    permissions = _permission_names(validating + additions) | {"admin"}
    set_lock_wait_for_deadline(session, deadline)
    common.lock_scope_permissions(permissions, session=session, deadline=deadline)
    actor_user = users[str(actor_id)]
    if not permission.check_user_permission_for_issuance(
            actor_user.username, "admin", session=session):
        raise ScopeAuthorizationError("admin permission required")
    key_ids = sorted(
        {str(key_uuid)} | ({str(actor_key_id)} if actor_key_id else set())
    )
    locked_keys = {}
    for lock_id in key_ids:
        check_deadline(deadline)
        set_lock_wait_for_deadline(session, deadline)
        locked_keys[lock_id] = session.execute(select(models.ApiKeys).where(
            models.ApiKeys.id == lock_id
        ).with_for_update()).scalar_one_or_none()
    key = locked_keys.get(str(key_uuid))
    if key is None or key.revoked_at is not None or key.expires_at <= datetime.utcnow():
        return None
    if str(key.user_id) != str(target_id):
        return None
    if actor_credential_class == "user_key":
        actor_key = locked_keys.get(str(actor_key_id))
        if (actor_key is None or actor_key.revoked_at is not None
                or actor_key.expires_at <= datetime.utcnow()
                or str(actor_key.user_id) != str(actor_id)
                or "admin" not in _stored_scope_names(actor_key.scopes)):
            raise ScopeAuthorizationError("Admin credential is no longer valid")
    stored_scopes = _stored_scope_names(key.scopes)
    if sorted(stored_scopes) != before:
        raise ScopeValidationError("key scopes changed; retry")
    # Validate grants in the same transaction as the key update. This helper
    # checks the current permission rows after taking the shared sorted locks.
    after = (set(before) - set(remove)) | set(add)
    from fastink.auth.principal import Principal
    principal = Principal(username=user.username, issuer="session", subject=user.username,
                          credential_class="session")
    for scope in additions:
        try:
            granted = _has_grant(principal, scope, session, prelocked=True)
        except NoResultFound:
            granted = False
        if not granted:
            raise ScopeValidationError(
                f"scope is not currently available: {scope.name}"
            )
    if after == set(before):
        return {"key_id": str(key.id), **_scope_state(key, user.username, session, prelocked=True),
                "no_op": True}
    key.scopes = sorted(after)
    session.add(models.ApiKeyScopeAudits(
        actor=actor, target_user_id=user.id, key_id=key.id, reason=reason,
        changed_at=datetime.utcnow(), before_scopes=before, after_scopes=key.scopes,
    ))
    return {"key_id": str(key.id), **_scope_state(key, user.username, session, prelocked=True)}


def edit_key_scopes(
    key_id, add, remove, reason, actor, actor_id, *,
    actor_credential_class="session", actor_key_id=None, deadline=None,
):
    """Validate the audit table before the write wrapper acquires a connection."""
    from fastink.database.sqla.schema import validate_api_key_scope_audits_schema
    from fastink.database.sqla.session import get_engine
    validate_api_key_scope_audits_schema(get_engine())
    return _edit_key_scopes_transaction(
        key_id, add, remove, reason, actor, actor_id, actor_credential_class,
        actor_key_id, deadline=deadline,
    )
