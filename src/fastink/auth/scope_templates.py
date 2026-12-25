"""Versioned presets for user API key scopes; templates never grant authority."""
from fastink.auth.scope_options import TEMPLATES, _build_key_options
from fastink.auth.scope_registry import get_scope_definitions


def get_templates():
    return [dict(template, scopes=list(template["scopes"])) for template in TEMPLATES]


def validate_template_application(name, version, scopes):
    template = next((item for item in get_templates() if item["name"] == name), None)
    if (template is None or template["version"] != version
            or not set(scopes).issubset(template["scopes"])):
        raise ValueError("API key template metadata does not match the selected scopes")


def apply_scope_template(
    principal, name, accept_subset=False, expected_version=None, expected_scopes=None
):
    template = next((item for item in get_templates() if item["name"] == name), None)
    if template is None or (
        expected_version is not None and template["version"] != expected_version
    ):
        raise ValueError("Unknown or outdated API key scope template")
    options = _build_key_options(principal, None)["scopes"]
    available = {item["name"] for item in options if item["selectable"]}
    selected = [scope for scope in template["scopes"] if scope in available]
    if expected_scopes is not None and set(selected) != set(expected_scopes):
        raise ValueError("Template scope availability changed; review and resubmit")
    if selected != template["scopes"] and not accept_subset:
        raise ValueError("Template scopes are not all currently available; explicitly accept the available subset")
    return {"name": template["name"], "version": template["version"], "scopes": selected}


def validate_scope_choices(username, scopes, session, deadline=None):
    """Re-evaluate definitions, policy and grants immediately before persistence."""
    from fastink.auth.scope_options import _has_scope_grant
    from fastink.auth.principal import Principal
    from fastink.auth.common import lock_scope_permissions
    from fastink.database.sqla.session import check_deadline, set_lock_wait_for_deadline
    from sqlalchemy.exc import NoResultFound

    check_deadline(deadline)
    principal = Principal(username=username, issuer="session", subject=username,
                          credential_class="session")
    definitions = {scope.name: scope for scope in get_scope_definitions()}
    check_deadline(deadline)
    selected = []
    for name in scopes:
        scope = definitions.get(name)
        if scope is None or not scope.enabled or not scope.self_issue or "user_key" not in scope.credential_classes:
            raise ValueError(f"API key scope is not currently available: {name}")
        selected.append(scope)

    permission_names = set()
    for scope in selected:
        if scope.permission:
            permission_names.add(scope.permission)
        elif scope.grant_policy == "admin":
            permission_names.add("admin")
        elif scope.grant_policy in {"bes_user", "bes_admin"}:
            try:
                from ihep_plugin.bes.auth import permission_names_for_policy
                permission_names.update(permission_names_for_policy(scope.grant_policy))
            except ImportError:
                pass
    set_lock_wait_for_deadline(session, deadline)
    lock_scope_permissions(permission_names, session=session, deadline=deadline)
    check_deadline(deadline)
    grant_cache = {}
    for scope in selected:
        try:
            granted = _has_scope_grant(
                principal, scope, session=session, prelocked=True, cache=grant_cache
            )
        except NoResultFound:
            granted = False
        if not granted:
            raise ValueError(
                f"API key scope is not currently available: {scope.name}"
            )
