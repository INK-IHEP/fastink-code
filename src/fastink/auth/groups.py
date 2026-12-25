"""Group discovery for FastINK permission system.

Provides a hookable function to resolve a user's Linux group memberships
(primary + supplemental). The default implementation uses OS calls.
IHEP's plugin overrides this hook to query the CCS database instead.
"""

import grp
import inspect
import os
import pwd

from fastink.common.hooks import get_hook, hookable
from fastink.common.logger import logger


@hookable
def get_user_groups(username: str, *, strict: bool = False) -> list[str]:
    """Return ALL Linux groups a user belongs to (primary + supplemental).

    Default implementation uses os.getgrouplist(). Plugins (e.g., IHEP)
    can override this via register_hook("fastink.auth.groups.get_user_groups")
    to use their own group database (CCS DB).

    Args:
        username: The Unix username.

    Returns:
        List of group name strings. In legacy mode returns empty on failure;
        strict mode propagates resolution failures.
    """
    try:
        pw = pwd.getpwnam(username)
        uid = pw.pw_uid
        primary_gid = pw.pw_gid
        group_ids = os.getgrouplist(username, primary_gid)
    except KeyError as e:
        logger.warning(
            "Failed to resolve groups for user %s: %s", username, e
        )
        return []
    except OSError as e:
        logger.warning(
            "Failed to resolve groups for user %s: %s", username, e
        )
        if strict:
            raise
        return []

    groups = []
    for gid in group_ids:
        try:
            groups.append(grp.getgrgid(gid).gr_name)
        except KeyError:
            continue

    return list(dict.fromkeys(groups))


def get_user_groups_for_permission(username: str, *, strict: bool = False):
    """Resolve groups with strict failure semantics when authorization needs them."""
    if not strict:
        return get_user_groups(username)
    hook = get_hook(get_user_groups._hook_name, get_user_groups._original_func)
    parameters = inspect.signature(hook).parameters
    accepts_kwargs = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    options = {"strict": True}
    accepted = {
        key: value for key, value in options.items()
        if accepts_kwargs or key in parameters
    }
    return hook(username, **accepted)


@hookable
def get_users_groups(usernames: list[str]) -> dict[str, list[str]]:
    """Return Linux group memberships for many users at once.

    The default implementation loops over get_user_groups() per user.
    Plugins backed by a remote group database SHOULD override this via
    register_hook("fastink.auth.groups.get_users_groups") with a true
    batch implementation (e.g., a single IN (...) query) to avoid the
    N+1 lookup cost on bulk endpoints such as
    /auth/get_users_by_permission.

    Args:
        usernames: The Unix usernames to resolve.

    Returns:
        Mapping of username -> list of group name strings. Every input
        username appears as a key; a user that fails to resolve maps to
        an empty list unless the override raises.
    """
    return {username: get_user_groups(username) for username in usernames}
