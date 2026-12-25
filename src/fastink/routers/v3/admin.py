from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field, constr
from sqlalchemy.exc import IntegrityError, NoResultFound
from starlette.concurrency import run_in_threadpool

from fastink.auth import common, permission, user
from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.auth.session import (
    clear_user_deleted,
    mark_user_deleted,
    revoke_user_sessions,
)
from fastink.common.config import get_config
from fastink.common.logger import logger

router = APIRouter(tags=["admin"])

NonEmptyString = constr(strip_whitespace=True, min_length=1)


class CreateUser(BaseModel):
    username: NonEmptyString
    uid: Optional[int] = Field(None, ge=0)
    password: Optional[str] = None


class UpdateUser(BaseModel):
    username: NonEmptyString
    new_username: Optional[NonEmptyString] = None
    new_uid: Optional[int] = Field(None, ge=0)


class DeleteUser(BaseModel):
    username: NonEmptyString


class UserPermission(BaseModel):
    username: NonEmptyString
    permission: NonEmptyString


class PermissionName(BaseModel):
    permission: NonEmptyString


class GroupPermission(BaseModel):
    group_name: NonEmptyString
    permission: NonEmptyString


async def _require_admin(
    principal: Principal = require_scope("admin", user_only=True),
) -> Principal:
    """Re-check the live permission; a stale admin scope is not enough."""
    try:
        allowed = await run_in_threadpool(
            permission.check_user_permission,
            username=principal.username,
            permission="admin",
        )
    except Exception:
        logger.exception("v3 admin live permission check failed")
        raise HTTPException(status_code=500, detail="Admin permission check failed")
    if not allowed:
        raise HTTPException(status_code=403, detail="Admin permission required")
    return principal


async def _run(fn, *args, **kwargs):
    return await run_in_threadpool(fn, *args, **kwargs)


async def _user_or_404(username: str) -> dict:
    try:
        result = await _run(user.get_user, username=username)
    except Exception:
        logger.exception("v3 admin user lookup failed for %s", username)
        raise HTTPException(status_code=500, detail="User query failed")
    if not result:
        raise HTTPException(status_code=404, detail=f"User {username} not found")
    return result


async def _permission_or_404(name: str) -> dict:
    try:
        return await _run(common.get_permission, permission=name)
    except NoResultFound:
        raise HTTPException(status_code=404, detail=f"Permission {name} not found")
    except Exception:
        logger.exception("v3 admin permission lookup failed for %s", name)
        raise HTTPException(status_code=500, detail="Permission query failed")


@router.get("/admin/get_user")
async def get_user(
    username: str = Query(..., min_length=1),
    principal: Principal = Depends(_require_admin),
):
    return jsonable_encoder(await _user_or_404(username))


@router.get("/admin/list_users")
async def list_users(principal: Principal = Depends(_require_admin)):
    try:
        result = await _run(user.list_users)
    except Exception:
        logger.exception("v3 admin list_users failed")
        raise HTTPException(status_code=500, detail="User list failed")
    return jsonable_encoder(result)


@router.post("/admin/create_user", status_code=201)
async def create_user(
    body: CreateUser,
    principal: Principal = Depends(_require_admin),
):
    if get_config("auth", "type") == "password" and body.password is None:
        raise HTTPException(
            status_code=400,
            detail="A password is required on password-auth deployments",
        )
    options = {"uid": body.uid}
    if body.password is not None:
        options["password"] = body.password
    try:
        await _run(user.add_user, username=body.username, **options)
    except ValueError:
        logger.warning("v3 admin create_user rejected for %s", body.username)
        raise HTTPException(status_code=400, detail="User creation failed")
    except Exception:
        logger.exception("v3 admin create_user failed for %s", body.username)
        raise HTTPException(status_code=500, detail="User creation failed")
    return {"username": body.username}


@router.post("/admin/update_user")
async def update_user(
    body: UpdateUser,
    principal: Principal = Depends(_require_admin),
):
    if body.new_username is None and body.new_uid is None:
        raise HTTPException(status_code=400, detail="No update fields supplied")
    if (
        body.new_username is not None
        and body.username.casefold() == principal.username.casefold()
    ):
        raise HTTPException(
            status_code=403, detail="Renaming your own account is not allowed"
        )
    await _user_or_404(body.username)
    rename = bool(body.new_username and body.new_username != body.username)

    if rename:
        try:
            await mark_user_deleted(body.username)
        except Exception:
            logger.exception("v3 admin update_user tombstone failed")
            raise HTTPException(status_code=503, detail="Session revocation failed; no changes applied")
    try:
        updated = await _run(
            user.update_user,
            username=body.username,
            new_username=body.new_username,
            new_uid=body.new_uid,
        )
    except Exception:
        logger.exception("v3 admin update_user failed for %s", body.username)
        if rename:
            try:
                await clear_user_deleted(body.username)
            except Exception:
                logger.exception("v3 admin update_user tombstone cleanup failed")
        raise HTTPException(status_code=500, detail="User update failed")
    if updated is False:
        if rename:
            try:
                await clear_user_deleted(body.username)
            except Exception:
                logger.exception("v3 admin update_user tombstone cleanup failed")
        raise HTTPException(status_code=409, detail="User update failed (name/uid conflict)")

    try:
        await revoke_user_sessions(body.username)
        if body.new_username:
            await revoke_user_sessions(body.new_username)
    except Exception:
        logger.exception("v3 admin update_user post-commit revocation failed")
        raise HTTPException(status_code=503, detail="User updated, but session revocation failed")
    return {
        "username": body.new_username or body.username,
        "sessions_revoked": True,
    }


@router.post("/admin/delete_user")
async def delete_user(
    body: DeleteUser,
    principal: Principal = Depends(_require_admin),
):
    if body.username.casefold() == principal.username.casefold():
        raise HTTPException(
            status_code=403, detail="Deleting your own account is not allowed"
        )
    user_record = await _user_or_404(body.username)
    try:
        await mark_user_deleted(body.username)
    except Exception:
        logger.exception("v3 admin delete_user tombstone failed")
        raise HTTPException(status_code=503, detail="Session revocation failed; no changes applied")
    try:
        deleted = await _run(
            common.delete_user_cascade, user_id=user_record["id"]
        )
    except Exception:
        logger.exception("v3 admin delete_user failed for %s", body.username)
        try:
            await clear_user_deleted(body.username)
        except Exception:
            logger.exception("v3 admin delete_user tombstone cleanup failed")
        raise HTTPException(status_code=500, detail="User deletion failed")
    if not deleted:
        # The pre-check saw the user; a miss here is a concurrent delete.
        # Keep the tombstone (it protects sessions created before it).
        raise HTTPException(status_code=404, detail=f"User {body.username} not found")

    try:
        await revoke_user_sessions(body.username)
    except Exception:
        logger.exception("v3 admin delete_user post-commit revocation failed")
        raise HTTPException(status_code=503, detail="User deleted, but session revocation failed")
    return {"username": body.username, "sessions_revoked": True}


@router.get("/admin/get_user_permissions")
async def get_user_permissions(
    username: str = Query(..., min_length=1),
    principal: Principal = Depends(_require_admin),
):
    await _user_or_404(username)
    try:
        result = await _run(permission.query_user_permissions, username=username)
    except NoResultFound:
        raise HTTPException(status_code=404, detail=f"User {username} not found")
    except Exception:
        logger.exception("v3 admin get_user_permissions failed for %s", username)
        raise HTTPException(status_code=500, detail="Permission query failed")
    return jsonable_encoder(result)


@router.post("/admin/add_user_permission")
async def add_user_permission(
    body: UserPermission,
    principal: Principal = Depends(_require_admin),
):
    await _user_or_404(body.username)
    await _permission_or_404(body.permission)
    try:
        added = await _run(
            permission.add_user_permission,
            username=body.username,
            permission=body.permission,
        )
    except Exception:
        logger.exception("v3 admin add_user_permission failed")
        raise HTTPException(status_code=500, detail="Permission operation failed")
    if not added:
        raise HTTPException(status_code=409, detail="Permission already assigned")
    return {"username": body.username, "permission": body.permission}


@router.post("/admin/delete_user_permission")
async def delete_user_permission(
    body: UserPermission,
    principal: Principal = Depends(_require_admin),
):
    if (
        body.username.casefold() == principal.username.casefold()
        and body.permission.casefold() == "admin"
    ):
        raise HTTPException(
            status_code=403,
            detail="Removing your own admin permission is not allowed",
        )
    user_record = await _user_or_404(body.username)
    permission_record = await _permission_or_404(body.permission)
    try:
        await _run(
            common.get_user_permission,
            user_id=user_record["id"],
            permission_id=permission_record["id"],
        )
    except NoResultFound:
        raise HTTPException(status_code=404, detail="Permission not assigned")
    except Exception:
        logger.exception("v3 admin delete_user_permission precheck failed")
        raise HTTPException(status_code=500, detail="Permission query failed")
    try:
        deleted = await _run(
            permission.delete_user_permission,
            username=body.username,
            permission=body.permission,
        )
    except Exception:
        logger.exception("v3 admin delete_user_permission failed")
        raise HTTPException(status_code=500, detail="Permission operation failed")
    if not deleted:
        raise HTTPException(status_code=404, detail="Permission not assigned")
    return {"username": body.username, "permission": body.permission}


@router.get("/admin/list_permissions")
async def list_permissions(principal: Principal = Depends(_require_admin)):
    try:
        result = await _run(common.get_all_permissions)
    except Exception:
        logger.exception("v3 admin list_permissions failed")
        raise HTTPException(status_code=500, detail="Permission list failed")
    return jsonable_encoder(result)


@router.post("/admin/create_permission", status_code=201)
async def create_permission(
    body: PermissionName,
    principal: Principal = Depends(_require_admin),
):
    try:
        added = await _run(permission.add_permission, permission=body.permission)
    except Exception:
        logger.exception("v3 admin create_permission failed")
        raise HTTPException(status_code=500, detail="Permission creation failed")
    if not added:
        raise HTTPException(status_code=409, detail="Permission already exists")
    return {"permission": body.permission}


@router.post("/admin/delete_permission")
async def delete_permission(
    body: PermissionName,
    principal: Principal = Depends(_require_admin),
):
    if body.permission.casefold() == "admin":
        raise HTTPException(
            status_code=403, detail="The built-in admin permission cannot be deleted"
        )
    await _permission_or_404(body.permission)
    try:
        deleted = await _run(permission.delete_permission, permission=body.permission)
    except Exception:
        logger.exception("v3 admin delete_permission failed")
        raise HTTPException(status_code=500, detail="Permission deletion failed")
    if not deleted:
        raise HTTPException(status_code=404, detail="Permission not found")
    return {"permission": body.permission}


@router.get("/admin/get_users_by_permission")
async def get_users_by_permission(
    permission_name: str = Query(..., min_length=1, alias="permission"),
    principal: Principal = Depends(_require_admin),
):
    try:
        result = await _run(
            permission.get_users_by_permission_including_groups,
            permission_name=permission_name,
        )
    except NoResultFound:
        raise HTTPException(status_code=404, detail=f"Permission {permission_name} not found")
    except Exception:
        logger.exception("v3 admin get_users_by_permission failed")
        raise HTTPException(status_code=500, detail="Permission query failed")
    return jsonable_encoder(result)


@router.get("/admin/list_group_permissions")
async def list_group_permissions(
    group: Optional[str] = Query(None, min_length=1),
    principal: Principal = Depends(_require_admin),
):
    try:
        mappings = await _run(common.get_all_group_permissions)
    except Exception:
        logger.exception("v3 admin list_group_permissions failed")
        raise HTTPException(status_code=500, detail="Group permission list failed")
    if group:
        mappings = [item for item in mappings if item["group_name"] == group]
    return jsonable_encoder(mappings)


@router.post("/admin/add_group_permission")
async def add_group_permission(
    body: GroupPermission,
    principal: Principal = Depends(_require_admin),
):
    record = await _permission_or_404(body.permission)
    try:
        await _run(
            common.add_group_permission,
            group_name=body.group_name,
            permission_id=record["id"],
        )
    except IntegrityError:
        raise HTTPException(status_code=409, detail="Group permission already exists")
    except Exception:
        logger.exception("v3 admin add_group_permission failed")
        raise HTTPException(status_code=500, detail="Group permission add failed")
    return {"group_name": body.group_name, "permission": body.permission}


@router.post("/admin/delete_group_permission")
async def delete_group_permission(
    body: GroupPermission,
    principal: Principal = Depends(_require_admin),
):
    if body.permission.casefold() == "admin":
        try:
            allowed = await _run(
                permission.can_remove_group_admin_source,
                principal.username,
                body.group_name,
            )
        except Exception:
            allowed = False
        if not allowed:
            raise HTTPException(
                status_code=403,
                detail="Removing your own admin group permission is not allowed",
            )
    record = await _permission_or_404(body.permission)
    try:
        mappings = await _run(common.get_all_group_permissions)
    except Exception:
        logger.exception("v3 admin delete_group_permission lookup failed")
        raise HTTPException(status_code=500, detail="Group permission query failed")
    if not any(
        item["group_name"] == body.group_name
        and item["permission"] == body.permission
        for item in mappings
    ):
        raise HTTPException(status_code=404, detail="Group permission not found")
    try:
        deleted = await _run(
            common.delete_group_permission,
            group_name=body.group_name,
            permission_id=record["id"],
        )
    except Exception:
        logger.exception("v3 admin delete_group_permission failed")
        raise HTTPException(status_code=500, detail="Group permission deletion failed")
    if not deleted:
        raise HTTPException(status_code=500, detail="Group permission deletion failed")
    return {"group_name": body.group_name, "permission": body.permission}
