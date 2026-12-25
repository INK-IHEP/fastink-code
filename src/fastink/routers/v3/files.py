import asyncio
import os
import pwd
import re
import tempfile
import time
from urllib.parse import quote, unquote

from fastapi import APIRouter, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.common.config import get_config
from fastink.common.exception import TokenExpiredException
from fastink.common.logger import logger
from fastink.storage import common as storage
from fastink.storage.utils import DEFAULT_MAX_FILE_SIZE, PathType, unquote_expand_user

router = APIRouter(tags=["files"])

xrd_host = get_config("storage", "xrd_host")
_MAX_LIST_ENTRIES = 10000
_UPLOAD_CHUNK = 1024 * 1024


async def _path_exist(name: str, username: str):
    try:
        return await storage.path_exist(name=name, username=username, mgm=xrd_host)
    except TokenExpiredException:
        raise HTTPException(status_code=401, detail="Storage credentials expired")
    except PermissionError:
        raise HTTPException(status_code=403, detail="Permission denied")
    except NotImplementedError:
        raise HTTPException(status_code=501, detail="Operation not supported by this storage backend")
    except Exception:
        logger.exception("v3 storage path_exist failed for %s", name)
        raise HTTPException(status_code=502, detail="Storage backend unavailable")


async def _mkdir(dname: str, username: str):
    try:
        return await storage.mkdir(
            dname=dname, username=username, exist_ok=True, mgm=xrd_host
        )
    except PermissionError:
        raise HTTPException(status_code=403, detail="Permission denied")
    except Exception:
        logger.exception("v3 storage mkdir failed for %s", dname)
        raise HTTPException(status_code=502, detail="Storage backend unavailable")


@router.get("/files")
async def list_files(
    principal: Principal = require_scope("files:read", user_only=True),
    path: str = Query("~"),
    showhidden: bool = Query(False),
    recursive: bool = Query(False),
):
    if recursive:
        raise HTTPException(
            status_code=501,
            detail="Recursive listing is not supported yet",
        )
    username = principal.username
    workdir = unquote_expand_user(dname=path, username=username, url=True)
    if ".." in workdir:
        workdir = os.path.normpath(workdir)

    is_exist, _ = await storage.path_exist(name=workdir, username=username, mgm=xrd_host)
    if not is_exist:
        raise HTTPException(status_code=404, detail=f"Path not found: {workdir}")

    results = await storage.list_path(
        dname=workdir, username=username, long=True, recursive=recursive,
        showhidden=showhidden, mgm=xrd_host,
    )
    if len(results) > _MAX_LIST_ENTRIES:
        raise HTTPException(
            status_code=413, detail="Directory listing exceeds the entry limit"
        )
    return {"path": workdir, "entries": results, "num": len(results)}


@router.get("/files/home")
async def home(
    principal: Principal = require_scope("files:read", user_only=True),
):
    return {"home": os.path.expanduser(f"~{principal.username}")}


@router.get("/files/download-archive")
async def download_archive(
    principal: Principal = require_scope("files:read", user_only=True),
    path: str = Query(...),
    recursive: bool = Query(False),
    showhidden: bool = Query(False),
    names: list[str] | None = Query(None),
):
    if getattr(storage, "fs_backend", "") not in ("xrootd", "eos"):
        raise HTTPException(
            status_code=501,
            detail="Archive download is only supported by xrootd/eos",
        )
    if recursive:
        raise HTTPException(
            status_code=501,
            detail="Recursive archive is not supported yet",
        )
    username = principal.username
    workdir = unquote_expand_user(dname=path, username=username, url=True)
    if ".." in workdir:
        workdir = os.path.normpath(workdir)
    is_exist, path_type = await _path_exist(workdir, username)
    if not is_exist:
        raise HTTPException(status_code=404, detail=f"Path not found: {workdir}")

    try:
        if names:
            if len(names) > 1000:
                raise HTTPException(status_code=400, detail="Too many names")
            file_list = []
            for name in names:
                if (
                    not name
                    or len(name) > 255
                    or "/" in name
                    or "\\" in name
                    or name in (".", "..")
                    or "\x00" in name
                    or "\n" in name
                    or "\r" in name
                ):
                    raise HTTPException(
                        status_code=400, detail=f"Invalid name: {name}"
                    )
                item = os.path.join(workdir, name)
                exists, _ = await _path_exist(item, username)
                if not exists:
                    raise HTTPException(
                        status_code=404, detail=f"Path not found: {item}"
                    )
                file_list.extend(
                    await storage.list_path(
                        dname=item,
                        username=username,
                        long=True,
                        recursive=recursive,
                        showhidden=showhidden,
                        mgm=xrd_host,
                        raw=True,
                    )
                )
                if len(file_list) > _MAX_LIST_ENTRIES:
                    raise HTTPException(
                        status_code=413, detail="Archive exceeds the entry limit"
                    )
        else:
            if path_type != PathType.DIR:
                raise HTTPException(status_code=400, detail=f"{workdir} is not a directory")
            file_list = await storage.list_path(
                dname=workdir,
                username=username,
                long=True,
                recursive=recursive,
                showhidden=showhidden,
                mgm=xrd_host,
                raw=True,
            )
    except HTTPException:
        raise
    except PermissionError:
        raise HTTPException(status_code=403, detail="Permission denied")
    except Exception:
        logger.exception("v3 archive list failed for %s", workdir)
        raise HTTPException(status_code=502, detail="Archive listing failed")

    if len(file_list) > _MAX_LIST_ENTRIES:
        raise HTTPException(
            status_code=413, detail="Archive exceeds the entry limit"
        )
    limit = int(get_config("storage", "max_file_size", fallback=0) or 0)
    if limit > 0 and sum(int(item.get("size", 0) or 0) for item in file_list) >= limit:
        raise HTTPException(status_code=413, detail="Archive exceeds max_file_size")

    try:
        archive_path = await storage.build_archive(
            TargetPath=workdir,
            flist=file_list,
            username=username,
            mgm=xrd_host,
            krb5_enabled=getattr(storage, "krb5_enabled", True),
        )
    except HTTPException:
        raise
    except Exception:
        logger.exception("v3 archive build failed for %s", workdir)
        raise HTTPException(status_code=502, detail="Archive preparation failed")

    filename = f"{os.path.basename(workdir) or 'archive'}.zip"
    return StreamingResponse(
        storage.stream_archive(archive_path),
        media_type="application/zip",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename, safe='')}"
        },
    )


@router.get("/files/content")
async def read_file(
    principal: Principal = require_scope("files:read", user_only=True),
    path: str = Query(...),
):
    username = principal.username
    workdir = unquote_expand_user(dname=path, username=username, url=True)
    content = await storage.cat_file(fname=workdir, username=username, mgm=xrd_host)
    if isinstance(content, (bytes, bytearray)):
        content = content.decode("utf-8", errors="replace")
    return {"path": workdir, "content": content}


@router.post("/files/upload", status_code=201)
async def upload_file(
    principal: Principal = require_scope("files:write", user_only=True),
    upload_dir: str = Form(...),
    file: UploadFile = File(...),
    overWrite: bool = Form(False),
):
    username = principal.username
    if not upload_dir.strip():
        raise HTTPException(status_code=400, detail="upload_dir is required")

    filename = unquote(file.filename or "")
    if not filename:
        raise HTTPException(status_code=400, detail="filename is required")
    if ".." in filename or os.path.isabs(filename) or "/" in filename or "\\" in filename:
        raise HTTPException(status_code=400, detail="Invalid filename")

    target_dir = unquote_expand_user(dname=upload_dir, username=username, url=True)
    if not target_dir:
        raise HTTPException(status_code=400, detail="upload_dir is required")
    is_exist, path_type = await _path_exist(target_dir, username)
    if not is_exist:
        await _mkdir(target_dir, username)
    elif path_type != PathType.DIR:
        raise HTTPException(status_code=400, detail=f"{target_dir} is not a directory")

    dst = os.path.join(target_dir, filename)
    is_exist, path_type = await _path_exist(dst, username)
    if is_exist:
        if path_type != PathType.FILE:
            raise HTTPException(status_code=409, detail="Target is not a file")
        if not overWrite:
            raise HTTPException(status_code=409, detail="Target already exists")

    try:
        limit = int(
            get_config("storage", "max_file_size", fallback=DEFAULT_MAX_FILE_SIZE)
            or DEFAULT_MAX_FILE_SIZE
        )
    except (TypeError, ValueError):
        limit = DEFAULT_MAX_FILE_SIZE
    if limit <= 0:
        limit = DEFAULT_MAX_FILE_SIZE
    total = 0
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(prefix="ink-upload-", delete=False) as tmp:
            tmp_path = tmp.name
            while chunk := await file.read(_UPLOAD_CHUNK):
                total += len(chunk)
                if limit and total > limit:
                    raise HTTPException(
                        status_code=413,
                        detail=f"File exceeds max_file_size ({limit} bytes)",
                    )
                tmp.write(chunk)
        try:
            entry = pwd.getpwnam(username)
        except KeyError:
            os.chmod(tmp_path, 0o600)
        else:
            os.chown(tmp_path, entry.pw_uid, entry.pw_gid)
            os.chmod(tmp_path, 0o600)

        try:
            await storage.upload_file_from_path(
                src_path=tmp_path,
                dst=dst,
                username=username,
                mgm=xrd_host,
                overwrite=overWrite,
            )
        except NotImplementedError:
            raise HTTPException(
                status_code=501,
                detail="Upload is not supported by this storage backend",
            )
        except FileExistsError:
            raise HTTPException(status_code=409, detail="Target already exists")
        except PermissionError:
            raise HTTPException(status_code=403, detail="Permission denied")
        except HTTPException:
            raise
        except Exception:
            logger.exception("v3 upload failed for %s -> %s", username, dst)
            raise HTTPException(status_code=502, detail="Upload failed")
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    return {"path": dst, "bytes": total, "uploaded": True}


@router.get("/files/download")
async def download_file(
    principal: Principal = require_scope("files:read", user_only=True),
    path: str = Query(...),
):
    username = principal.username
    if not path.strip():
        raise HTTPException(status_code=400, detail="path is required")

    workdir = unquote_expand_user(dname=path, username=username, url=True)
    if not workdir:
        raise HTTPException(status_code=400, detail="path is required")
    if workdir != "/afs" and not workdir.startswith("/afs/"):
        is_exist, path_type = await _path_exist(workdir, username)
        if not is_exist:
            raise HTTPException(status_code=404, detail=f"Path not found: {workdir}")
        if path_type != PathType.FILE:
            raise HTTPException(status_code=400, detail=f"{workdir} is not a file")

    stream = storage.get_file_stream(fname=workdir, username=username, mgm=xrd_host)
    try:
        first = await stream.__anext__()
    except StopAsyncIteration:
        first = None
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"Path not found: {workdir}")
    except PermissionError:
        raise HTTPException(status_code=404, detail=f"Path not found: {workdir}")
    except TypeError:
        raise HTTPException(status_code=400, detail=f"{workdir} is not a file")
    except TimeoutError:
        raise HTTPException(status_code=504, detail="Download timed out")
    except (IOError, ValueError) as error:
        message = str(error)
        if "too large" in message:
            raise HTTPException(status_code=413, detail=message)
        logger.exception("v3 download failed for %s", workdir)
        raise HTTPException(status_code=502, detail="Download failed")
    except Exception:
        logger.exception("v3 download failed for %s", workdir)
        raise HTTPException(status_code=502, detail="Download failed")

    async def body():
        try:
            if first is not None:
                yield first
            async for chunk in stream:
                yield chunk
        finally:
            await stream.aclose()

    filename = os.path.basename(workdir)
    return StreamingResponse(
        body(),
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename, safe='')}"
        },
    )


@router.post("/files/mkdir", status_code=201)
async def create_dir(
    principal: Principal = require_scope("files:write", user_only=True),
    path: str = Query(...),
):
    username = principal.username
    workdir = unquote_expand_user(dname=path, username=username, url=True)
    await storage.mkdir(dname=workdir, username=username, mgm=xrd_host)
    return {"path": workdir, "created": True}


@router.delete("/files")
async def delete_path(
    principal: Principal = require_scope("files:delete", user_only=True),
    path: str = Query(...),
):
    username = principal.username
    workdir = unquote_expand_user(dname=path, username=username, url=True)
    await storage.delete_path(name=workdir, username=username, mgm=xrd_host)
    return {"path": workdir, "deleted": True}


class DeletePathsRequest(BaseModel):
    paths: list[str]


def _safe_path(raw_path: str, username: str, url_decode: bool = True) -> str:
    path = unquote_expand_user(dname=raw_path, username=username, url=url_decode)
    if not path:
        raise HTTPException(status_code=400, detail="path is required")
    if ".." in path.split("/"):
        raise HTTPException(status_code=400, detail="path must not contain '..'")
    if re.search(r"%2e|%2f", path, re.IGNORECASE):
        raise HTTPException(status_code=400, detail="path contains encoded traversal")
    return path


def _validate_mode(mode: str) -> str:
    if not re.fullmatch(r"[0-7]{3,4}", mode or ""):
        raise HTTPException(status_code=400, detail="mode must be 3 or 4 octal digits")
    if len(mode) == 4:
        if mode[0] != "0":
            raise HTTPException(
                status_code=400,
                detail="setuid/setgid/sticky modes are not supported",
            )
        mode = mode[1:]
    return mode


@router.post("/files/create", status_code=201)
async def create_file(
    principal: Principal = require_scope("files:write", user_only=True),
    path: str = Query(...),
    mode: str = Query("644"),
):
    username = principal.username
    workdir = _safe_path(path, username)
    mode = _validate_mode(mode)
    exists, _ = await _path_exist(workdir, username)
    if exists:
        raise HTTPException(status_code=409, detail="Target already exists")

    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(prefix="ink-create-", delete=False) as tmp:
            tmp_path = tmp.name
        try:
            entry = pwd.getpwnam(username)
        except KeyError:
            os.chmod(tmp_path, 0o600)
        else:
            os.chown(tmp_path, entry.pw_uid, entry.pw_gid)
            os.chmod(tmp_path, 0o600)

        try:
            await storage.upload_file_from_path(
                src_path=tmp_path,
                dst=workdir,
                username=username,
                mgm=xrd_host,
                overwrite=False,
            )
        except FileExistsError:
            raise HTTPException(status_code=409, detail="Target already exists")
        except NotImplementedError:
            raise HTTPException(
                status_code=501,
                detail="Create is not supported by this storage backend",
            )
        except TokenExpiredException:
            raise HTTPException(status_code=401, detail="Storage credentials expired")
        except PermissionError:
            raise HTTPException(status_code=403, detail="Permission denied")
        except HTTPException:
            raise
        except Exception:
            logger.exception("v3 create file failed for %s -> %s", username, workdir)
            raise HTTPException(status_code=502, detail="File creation failed")
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    # Do not delete on chmod failure: the path was exclusively created, but
    # a concurrent replacement cannot be ruled out. Leaving the empty file is
    # safer than deleting another writer's file; a retry will get 409.
    try:
        changed = await storage.chmod(
            fname=workdir, username=username, mode=mode, mgm=xrd_host
        )
    except NotImplementedError:
        raise HTTPException(
            status_code=501, detail="chmod is not supported by this storage backend"
        )
    except TokenExpiredException:
        raise HTTPException(status_code=401, detail="Storage credentials expired")
    except PermissionError:
        raise HTTPException(status_code=403, detail="Permission denied")
    except Exception:
        logger.exception("v3 chmod after create failed for %s", workdir)
        changed = False
    if not changed:
        raise HTTPException(status_code=502, detail="File mode change failed")
    return {"path": workdir, "mode": mode, "created": True}


@router.post("/files/chmod")
async def chmod_path(
    principal: Principal = require_scope("files:write", user_only=True),
    path: str = Query(...),
    mode: str = Query(...),
):
    username = principal.username
    workdir = _safe_path(path, username)
    mode = _validate_mode(mode)
    try:
        changed = await storage.chmod(
            fname=workdir, username=username, mode=mode, mgm=xrd_host
        )
    except NotImplementedError:
        raise HTTPException(
            status_code=501, detail="chmod is not supported by this storage backend"
        )
    except TokenExpiredException:
        raise HTTPException(status_code=401, detail="Storage credentials expired")
    except PermissionError:
        raise HTTPException(status_code=403, detail="Permission denied")
    except Exception:
        logger.exception("v3 chmod failed for %s", workdir)
        raise HTTPException(status_code=502, detail="File mode change failed")
    if not changed:
        raise HTTPException(status_code=502, detail="File mode change failed")
    return {"path": workdir, "mode": mode, "changed": True}


@router.post("/files/delete")
async def delete_paths(
    body: DeletePathsRequest,
    principal: Principal = require_scope("files:delete", user_only=True),
):
    if not body.paths:
        raise HTTPException(status_code=400, detail="paths is required")
    if len(body.paths) > 100:
        raise HTTPException(status_code=400, detail="Too many paths")
    username = principal.username
    deleted = []
    errors = []
    deadline = time.monotonic() + 300
    for index, raw_path in enumerate(body.paths):
        workdir = raw_path
        if time.monotonic() > deadline:
            for remaining in body.paths[index:]:
                errors.append({"path": remaining, "error": "batch deadline exceeded"})
            break
        try:
            workdir = _safe_path(raw_path, username, url_decode=False)
            try:
                result = await asyncio.wait_for(
                    storage.delete_path(
                        name=workdir, username=username, mgm=xrd_host
                    ),
                    timeout=max(1, deadline - time.monotonic()),
                )
            except asyncio.TimeoutError:
                if time.monotonic() >= deadline - 1:
                    for remaining in body.paths[index:]:
                        errors.append(
                            {"path": remaining, "error": "batch deadline exceeded"}
                        )
                    break
                errors.append({"path": workdir, "error": "delete timed out"})
                continue
            if result is False:
                try:
                    exists, _ = await _path_exist(workdir, username)
                except HTTPException as error:
                    if error.status_code in (401, 403) or error.status_code >= 500:
                        raise
                    exists = True
                errors.append(
                    {
                        "path": workdir,
                        "error": "path not found" if not exists else "delete failed",
                    }
                )
            else:
                deleted.append(workdir)
        except HTTPException as error:
            if error.status_code == 401 or error.status_code >= 500:
                raise
            errors.append({"path": workdir, "error": str(error.detail)})
        except TokenExpiredException:
            raise HTTPException(status_code=401, detail="Storage credentials expired")
        except PermissionError:
            errors.append({"path": workdir, "error": "permission denied"})
        except NotImplementedError:
            raise HTTPException(
                status_code=501, detail="Delete is not supported by this storage backend"
            )
        except Exception:
            logger.exception("v3 batch delete failed for %s", workdir)
            errors.append({"path": workdir, "error": "delete failed"})
    return {"deleted": deleted, "errors": errors}


@router.post("/files/rename")
async def rename_path(
    principal: Principal = require_scope("files:write", user_only=True),
    src: str = Query(...),
    dst: str = Query(...),
):
    username = principal.username
    src_path = unquote_expand_user(dname=src, username=username, url=True)
    dst_path = unquote_expand_user(dname=dst, username=username, url=True)
    await storage.rename(src=src_path, username=username, dst=dst_path, mgm=xrd_host)
    return {"src": src_path, "dst": dst_path}
