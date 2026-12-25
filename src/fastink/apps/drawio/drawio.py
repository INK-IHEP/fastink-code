#!/usr/bin/env python3

import os, pwd, tempfile, traceback, urllib.parse, sys, time, base64
from string import Template
from fastapi.responses import HTMLResponse

from fastink.storage import common
from fastink.storage.utils import PathType, extract_param, unquote_expand_user
from fastink.common.utils import get_krb5cc
from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.routers.status import *
from fastink.apps.drawio.template import png_template, svg_template

params = common.storage_init()
xrd_host = params['mgm_url']

async def draw(username:str, TargetPath:str, Type:str, create:bool = False):

    #### Check if we need to create
    is_exist = False
    tmp_path = None
    if create:
        try:
            is_exist, path_type = await common.path_exist(name = TargetPath, username = username, mgm = xrd_host)
            if is_exist:
                logger.error("TargetPath {TargetPath} exists... Failed to created it...")
                return {"status": InkStatus.PATH_EXIST, "msg": {f"Failed to create {TargetPath}. Path exists..."}, "data": None}
            with tempfile.NamedTemporaryFile(prefix="ink-drawio-", delete=False) as tmp:
                tmp_path = tmp.name
            try:
                entry = pwd.getpwnam(username)
            except KeyError:
                os.chmod(tmp_path, 0o600)
            else:
                os.chown(tmp_path, entry.pw_uid, entry.pw_gid)
                os.chmod(tmp_path, 0o600)
            try:
                await common.upload_file_from_path(
                    src_path=tmp_path,
                    dst=TargetPath,
                    username=username,
                    mgm=xrd_host,
                    overwrite=False,
                )
            except FileExistsError:
                return {"status": InkStatus.PATH_EXIST, "msg": f"Failed to create {TargetPath}. Path exists.", "data": None}
            except NotImplementedError:
                # Non-XRootD backends do not provide exclusive path upload;
                # retain the old create behavior for them.
                await common.upload_file(
                    src_data=b"", dst=TargetPath, username=username, mgm=xrd_host
                )
            is_exist, path_type = await common.path_exist(TargetPath, username = username, mgm = xrd_host)
            if is_exist and path_type == PathType.FILE:
                logger.debug(f"Created {TargetPath} successfully.")
            else:
                return {"status": InkStatus.PATH_NOT_EXIST, "msg": f"Failed to create TaretPath {TargetPath}.", "data": None}
        except Exception as e:
            logger.error(f"Failed to create TargetPath {TargetPath}. Err:{str(e)}")
            return {"status": InkStatus.PATH_NOT_EXIST, "msg": f"Failed to create TaretPath {TargetPath}. err:{str(e)}", "data": None}
        finally:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
    if not is_exist:
        is_exist, path_type = await common.path_exist(TargetPath, username = username, mgm = xrd_host)
        if is_exist and path_type == PathType.FILE:
            logger.debug(f"Created {TargetPath} successfully.")
        else:
            return {"status": InkStatus.PATH_NOT_EXIST, "msg": f"TaretPath {TargetPath} doesn't exist or Unknown Error.", "data": None}
    try:
        data = b""
        max_bytes = 50 * 1024 * 1024
        async for chunk in common.get_file_stream(username = username, fname = TargetPath):
            data += chunk
            if len(data) > max_bytes:
                return {"status": InkStatus.FS_UNKNOWN_ERROR, "msg": "Drawio file is too large", "data": None}
        data = base64.b64encode(data).decode('utf-8')
        if Type in ['svg', 'xml', 'drawio']:
            data_src = f"data:image/svg+xml;base64,{data}"
            html_content = svg_template.substitute(data = data_src)
        else:
            return {"status": InkStatus.PARAM_ERROR, "msg": "Unsupported drawio Type", "data": None}

        response = HTMLResponse(content=html_content, status_code=200)
        return response
    except Exception as e:
        logger.error(f"Failed to get {TargetPath}. Err:{str(e)}")
        return {"status": InkStatus.FS_UNKNOWN_ERROR, "msg": f"Failed to Open TaretPath {TargetPath}. Unknown Error.", "data": None}
