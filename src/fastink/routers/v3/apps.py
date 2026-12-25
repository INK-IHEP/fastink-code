from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse

from fastink.apps.drawio import drawio
from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.common.logger import logger

router = APIRouter(tags=["apps"])


@router.get("/apps/drawio")
async def drawio_app(
    TargetPath: str = Query(...),
    Type: str = Query("svg"),
    create: bool = Query(False),
    principal: Principal = require_scope("files:read", user_only=True),
):
    if create and "files:write" not in principal.scopes:
        raise HTTPException(status_code=403, detail="files:write required to create")
    if Type not in ("svg", "xml", "drawio"):
        raise HTTPException(status_code=400, detail="Type must be svg, xml or drawio")
    try:
        response = await drawio.draw(
            username=principal.username,
            TargetPath=TargetPath,
            Type=Type,
            create=create,
        )
    except Exception:
        logger.exception("v3 drawio failed")
        raise HTTPException(status_code=502, detail="Drawio failed")
    if isinstance(response, HTMLResponse):
        return response
    # v2 helper returns an envelope on failure; v3 wants an HTTP status.
    if isinstance(response, dict):
        message = str(response.get("msg") or "")
        if "too large" in message.lower():
            raise HTTPException(status_code=413, detail="Drawio file is too large")
        if "doesn't exist" in message.lower() or "not found" in message.lower():
            raise HTTPException(status_code=404, detail="Drawio file not found")
        if "invalid" in message.lower():
            raise HTTPException(status_code=400, detail="Invalid drawio request")
        raise HTTPException(status_code=502, detail="Drawio failed")
    raise HTTPException(status_code=502, detail="Drawio failed")
