from fastapi import Depends, HTTPException, Request

from fastink.auth.principal import Principal, get_current_principal

# Scopes that only make sense for interactive user sessions.
USER_ONLY_SCOPES = frozenset({"jobs:connect", "service:openclaw"})


def require_scope(*required: str, user_only: bool = False):
    async def checker(request: Request) -> Principal:
        principal = get_current_principal(request)
        if principal.credential_class not in {"session", "user_key", "service_key"}:
            raise HTTPException(status_code=401, detail="invalid_token")
        if user_only and principal.credential_class == "service_key":
            raise HTTPException(
                status_code=403,
                detail="Service credentials cannot access this endpoint",
            )
        if not principal.scopes:
            raise HTTPException(status_code=403, detail="No scopes in token")
        missing = [s for s in required if s not in principal.scopes]
        if missing:
            raise HTTPException(
                status_code=403,
                detail=f"Missing scope: {', '.join(missing)}",
            )
        return principal
    return Depends(checker)
