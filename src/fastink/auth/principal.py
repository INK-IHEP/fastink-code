from dataclasses import dataclass

from fastapi import HTTPException, Request


@dataclass
class Principal:
    username: str
    issuer: str
    subject: str
    credential_class: str
    auth_method: str = "session"
    groups: list[str] | None = None
    scopes: list[str] | None = None
    user_id: str | None = None
    key_id: str | None = None

    def __post_init__(self):
        if self.credential_class not in {"session", "user_key", "service_key"}:
            raise ValueError("invalid credential class")


def get_current_principal(request: Request) -> Principal:
    principal = getattr(request.state, "principal", None)
    if principal is None:
        raise HTTPException(status_code=401, detail="invalid_token")
    return principal


__all__ = ["Principal", "get_current_principal"]
