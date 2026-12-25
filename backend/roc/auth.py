"""JWT auth. Console roles: viewer (read-only) and operator (may command robots).
Reporting roles, used by the event services: robot (its own data) and gateway (forwards for many robots)."""

from __future__ import annotations

import hashlib
import hmac
import os
import time
import uuid
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException, Request, status

from .config import Settings

CONSOLE_ROLES = ("viewer", "operator")
ROLES = (*CONSOLE_ROLES, "robot", "gateway")
_ALG = "HS256"


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or os.urandom(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, 100_000)
    return salt.hex() + "$" + dk.hex()


def verify_password(password: str, stored: str) -> bool:
    salt_hex, dk_hex = stored.split("$", 1)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt_hex), 100_000)
    return hmac.compare_digest(dk.hex(), dk_hex)


@dataclass
class User:
    username: str
    role: str


class UserStore:
    def __init__(self, spec: str):
        self._users: dict[str, tuple[str, str]] = {}
        for item in filter(None, spec.split(",")):
            name, pw, role = item.split(":")
            if role not in ROLES:
                raise ValueError(f"bad role {role}")
            self._users[name] = (hash_password(pw), role)

    def authenticate(self, username: str, password: str) -> User | None:
        rec = self._users.get(username)
        if rec and verify_password(password, rec[0]):
            return User(username, rec[1])
        return None


class TokenService:
    def __init__(self, settings: Settings):
        self.secret = settings.jwt_secret
        self.ttl = settings.jwt_ttl_s

    def issue(self, user: User) -> str:
        now = int(time.time())
        payload = {"sub": user.username, "role": user.role, "iat": now, "exp": now + self.ttl, "typ": "access"}
        return jwt.encode(payload, self.secret, algorithm=_ALG)

    def decode(self, token: str, typ: str = "access") -> dict:
        try:
            # The signature already says who issued the token. Checking that "iat" is not in the future would refuse a
            # fresh token whenever the wall clock is stepped back between issuing and using it.
            claims = jwt.decode(token, self.secret, algorithms=[_ALG], options={"verify_iat": False})
        except jwt.PyJWTError as e:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, f"invalid token: {e}") from e
        if claims.get("typ") != typ:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "wrong token type")
        sub = claims.get("sub")
        if not isinstance(sub, str) or not sub or not sub.isprintable():
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "token names no user")
        return claims

    # Confirmation tokens: short-lived, single-use, bound to user + command payload.
    def issue_confirm(self, username: str, command: dict, ttl_s: float) -> tuple[str, str]:
        jti = uuid.uuid4().hex
        payload = {
            "sub": username,
            "typ": "confirm",
            "jti": jti,
            "cmd": command,
            "exp": time.time() + ttl_s,
        }
        return jwt.encode(payload, self.secret, algorithm=_ALG), jti


def authenticated(request: Request) -> User:
    tokens: TokenService = request.app.state.tokens
    auth = request.headers.get("authorization", "")
    if not auth.lower().startswith("bearer "):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "missing bearer token")
    claims = tokens.decode(auth.split(" ", 1)[1])
    return User(claims["sub"], str(claims.get("role")))


def require_role(*roles: str):
    def dep(user: User = Depends(authenticated)) -> User:
        if user.role not in roles:
            raise HTTPException(status.HTTP_403_FORBIDDEN, f"{' or '.join(roles)} role required")
        return user

    return dep


# People, not machines: a robot or gateway token cannot read the console or the mission list.
current_user = require_role(*CONSOLE_ROLES)


def require_operator(user: User = Depends(current_user)) -> User:
    if user.role != "operator":
        raise HTTPException(status.HTTP_403_FORBIDDEN, "operator role required")
    return user
