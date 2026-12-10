"""Talks to Cube's REST API as one role at a time."""

# Cube's JSON is untyped.
# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import time
from typing import Any

import httpx

from datalake.core.errors import DatalakeError


class CubeError(DatalakeError):
    """Cube refused or failed a request. The message is safe to show the user."""


def sign_token(secret: str, role: str, lifetime_seconds: int = 300) -> str:
    """A short-lived HS256 JWT naming the role. Cube turns its payload into the
    security context, which cube.py maps to the Trino user `role_<name>`."""

    def part(value: dict[str, Any]) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    header = part({"alg": "HS256", "typ": "JWT"})
    claims = part({"role": role, "exp": int(time.time()) + lifetime_seconds})
    signed = f"{header}.{claims}"
    signature = hmac.new(secret.encode(), signed.encode(), hashlib.sha256).digest()
    return f"{signed}.{base64.urlsafe_b64encode(signature).rstrip(b'=').decode()}"


class CubeClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str,
        secret: str,
        wait_seconds: float = 60,
        poll_seconds: float = 0.5,
    ) -> None:
        self._http = http
        self._base = base_url.rstrip("/") + "/cubejs-api/v1"
        self._secret = secret
        self._wait = wait_seconds
        self._poll = poll_seconds

    def _headers(self, role: str) -> dict[str, str]:
        return {"Authorization": sign_token(self._secret, role)}

    async def meta(self, role: str) -> dict[str, Any]:
        response = await self._http.get(f"{self._base}/meta", headers=self._headers(role))
        return self._body(response)

    async def load(self, role: str, query: dict[str, Any]) -> list[dict[str, Any]]:
        deadline = time.monotonic() + self._wait
        while True:
            response = await self._http.post(
                f"{self._base}/load", headers=self._headers(role), json={"query": query}
            )
            body = self._body(response)
            # Cube answers "Continue wait" while a query is still running.
            if body.get("error") != "Continue wait":
                return list(body.get("data") or [])
            if time.monotonic() > deadline:
                raise CubeError("the query took too long")
            await asyncio.sleep(self._poll)

    @staticmethod
    def _body(response: httpx.Response) -> dict[str, Any]:
        try:
            body: Any = response.json()
        except ValueError as exc:
            raise CubeError(f"Cube returned {response.status_code} with no JSON") from exc
        if not isinstance(body, dict):
            raise CubeError("Cube returned an unexpected response")
        error = body.get("error")
        if response.status_code >= 400 or (error and error != "Continue wait"):
            message = str(error or f"status {response.status_code}")
            raise CubeError(message.removeprefix("Error: "))
        return body  # pyright: ignore[reportUnknownVariableType]
