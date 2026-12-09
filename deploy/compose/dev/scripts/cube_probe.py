"""Ask Cube something as a role, from inside the airflow container:

    /opt/datalake/venv/bin/python /opt/datalake/dev/cube_probe.py ROLE meta
    /opt/datalake/venv/bin/python /opt/datalake/dev/cube_probe.py ROLE load '<query JSON>'

Signs a short-lived token for the role with the dev stack's Cube secret.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import sys
import time

import httpx

CUBE = "http://cube:4000/cubejs-api/v1"


def token(role: str) -> str:
    def part(value: dict[str, object]) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    head = part({"alg": "HS256", "typ": "JWT"})
    body = part({"role": role, "exp": int(time.time()) + 300})
    secret = os.environ["DL_SECRET_CUBE_API_SECRET"].encode()
    signature = hmac.new(secret, f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{base64.urlsafe_b64encode(signature).rstrip(b'=').decode()}"


def main() -> int:
    role, action = sys.argv[1], sys.argv[2]
    headers = {"Authorization": token(role)}
    if action == "meta":
        response = httpx.get(f"{CUBE}/meta", headers=headers, timeout=60)
    else:
        query = json.loads(sys.argv[3])
        for _ in range(30):  # Cube answers "Continue wait" while a query runs
            response = httpx.post(
                f"{CUBE}/load", headers=headers, json={"query": query}, timeout=60
            )
            if response.json().get("error") != "Continue wait":
                break
            time.sleep(1)
    print(response.status_code)
    print(json.dumps(response.json()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
