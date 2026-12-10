# Cube's configuration for the dev stack.
#
# Every request carries a JWT whose payload names one role from access.yml, for
# example {"role": "analyst_sales"}. That role decides three things:
#   - which Trino user Cube queries as: role_<name>, by impersonation, so Trino's
#     rules (hidden columns, masks, denied tables) apply to every Cube query;
#   - which members Cube offers: the generated model has one access policy per role;
#   - which cache and connections it uses: each role gets its own, so one role's
#     cached results are never served to another.
# Cube signs in to Trino as svc_datalake (CUBEJS_DB_USER), which can do nothing as
# itself and may only act as role users.

import hashlib
import os
import re

from cube import config, file_repository

# Written by the pipeline into the shared work volume.
MODEL_DIR = "/opt/datalake/work/cube/model"
_ROLE = re.compile(r"[a-z][a-z0-9_]*")


def _role(ctx: dict) -> str:
    security_context = ctx.get("securityContext") or {}
    role = security_context.get("role") or ""
    if not isinstance(role, str) or not _ROLE.fullmatch(role):
        raise Exception("the token names no valid role")
    return role


@config("context_to_app_id")
def context_to_app_id(ctx: dict) -> str:
    return f"role_{_role(ctx)}"


@config("context_to_orchestrator_id")
def context_to_orchestrator_id(ctx: dict) -> str:
    return f"role_{_role(ctx)}"


@config("context_to_groups")
def context_to_groups(ctx: dict) -> list:
    return [_role(ctx)]


@config("driver_factory")
def driver_factory(ctx: dict) -> dict:
    # Sign-in stays svc_datalake (from the environment); `user` becomes the Trino
    # session user, which Trino allows only for role users.
    return {"type": "trino", "user": f"role_{_role(ctx)}"}


@config("repository_factory")
def repository_factory(ctx: dict) -> list:
    return file_repository(MODEL_DIR)


@config("schema_version")
def schema_version(ctx: dict) -> str:
    # The pipeline rewrites the model after each dbt build; a new version makes
    # Cube recompile it without a restart.
    digest = hashlib.sha256()
    for name in sorted(os.listdir(MODEL_DIR)):
        stat = os.stat(os.path.join(MODEL_DIR, name))
        digest.update(f"{name}:{stat.st_size}:{stat.st_mtime_ns}".encode())
    return digest.hexdigest()
