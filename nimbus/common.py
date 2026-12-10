from __future__ import annotations

import hashlib
import json
import os
import secrets
import tomllib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Annotated, Any, Literal

import psycopg
from dotenv import load_dotenv
from fastapi import Header, HTTPException
from psycopg.abc import QueryNoTemplate
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
Row = dict[str, Any]
Conn = psycopg.AsyncConnection[Row]
namespace = ContextVar("namespace", default="public")
Service = Literal["auth", "search", "upload"]
Key = Annotated[str, Field(min_length=1, max_length=100)]
Text = Annotated[str, Field(min_length=1, max_length=2000)]
CONFIG: Row = tomllib.loads((ROOT / "config/agent.toml").read_text())
FIXTURE: Row = json.loads((ROOT / "data/service_state.json").read_text())


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


def dump(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


class Schema(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Identity(Schema):
    user_id: str
    tenant_id: str
    role: Literal["user", "operator"]


def identity(authorization: Annotated[str, Header()] = "") -> Identity:
    for row in FIXTURE["identities"]:
        token = os.getenv("TOKEN_" + row["user_id"].upper())
        if token and secrets.compare_digest(authorization.encode(), ("Bearer " + token).encode()):
            return Identity.model_validate(row)
    raise HTTPException(401, "Нужен токен пользователя")


class Draft(Schema):
    service_id: Service
    subject: Annotated[str, Field(min_length=1, max_length=160)]
    description: Text
    priority: Literal["P1", "P2", "P3"]


class Account(Schema):
    tenant_id: str
    name: str
    plan: str
    region: str
    storage_used_gib: int
    storage_limit_gib: int


class Status(Schema):
    service_id: Service
    region: str
    status: str
    incident_id: str | None
    description: str


class Ticket(Draft):
    ticket_id: str
    user_id: str
    tenant_id: str
    status: str


@asynccontextmanager
async def db() -> AsyncGenerator[Conn, None]:
    dsn = os.getenv("DATABASE_URL") or (
        "postgresql://nimbus:" + os.environ["DB_PASSWORD"] + "@127.0.0.1:55432/nimbus"
    )
    async with await Conn.connect(dsn, row_factory=dict_row, connect_timeout=4) as conn:
        if namespace.get() != "public":
            await conn.execute(
                "SELECT set_config('search_path',%s,true)", (namespace.get() + ",public",)
            )
        yield conn


async def setup(conn: Conn) -> None:
    await conn.execute((ROOT / "config/schema.sql").read_text().encode())


async def one(conn: Conn, sql: QueryNoTemplate, args: tuple[object, ...] = ()) -> Row:
    row = await (await conn.execute(sql, args)).fetchone()
    if row is None:
        raise HTTPException(404, "Запись недоступна")
    return row
