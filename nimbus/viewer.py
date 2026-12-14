import html
import json
import os
import secrets
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .common import Row, db, one

app = FastAPI(title="Трассы NimbusDesk")


def admin(credentials: Annotated[HTTPBasicCredentials, Depends(HTTPBasic())]) -> None:
    if not secrets.compare_digest(credentials.password, os.environ["TRACE_TOKEN"]):
        raise HTTPException(401, "Неверный пароль", headers={"WWW-Authenticate": "Basic"})


@app.get("/health")
async def health() -> dict[str, bool]:
    return {"ready": True}


@app.get("/", response_class=HTMLResponse, dependencies=[Depends(admin)])
async def index() -> str:
    async with db() as conn:
        rows = await (
            await conn.execute("""SELECT id,config,state,created FROM requests UNION ALL
            SELECT id,config,trace->>'state',created FROM action_log ORDER BY created DESC LIMIT 200""")
        ).fetchall()
    return (
        '<meta charset="utf-8"><h1>Трассы NimbusDesk</h1><ul>'
        + "".join(
            f'<li><a href="/traces/{r["id"]}">{r["id"]}</a> {r["created"]} {r["config"]} {r["state"]}</li>'
            for r in rows
        )
        + "</ul>"
    )


@app.get("/traces/{rid}", response_class=HTMLResponse, dependencies=[Depends(admin)])
async def detail(rid: UUID) -> str:
    async with db() as conn:
        row: Row = await one(
            conn,
            """SELECT trace FROM requests WHERE id=%s UNION ALL
            SELECT trace FROM action_log WHERE id=%s""",
            (rid, rid),
        )
    return (
        '<meta charset="utf-8"><pre style="white-space:pre-wrap">'
        + html.escape(json.dumps(row["trace"], ensure_ascii=False, indent=2))
        + "</pre>"
    )
