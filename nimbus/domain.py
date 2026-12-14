import os
import secrets
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException
from psycopg.types.json import Jsonb

from .common import Account, Draft, Identity, Service, Status, Ticket, db, identity, one

app = FastAPI(title="NimbusDesk Service")
User = Annotated[Identity, Depends(identity)]


@app.get("/health")
async def health() -> dict[str, bool]:
    async with db() as conn:
        await conn.execute("SELECT 1 FROM tickets LIMIT 1")
    return {"ready": True}


@app.get("/account")
async def account(user: User) -> Account:
    async with db() as conn:
        row = await one(conn, "SELECT body FROM accounts WHERE tenant=%s", (user.tenant_id,))
    return Account.model_validate(row["body"])


@app.get("/status/{service}")
async def status(user: User, service: Service) -> Status:
    async with db() as conn:
        row = await one(
            conn,
            """SELECT s.body FROM statuses s JOIN accounts a
            ON a.body->>'region'=s.region WHERE a.tenant=%s AND s.service=%s""",
            (user.tenant_id, service),
        )
    return Status.model_validate(row["body"])


@app.get("/tickets/{ticket_id}")
async def ticket(user: User, ticket_id: str) -> Ticket:
    async with db() as conn:
        row = await one(
            conn,
            """SELECT body FROM tickets WHERE id=%s AND tenant=%s
            AND (owner=%s OR %s='operator')""",
            (ticket_id, user.tenant_id, user.user_id, user.role),
        )
    return Ticket.model_validate(row["body"])


@app.post("/tickets")
async def create(
    user: User,
    draft: Draft,
    idempotency_key: Annotated[UUID, Header()],
    x_domain_secret: Annotated[str, Header()],
) -> Ticket:
    if not secrets.compare_digest(x_domain_secret, os.environ["DOMAIN_SECRET"]):
        raise HTTPException(403, "Требуется подтверждение через приложение")
    result = Ticket(
        **draft.model_dump(),
        ticket_id="T" + uuid4().hex,
        user_id=user.user_id,
        tenant_id=user.tenant_id,
        status="open",
    )
    ids = (user.user_id, str(idempotency_key))
    async with db() as conn:
        await conn.execute(
            """INSERT INTO tickets VALUES (%s,%s,%s,%s,%s,%s)
            ON CONFLICT(owner,idem) DO NOTHING""",
            (
                result.ticket_id,
                user.user_id,
                user.tenant_id,
                ids[1],
                Jsonb(draft.model_dump()),
                Jsonb(result.model_dump()),
            ),
        )
        row = await one(conn, "SELECT draft,body FROM tickets WHERE owner=%s AND idem=%s", ids)
        if row["draft"] != draft.model_dump():
            raise HTTPException(409, "Другой текст с тем же ключом")
    return Ticket.model_validate(row["body"])
