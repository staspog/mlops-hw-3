from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Annotated
from uuid import UUID, uuid4

import httpx
import psycopg
from anyio import CancelScope
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse
from langchain_core.language_models import BaseChatModel
from psycopg.types.json import Jsonb

from .agent import CloudModel, Failed, Trace, cloud_model, run_agent
from .common import CONFIG, Draft, Identity, Key, Row, Schema, Text, Ticket, db, dump, identity, one
from .search import index_memory

User = Annotated[Identity, Depends(identity)]
Auth = Annotated[str, Header(alias="Authorization")]
logger = logging.getLogger(__name__)


class Message(Schema):
    text: Text
    idempotency_key: Key


class Confirm(Schema):
    idempotency_key: Key


class Fact(Schema):
    value: Text


def event(name: str, data: Row) -> str:
    return "event: " + name + "\ndata: " + dump(data) + "\n\n"


def application(
    config: str,
    provider: BaseChatModel | None = None,
    domain_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    if config not in ("baseline", "candidate"):
        raise ValueError("unknown config")
    llm = provider or cloud_model()
    slots = asyncio.Semaphore(CONFIG["parallelism"])

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
        async with db() as conn:
            await conn.execute("UPDATE requests SET state='cancelled' WHERE state='running'")
        yield
        if isinstance(llm, CloudModel):
            await llm.close()

    app = FastAPI(title="NimbusDesk", lifespan=lifespan)
    domain_url = os.getenv("DOMAIN_URL", "http://127.0.0.1:8001")

    @app.get("/health")
    async def health() -> Row:
        checks: Row = {}
        try:
            async with db() as conn:
                await conn.execute("SELECT embedding <=> embedding FROM docs LIMIT 1")
            checks["postgres_vector"] = True
        except psycopg.Error:
            checks["postgres_vector"] = False
        async with httpx.AsyncClient(timeout=5) as client:
            for key, url in [
                ("domain", domain_url + "/health"),
                ("viewer", os.getenv("VIEWER_URL", "http://127.0.0.1:8802") + "/health"),
            ]:
                try:
                    checks[key] = (await client.get(url)).is_success
                except httpx.HTTPError:
                    checks[key] = False
            try:
                r = await client.get(
                    CONFIG["base_url"] + "/models",
                    headers={"Authorization": "Bearer " + os.getenv("API_KEY", "")},
                )
                checks["llm_catalog"] = r.is_success and any(
                    m["id"] == CONFIG["model"] for m in r.json()["data"]
                )
            except (httpx.HTTPError, ValueError, KeyError):
                checks["llm_catalog"] = False
        return {
            "ready": all(checks[k] for k in ("postgres_vector", "domain", "viewer")),
            "config": config,
            **checks,
        }

    @app.post("/dialogs")
    async def dialog(user: User) -> Row:
        async with db() as conn:
            return await one(
                conn, "INSERT INTO dialogs VALUES (%s,%s) RETURNING id", (uuid4(), user.user_id)
            )

    @app.get("/dialogs/{dialog_id}")
    async def history(dialog_id: UUID, user: User) -> list[Row]:
        async with db() as conn:
            await one(
                conn, "SELECT id FROM dialogs WHERE id=%s AND owner=%s", (dialog_id, user.user_id)
            )
            return await (
                await conn.execute(
                    """SELECT id,state,question,answer,config FROM requests
                WHERE dialog=%s AND owner=%s ORDER BY created""",
                    (dialog_id, user.user_id),
                )
            ).fetchall()

    @app.get("/requests/{request_id}")
    async def status(request_id: UUID, user: User) -> Row:
        async with db() as conn:
            return await one(
                conn,
                "SELECT id,state,answer,config FROM requests WHERE id=%s AND owner=%s",
                (request_id, user.user_id),
            )

    @app.put("/memory/{key}")
    async def remember(key: Key, fact: Fact, user: User) -> Row:
        async with db() as conn:
            row = await one(
                conn,
                """INSERT INTO memory(owner,key,version,value,deleted) VALUES (%s,%s,1,%s,false)
                ON CONFLICT(owner,key) DO UPDATE SET value=excluded.value,version=memory.version+1,
                deleted=false,modified=now() RETURNING key,version""",
                (user.user_id, key, fact.value),
            )
            await index_memory(conn, user.user_id, key, row["version"], fact.value)
            return row

    @app.delete("/memory/{key}")
    async def forget(key: Key, user: User) -> Row:
        async with db() as conn:
            return await one(
                conn,
                """UPDATE memory SET deleted=true,value=NULL,modified=now(),version=version+1
                WHERE owner=%s AND key=%s AND NOT deleted RETURNING key,version""",
                (user.user_id, key),
            )

    @app.post("/proposals/{proposal_id}/confirm")
    async def confirm(proposal_id: UUID, body: Confirm, user: User, authorization: Auth) -> Row:
        trace = Trace(config)
        async with db() as conn:
            row = await one(
                conn,
                "SELECT * FROM proposals WHERE id=%s AND owner=%s FOR UPDATE",
                (proposal_id, user.user_id),
            )
            if row["state"] == "pending":
                await one(conn, "SELECT id FROM dialogs WHERE id=%s FOR UPDATE", (row["dialog"],))
                busy = await (
                    await conn.execute(
                        "SELECT 1 FROM requests WHERE dialog=%s AND state='running'",
                        (row["dialog"],),
                    )
                ).fetchone()
                if busy:
                    raise HTTPException(409, "Дождитесь конца ответа")
            if row["state"] == "obsolete":
                raise HTTPException(409, "Предложение изменилось")
            await conn.execute(
                "INSERT INTO confirmations VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                (user.user_id, body.idempotency_key, proposal_id),
            )
            bound = await one(
                conn,
                "SELECT proposal FROM confirmations WHERE owner=%s AND idem=%s",
                (user.user_id, body.idempotency_key),
            )
            if bound["proposal"] != proposal_id:
                raise HTTPException(409, "Ключ другого предложения")
            if row["ticket"]:
                return row["ticket"]
            await conn.execute("UPDATE proposals SET state='sending' WHERE id=%s", (proposal_id,))
        state = "error"
        try:
            async with (
                asyncio.timeout(CONFIG["deadline_s"]),
                httpx.AsyncClient(
                    base_url=domain_url,
                    transport=domain_transport,
                    timeout=CONFIG["http_timeout_s"],
                ) as client,
            ):
                for attempt in range(CONFIG["retries"] + 1):
                    try:
                        with trace.span("create_ticket") as span:
                            span.update(args=row["draft"], attempt=attempt)
                            r = await client.post(
                                "/tickets",
                                json=row["draft"],
                                headers={
                                    "Authorization": authorization,
                                    "Idempotency-Key": str(proposal_id),
                                    "X-Domain-Secret": os.environ["DOMAIN_SECRET"],
                                },
                            )
                            r.raise_for_status()
                            result = Ticket.model_validate(r.json()).model_dump()
                            span["result"] = result
                        async with db() as conn:
                            await conn.execute(
                                "UPDATE proposals SET state='created',ticket=%s WHERE id=%s",
                                (Jsonb(result), proposal_id),
                            )
                        state = "completed"
                        return result
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code < 500 and exc.response.status_code != 429:
                            break
                    except httpx.TransportError:
                        pass
        except TimeoutError:
            pass
        finally:
            async with db() as conn:
                await conn.execute(
                    "INSERT INTO action_log(id,proposal,owner,config,trace) VALUES (%s,%s,%s,%s,%s)",
                    (uuid4(), proposal_id, user.user_id, config, Jsonb(trace.finish(state))),
                )
        raise HTTPException(503, "Повторите подтверждение того же предложения")

    @app.post("/dialogs/{dialog_id}/messages")
    async def message(
        dialog_id: UUID, body: Message, user: User, authorization: Auth
    ) -> StreamingResponse:
        trace = Trace(config)
        rid = uuid4()
        async with db() as conn:
            await one(
                conn,
                "SELECT id FROM dialogs WHERE id=%s AND owner=%s FOR UPDATE",
                (dialog_id, user.user_id),
            )
            old = await (
                await conn.execute(
                    "SELECT * FROM requests WHERE owner=%s AND idem=%s",
                    (user.user_id, body.idempotency_key),
                )
            ).fetchone()
            if old:
                if (
                    old["question"] != body.text
                    or old["dialog"] != dialog_id
                    or old["state"] != "completed"
                ):
                    raise HTTPException(409, {"request_id": str(old["id"]), "state": old["state"]})
                proposal = await (
                    await conn.execute("SELECT id,draft FROM proposals WHERE id=%s", (old["id"],))
                ).fetchone()
                data = event("start", {"id": old["id"], "replay": True}) + event(
                    "text", {"text": old["answer"]}
                )
                if proposal:
                    data += event("proposal", proposal)
                return StreamingResponse(
                    iter([data + event("end", {"state": "completed"})]),
                    media_type="text/event-stream",
                )
            try:
                await conn.execute(
                    """INSERT INTO requests(id,dialog,owner,idem,question,config,state)
                    VALUES (%s,%s,%s,%s,%s,%s,'running')""",
                    (rid, dialog_id, user.user_id, body.idempotency_key, body.text, config),
                )
            except psycopg.errors.UniqueViolation as exc:
                raise HTTPException(409, "Диалог или ключ запроса занят") from exc
        queue: asyncio.Queue[str | None] = asyncio.Queue()
        answer: list[str] = []
        disconnected = False
        generating = False

        async def emit(name: str, data: Row) -> None:
            if name == "text":
                answer.append(data["text"])
            await queue.put(event(name, data))

        async def produce() -> None:
            nonlocal generating
            state, reason, draft = "error", "", None
            generating = True
            try:
                if disconnected:
                    raise asyncio.CancelledError
                async with (
                    asyncio.timeout_at(trace.start + CONFIG["deadline_s"]),
                    slots,
                    httpx.AsyncClient(
                        base_url=domain_url,
                        transport=domain_transport,
                        timeout=CONFIG["http_timeout_s"],
                    ) as domain,
                ):
                    draft = await run_agent(
                        llm, domain, user, authorization, str(dialog_id), body.text, trace, emit
                    )
                    state = "completed"
            except (asyncio.CancelledError, GeneratorExit):
                state, reason = "cancelled", "disconnect"
            except Failed as exc:
                reason = str(exc)
            except Exception as exc:
                reason = type(exc).__name__
            finally:
                generating = False
            try:
                with CancelScope(shield=True):
                    try:
                        async with asyncio.timeout(CONFIG["persist_timeout_s"]):
                            await finalize(state, reason, draft)
                    except Exception as exc:
                        logger.warning(
                            "Could not finalize request %s (%s)", rid, type(exc).__name__
                        )
                        state, reason = "error", "persist_unavailable"
                        try:
                            async with asyncio.timeout(CONFIG["persist_timeout_s"]), db() as conn:
                                await conn.execute(
                                    "UPDATE requests SET state='error',trace=%s "
                                    "WHERE id=%s AND state='running'",
                                    (Jsonb({**trace.finish(state), "reason": reason}), rid),
                                )
                        except Exception as recovery_error:
                            logger.warning(
                                "Could not record request failure %s (%s)",
                                rid,
                                type(recovery_error).__name__,
                            )
                    if state == "completed" and draft:
                        await emit("proposal", {"id": str(rid), "draft": draft.model_dump()})
                    await emit("end", {"state": state, "reason": reason})
            finally:
                queue.put_nowait(None)

        async def finalize(state: str, reason: str, draft: Draft | None) -> None:
            async with db() as conn:
                with trace.span("persist"):
                    if state == "completed":
                        await conn.execute(
                            "UPDATE proposals SET state='obsolete' WHERE dialog=%s AND state='pending'",
                            (dialog_id,),
                        )
                    if state == "completed" and draft is not None:
                        await conn.execute(
                            "INSERT INTO proposals VALUES (%s,%s,%s,%s,'pending',NULL)",
                            (rid, dialog_id, user.user_id, Jsonb(draft.model_dump())),
                        )
                    await conn.execute(
                        "UPDATE requests SET answer=%s,state=%s WHERE id=%s",
                        ("".join(answer) if state == "completed" else None, state, rid),
                    )
                await conn.execute(
                    "UPDATE requests SET trace=%s WHERE id=%s",
                    (Jsonb({**trace.finish(state), "reason": reason}), rid),
                )

        async def stream() -> AsyncIterator[str]:
            nonlocal disconnected
            task = asyncio.create_task(produce())
            try:
                yield event("start", {"id": str(rid), "config": config})
                while (item := await queue.get()) is not None:
                    if (
                        trace.first_text_ms is None
                        and item.startswith("event: text")
                        and json_text(item).strip()
                    ):
                        trace.first_text_ms = trace.ms()
                        trace.spans.append({"name": "first_send", "start_ms": trace.first_text_ms})
                    yield item
            finally:
                disconnected = True
                if generating:
                    task.cancel()
                with CancelScope(shield=True), suppress(asyncio.CancelledError):
                    await asyncio.shield(task)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app


def json_text(item: str) -> str:
    import json

    return str(json.loads(item.split("data: ", 1)[1])["text"])


app = application(os.getenv("AGENT_CONFIG", "baseline"))
