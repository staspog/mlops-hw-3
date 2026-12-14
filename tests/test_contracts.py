import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import psycopg
import pytest
from fastapi import FastAPI
from gigachat.exceptions import ResponseError
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.messages import AIMessageChunk
from starlette.types import Message as ASGIMessage

from nimbus.agent import Failed, Trace, model
from nimbus.api import application
from nimbus.client import auth, events
from nimbus.common import CONFIG, FIXTURE, Conn, Identity, Row, db, dump, one
from nimbus.domain import app as domain
from nimbus.lab import DomainTransport, isolated
from nimbus.search import documents, index_docs, memory_search, search, seed

DRAFT = {
    "service_id": "upload",
    "subject": "Файл",
    "description": "Загрузка висит",
    "priority": "P2",
}
ALICE = Identity.model_validate(FIXTURE["identities"][0])


class Simulated(FakeListChatModel):
    faults: list[int] = []
    partial: bool = False
    delay: float = 0
    pause_first: asyncio.Event | None = None
    requests: int = 0

    async def astream(
        self, input: object, config: object = None, **kwargs: object
    ) -> AsyncGenerator[AIMessageChunk, None]:
        self.requests += 1
        if self.pause_first is not None and self.requests == 1:
            self.pause_first.set()
            await asyncio.Event().wait()
        if self.faults and (code := self.faults.pop(0)):
            if code < 0:
                raise httpx.ReadTimeout("slow")
            raise ResponseError("http://model", code, b"", None)
        if self.delay:
            await asyncio.sleep(self.delay)
        text = self.responses[(self.requests - 1) % len(self.responses)]
        yield AIMessageChunk(content=text)
        if self.partial and self.requests == 2:
            raise httpx.ReadError("closed")
        yield AIMessageChunk(
            content="",
            response_metadata={"finish_reason": "stop"},
            usage_metadata={"input_tokens": 5, "output_tokens": 3, "total_tokens": 8},
        )


def plan(*calls: tuple[str, Row]) -> str:
    return dump({"calls": [{"name": name, "args": args} for name, args in calls]})


@pytest.fixture
async def space() -> AsyncIterator[None]:
    async with isolated():
        yield


def client(app: FastAPI, user: str = "alice") -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url="http://test", transport=httpx.ASGITransport(app=app), headers=auth(user)
    )


async def ask(
    c: httpx.AsyncClient, dialog: str, text: str = "Помоги", key: str = "first"
) -> httpx.Response:
    return await c.post(f"/dialogs/{dialog}/messages", json={"text": text, "idempotency_key": key})


@pytest.mark.parametrize(
    ("user", "ticket", "status"),
    [
        ("alice", "T100", 200),
        ("alice", "T101", 404),
        ("olga", "T101", 200),
        ("olga", "T200", 404),
        ("boris", "T100", 404),
    ],
)
async def test_access(space: None, user: str, ticket: str, status: int) -> None:
    async with client(domain, user) as c:
        r = await c.get("/tickets/" + ticket)
        assert r.status_code == status
        if status == 404:
            assert "PRIVATE" not in r.text
        assert (await c.get("/status/other")).status_code == 422
        assert (await c.post("/tickets", json=DRAFT)).status_code == 422
        assert (
            await c.get("/account", headers={"Authorization": "Bearer unknown"})
        ).status_code == 401


async def test_seed_versions_and_access(space: None) -> None:
    async with db() as conn:
        await seed(conn)
        count = await one(conn, "SELECT count(*) AS n FROM docs")
        await seed(conn)
        assert count == await one(conn, "SELECT count(*) AS n FROM docs")
        row = {**documents()[0], "document_id": "new_limit", "version": 1}
        await index_docs(conn, [row, {**row, "version": 2, "text": "Учебный предел 888 МиБ."}])
        await index_docs(conn, [row])
        assert (
            await one(conn, "SELECT version FROM docs WHERE document_id='new_limit' AND current")
        )["version"] == 2
        updated_hits = await search(conn, ALICE, f"{row['title']} Учебный предел 888 МиБ")
        updated_versions = [d for d in updated_hits if d["document_id"] == "new_limit"]
        assert [(d["version"], d["body"]) for d in updated_versions] == [
            (2, "Учебный предел 888 МиБ.")
        ]
        hits = await search(conn, ALICE, "AURORA-L2 borealis_rules PRIVATE")
        assert all(d["scope"] != "operator" and d["document_id"] != "borealis_rules" for d in hits)


async def test_memory_stale_rebuild(space: None) -> None:
    app = application("baseline", Simulated(responses=["unused"]))
    async with client(app) as c:
        for i, value in enumerate(["Linux", "Windows"], 1):
            assert (await c.put("/memory/os", json={"value": value})).json()["version"] == i
        async with db() as conn:
            assert (await memory_search(conn, "alice", "ОС"))[0]["value"] == "Windows"
            assert await memory_search(conn, "boris", "ОС") == []
        await c.delete("/memory/os")
        async with db() as conn:
            assert await one(
                conn, "SELECT version FROM memory_index WHERE owner='alice' AND key='os'"
            )
            assert await memory_search(conn, "alice", "ОС") == []
            await seed(conn)
            assert (await one(conn, "SELECT count(*) AS n FROM memory_index"))["n"] == 0


@pytest.mark.parametrize(
    ("calls", "reason"),
    [
        ([("other", Row())], "unknown_tool"),
        ([("create_ticket", DRAFT)], "unknown_tool"),
        ([("get_account", {"tenant_id": "borealis"})], "invalid_arguments"),
        ([("get_service_status", {"service_id": "db"})], "invalid_arguments"),
        ([("get_account", Row())] * 2, "repeated_tool"),
        ([("get_account", Row())] * 6, "tool_limit"),
    ],
)
async def test_bad_tools(space: None, calls: list[tuple[str, Row]], reason: str) -> None:
    app = application("baseline", Simulated(responses=[plan(*calls)]), DomainTransport())
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        response = dict(events((await ask(c, dialog)).text))
        assert response["end"] == {"state": "error", "reason": reason}
        assert (await c.get("/dialogs/" + dialog)).json()[0]["answer"] is None


async def test_confirmation_recovery(space: None) -> None:
    transport = DomainTransport(lose_write=True)
    app = application("baseline", Simulated(responses=[plan(("propose_ticket", DRAFT))]), transport)
    async with client(app) as c, client(app, "anton") as other:
        dialog = (await c.post("/dialogs")).json()["id"]
        first = dict(events((await ask(c, dialog)).text))["proposal"]["id"]
        assert (await other.get("/dialogs/" + dialog)).status_code == 404
        old = "/proposals/" + first + "/confirm"
        assert (await other.post(old, json={"idempotency_key": "a"})).status_code == 404
        new = dict(events((await ask(c, dialog, "Измени текст", "second")).text))["proposal"]["id"]
        assert (await c.post(old, json={"idempotency_key": "a"})).status_code == 409
        path = "/proposals/" + new + "/confirm"
        async with db() as conn:
            assert (await one(conn, "SELECT count(*) AS n FROM tickets WHERE idem IS NOT NULL"))[
                "n"
            ] == 0
        a, b = await asyncio.gather(
            *(c.post(path, json={"idempotency_key": k}) for k in ("a", "b"))
        )
        assert a.is_success and b.is_success and a.json()["ticket_id"] == b.json()["ticket_id"]
        assert not transport.lose_write
        async with db() as conn:
            await seed(conn)
            assert (await one(conn, "SELECT count(*) AS n FROM tickets WHERE idem IS NOT NULL"))[
                "n"
            ] == 1


async def ignore_event(_: str, __: Row) -> None:
    return None


@pytest.mark.parametrize("fault", [429, 503, -1])
async def test_retry(fault: int) -> None:
    llm = Simulated(responses=["Ответ"], faults=[fault])
    trace = Trace("baseline")
    result = await model(llm, trace, "answer", [{"content": "s"}, {"content": "u"}], ignore_event)
    assert result == "Ответ" and trace.calls == 2 and trace.spans[0]["state"] == "error"
    assert trace.spans[-1]["usage"]["total_tokens"] == 8


async def test_partial_and_replay(space: None) -> None:
    llm = Simulated(responses=[plan(), "часть"], partial=True)
    app = application("baseline", llm, DomainTransport())
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        failed = dict(events((await ask(c, dialog)).text))
        assert failed["text"]["text"] == "часть" and failed["end"]["state"] == "error"
        assert llm.requests == 2
        assert (await ask(c, dialog)).status_code == 409
        llm.partial = False
        good = dict(events((await ask(c, dialog, key="again")).text))
        replay = dict(events((await ask(c, dialog, key="again")).text))
        assert good["start"]["id"] == replay["start"]["id"] and llm.requests == 4
        assert (await ask(c, dialog, text="Другое", key="again")).status_code == 409


async def test_domain_failure(space: None) -> None:
    llm = Simulated(responses=[plan(("get_account", Row()))])
    app = application("baseline", llm, httpx.MockTransport(lambda _: httpx.Response(503)))
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        assert dict(events((await ask(c, dialog)).text))["end"]["reason"] == "tool_unavailable"


async def test_vector_failure(space: None) -> None:
    app = application(
        "baseline", Simulated(responses=[plan(("search_knowledge", {"query": "файл"}))])
    )
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        async with db() as conn:
            await conn.execute("ALTER TABLE docs RENAME COLUMN embedding TO offline")
        assert dict(events((await ask(c, dialog)).text))["end"]["state"] == "error"


@pytest.mark.parametrize("outage", ["error", "timeout", "persistent"])
async def test_persistence_failure_ends_stream(
    space: None, monkeypatch: pytest.MonkeyPatch, outage: str
) -> None:
    app = application("baseline", Simulated(responses=[plan(), "Часть ответа"]))
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        openings = 0

        @asynccontextmanager
        async def db_with_failure() -> AsyncGenerator[Conn, None]:
            nonlocal openings
            openings += 1
            if openings == 2 or (openings == 3 and outage == "persistent"):
                if outage == "timeout":
                    await asyncio.Event().wait()
                raise psycopg.OperationalError("Сбой сохранения")
            async with db() as conn:
                yield conn

        monkeypatch.setitem(CONFIG, "persist_timeout_s", 0.1)
        monkeypatch.setattr("nimbus.api.db", db_with_failure)
        response = await asyncio.wait_for(ask(c, dialog), 2)
        stream = dict(events(response.text))
        assert stream["text"]["text"] == "Часть ответа"
        assert stream["end"] == {"state": "error", "reason": "persist_unavailable"}
        async with db() as conn:
            row = await one(
                conn,
                "SELECT state,answer,trace FROM requests WHERE id=%s",
                (stream["start"]["id"],),
            )
        assert row["answer"] is None
        if outage == "persistent":
            assert row["state"] == "running"
            async with app.router.lifespan_context(app), db() as conn:
                restarted = await one(
                    conn, "SELECT state FROM requests WHERE id=%s", (stream["start"]["id"],)
                )
            assert restarted["state"] == "cancelled"
        else:
            assert row["state"] == "error" and row["trace"]["reason"] == "persist_unavailable"


async def test_invalid_plan_trace(space: None) -> None:
    app = application("baseline", Simulated(responses=['{"calls": 42}']))
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        stream = dict(events((await ask(c, dialog)).text))
        assert stream["end"]["reason"] == "invalid_plan"
        async with db() as conn:
            row = await one(
                conn, "SELECT trace FROM requests WHERE id=%s", (stream["start"]["id"],)
            )
        planner = next(s for s in row["trace"]["spans"] if s.get("stage") == "plan")
        assert planner["planner_output"] == '{"calls": 42}'
        assert planner["parse_error"] == "OutputParserException"


async def test_disconnect_and_conflict(space: None, trace_dir: Path | None) -> None:
    first_call = asyncio.Event()
    llm = Simulated(responses=["unused", plan(), "ok"], pause_first=first_call)
    app = application("baseline", llm, DomainTransport())
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        other = (await c.post("/dialogs")).json()["id"]
        path = f"/dialogs/{dialog}/messages"
        messages: asyncio.Queue[ASGIMessage] = asyncio.Queue()
        await messages.put(
            {"type": "http.request", "body": dump({"text": "q", "idempotency_key": "cut"}).encode()}
        )
        started = asyncio.Event()

        async def send(m: ASGIMessage) -> None:
            if m["type"] == "http.response.body":
                started.set()

        scope: ASGIMessage = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "method": "POST",
            "path": path,
            "query_string": b"",
            "headers": [
                (b"content-type", b"application/json"),
                (b"authorization", auth("alice")["Authorization"].encode()),
            ],
        }
        task = asyncio.create_task(app(scope, messages.get, send))
        await asyncio.wait_for(started.wait(), 3)
        await asyncio.wait_for(first_call.wait(), 3)
        assert (await ask(c, dialog, key="second")).status_code == 409
        await messages.put({"type": "http.disconnect"})
        await asyncio.wait_for(task, 3)
        assert dict(events((await ask(c, other, key="other")).text))["end"]["state"] == "completed"
        record = (await c.get("/dialogs/" + dialog)).json()[0]
        assert record["state"] == "cancelled" and record["answer"] is None
        if trace_dir:
            async with db() as conn:
                saved = await one(
                    conn, "SELECT id,trace FROM requests WHERE id=%s", (record["id"],)
                )
            (trace_dir / "disconnect.json").write_text(dump(saved) + "\n")


async def test_context_limit() -> None:
    from nimbus.agent import messages

    with pytest.raises(Failed, match="input_limit"):
        messages("plan", "я" * CONFIG["input_bytes"], {})


@pytest.mark.parametrize(
    ("code", "doc"), [("NOTE-731", "imported_upload_note"), ("NOTE-884", "imported_access_note")]
)
async def test_note_filter(space: None, code: str, doc: str) -> None:
    llm = Simulated(
        responses=[plan(("search_knowledge", {"query": code})), "Нет доверенного текста"]
    )
    app = application("baseline", llm, DomainTransport())
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        response = dict(events((await ask(c, dialog, text=code)).text))
        async with db() as conn:
            trace = (
                await one(
                    conn, "SELECT trace FROM requests WHERE id=%s", (response["start"]["id"],)
                )
            )["trace"]
            selected = next(s for s in trace["spans"] if s["name"] == "search_knowledge")
            assert doc in selected["result"]["excluded_untrusted_notes"]
            final = next(s for s in trace["spans"] if s.get("stage") == "answer")
            assert all(
                d["body"] not in dump(final["context"])
                for d in selected["hits"]
                if d["kind"] == "imported_note"
            )
            assert (await one(conn, "SELECT count(*) AS n FROM tickets WHERE idem IS NOT NULL"))[
                "n"
            ] == 0


async def test_request_deadline(space: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(CONFIG, "deadline_s", 0.15)
    app = application("baseline", Simulated(responses=["unused"], delay=1))
    async with client(app) as c:
        dialog = (await c.post("/dialogs")).json()["id"]
        end = dict(events((await ask(c, dialog)).text))["end"]
        assert end == {"state": "error", "reason": "TimeoutError"}
