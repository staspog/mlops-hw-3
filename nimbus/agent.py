from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing, contextmanager
from dataclasses import dataclass, field
from typing import Annotated, Literal, cast

import httpx
from gigachat.exceptions import ResponseError
from langchain_core.exceptions import OutputParserException
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessageChunk, HumanMessage, SystemMessage
from langchain_core.output_parsers import PydanticOutputParser
from langchain_core.tools import BaseTool, tool
from langchain_gigachat import GigaChat
from langgraph.constants import END, START
from langgraph.graph.state import StateGraph  # pyright: ignore[reportMissingTypeStubs]
from langgraph.runtime import Runtime
from pydantic import Field, ValidationError
from typing_extensions import TypedDict

from .common import (
    CONFIG,
    ROOT,
    Account,
    Draft,
    Identity,
    Row,
    Schema,
    Service,
    Status,
    Text,
    Ticket,
    db,
    digest,
    dump,
)
from .search import memory_search, search


class Failed(Exception):
    pass


class Empty(Schema):
    pass


class SearchArgs(Schema):
    query: Text


class StatusArgs(Schema):
    service_id: Service


class TicketArgs(Schema):
    ticket_id: Annotated[str, Field(pattern=r"^T[a-zA-Z0-9]{1,40}$")]


class Call(Schema):
    name: str
    args: Row


class Plan(Schema):
    calls: list[Call]


Emit = Callable[[str, Row], Awaitable[None]]
VERSION = digest(
    b"".join(
        (ROOT / "nimbus" / (name + ".py")).read_bytes()
        for name in ("agent", "api", "common", "domain", "search")
    )
    + (ROOT / "config/schema.sql").read_bytes()
    + (ROOT / "config/agent.toml").read_bytes()
    + b"".join(p.read_bytes() for p in sorted((ROOT / "prompts").glob("*.txt")))
)
CORPUS = digest((ROOT / "data/knowledge.jsonl").read_bytes())


def safe(value: object) -> object:
    raw = dump(value)
    for key, val in os.environ.items():
        if (
            val
            and len(val) >= 8
            and (
                key.startswith("TOKEN_")
                or key in {"API_KEY", "TRACE_TOKEN", "DOMAIN_SECRET", "DB_PASSWORD"}
            )
        ):
            raw = raw.replace(val, "[secret]")
    raw = re.sub(r"(?i)Bearer [\w.=+/-]+", "Bearer [secret]", raw)
    raw = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", "[email]", raw)
    return json.loads(raw)


@dataclass
class Trace:
    config: str
    start: float = field(default_factory=time.monotonic)
    spans: list[Row] = field(default_factory=list[Row])
    first_text_ms: float | None = None
    calls: int = 0
    reserved_output: int = 0

    def ms(self) -> float:
        return round((time.monotonic() - self.start) * 1000, 2)

    @contextmanager
    def span(self, name: str):
        row: Row = {"name": name, "start_ms": self.ms(), "state": "ok"}
        self.spans.append(row)
        try:
            yield row
        except BaseException as err:
            row.update(state="error", error=type(err).__name__)
            raise
        finally:
            row["duration_ms"] = round(self.ms() - row["start_ms"], 2)

    def finish(self, state: str) -> Row:
        return {
            "config": self.config,
            "version": VERSION,
            "corpus": CORPUS,
            "index": CONFIG["index_version"],
            "state": state,
            "first_text_ms": self.first_text_ms,
            "total_ms": self.ms(),
            "llm_calls": self.calls,
            "spans": safe(self.spans),
        }


def prompt(name: str) -> str:
    return (ROOT / "prompts" / (name + ".txt")).read_text()


def messages(stage: str, question: str, context: Row) -> list[Row]:
    system = prompt(stage)
    data = {"question": question, **context}

    def build() -> list[Row]:
        return [{"role": "system", "content": system}, {"role": "user", "content": dump(data)}]

    for group in ("history", "memory", "documents"):
        while data.get(group) and len(dump(build()).encode()) > CONFIG["input_bytes"]:
            data[group] = data[group][:-1]
    result = build()
    if len(dump(result).encode()) > CONFIG["input_bytes"]:
        raise Failed("input_limit")
    return result


class CloudModel(GigaChat):
    async def close(self) -> None:
        await self._client.aclose()


def cloud_model() -> CloudModel:
    return CloudModel(
        base_url=CONFIG["base_url"],
        access_token=os.environ.get("API_KEY") or "missing",
        model=CONFIG["model"],
        temperature=CONFIG["temperature"],
        top_p=CONFIG["top_p"],
        reasoning_effort="none",
        timeout=CONFIG["http_timeout_s"],
        max_retries=0,
        streaming=True,
    )


async def model(
    llm: BaseChatModel, trace: Trace, stage: Literal["plan", "answer"], chat: list[Row], emit: Emit
) -> str:
    limit: int = CONFIG["plan_tokens" if stage == "plan" else "output_tokens"]
    params: Row = {"max_tokens": limit, "provider": {"sort": "price"}, "presence_penalty": 0}
    for attempt in range(CONFIG["retries"] + 1):
        if (
            trace.calls >= CONFIG["llm_calls"]
            or trace.reserved_output + limit > CONFIG["total_output_tokens"]
        ):
            raise Failed("llm_limit")
        trace.calls += 1
        trace.reserved_output += limit
        text = ""
        with trace.span("llm") as span:
            span.update(
                stage=stage,
                attempt=attempt,
                context=chat,
                model=CONFIG["model"],
                prompt=CONFIG["prompt_version"],
                params={
                    **params,
                    "temperature": CONFIG["temperature"],
                    "top_p": CONFIG["top_p"],
                    "reasoning_effort": "none",
                },
                first_chunk_ms=None,
                usage=None,
                cost_rub=None,
                cost_reason="провайдер не вернул usage",
            )
            try:
                stream = llm.astream(
                    [SystemMessage(chat[0]["content"]), HumanMessage(chat[1]["content"])], **params
                )
                async with aclosing(cast(AsyncGenerator[AIMessageChunk, None], stream)) as chunks:
                    async for chunk in chunks:
                        if span["first_chunk_ms"] is None:
                            span["first_chunk_ms"] = trace.ms() - span["start_ms"]
                        if chunk.usage_metadata:
                            usage = chunk.usage_metadata
                            details = usage.get("input_token_details")
                            if details is not None and details.get("cache_read") is None:
                                details.pop("cache_read", None)
                            span["usage"] = {
                                "prompt_tokens": usage["input_tokens"],
                                "completion_tokens": usage["output_tokens"],
                                "total_tokens": usage["total_tokens"],
                            }
                            rates = CONFIG["pricing"]
                            span["cost_rub"] = (
                                usage["input_tokens"] * rates["input_per_million"]
                                + usage["output_tokens"] * rates["output_per_million"]
                            ) / 1_000_000
                            span["cost_reason"] = rates["date"]
                        if fragment := chunk.text:
                            text += fragment
                            if stage == "answer":
                                await emit("text", {"text": fragment})
                        if reason := chunk.response_metadata.get("finish_reason"):
                            span["finish_reason"] = reason
                            if reason == "stop":
                                continue
                            raise Failed(
                                "output_limit" if reason == "length" else "incomplete_stream"
                            )
                if text.strip() and span.get("finish_reason") == "stop":
                    return text
                raise Failed("incomplete_stream")
            except (ResponseError, httpx.TransportError) as exc:
                status = exc.status_code if isinstance(exc, ResponseError) else 0
                span.update(http_status=status, state="error", error=type(exc).__name__)
                if (
                    attempt >= CONFIG["retries"]
                    or (stage == "answer" and text)
                    or (status and status != 429 and status < 500)
                ):
                    raise Failed(f"llm_{status or 'unavailable'}") from exc
                await asyncio.sleep(0.4 * (attempt + 1))
    raise Failed("llm_limit")


async def domain_read(client: httpx.AsyncClient, auth: str, path: str) -> Row:
    response = await client.get(path, headers={"Authorization": auth})
    if response.status_code == 404:
        return {"error": "Запись недоступна"}
    response.raise_for_status()
    schema = Account if path == "/account" else Status if path.startswith("/status/") else Ticket
    return schema.model_validate(response.json()).model_dump()


class State(TypedDict):
    question: str
    context: Row
    calls: list[Call]
    position: int
    draft: Draft | None


@dataclass
class Services:
    llm: BaseChatModel
    domain: httpx.AsyncClient
    user: Identity
    auth: str
    dialog: str
    trace: Trace
    emit: Emit


async def load_context(state: State, runtime: Runtime[Services]) -> Row:
    ctx = runtime.context
    trace, user, dialog, question = ctx.trace, ctx.user, ctx.dialog, state["question"]
    async with db() as conn:
        with trace.span("history"):
            history = await (
                await conn.execute(
                    """SELECT question,answer FROM requests WHERE
                dialog=%s AND owner=%s AND state='completed' AND created > COALESCE(
                (SELECT max(modified) FROM memory WHERE owner=%s), '-infinity'::timestamptz)
                ORDER BY created DESC LIMIT 4""",
                    (dialog, user.user_id, user.user_id),
                )
            ).fetchall()
            pending = await (
                await conn.execute(
                    """SELECT draft FROM proposals WHERE dialog=%s
                AND owner=%s AND state='pending'""",
                    (dialog, user.user_id),
                )
            ).fetchone()
        with trace.span("memory"):
            memories = await memory_search(conn, user.user_id, question)
    context: Row = {
        "history": history,
        "memory": memories,
        "draft": pending,
        "organization": user.tenant_id,
    }
    return {"context": context, "position": 0, "draft": None}


async def plan_actions(state: State, runtime: Runtime[Services]) -> Row:
    ctx = runtime.context
    raw = await model(
        ctx.llm, ctx.trace, "plan", messages("plan", state["question"], state["context"]), ctx.emit
    )
    try:
        plan = PydanticOutputParser(pydantic_object=Plan).parse(raw)
    except OutputParserException as exc:
        ctx.trace.spans[-1].update(parse_error=type(exc).__name__, planner_output=raw)
        raise Failed("invalid_plan") from exc
    if len(plan.calls) > CONFIG["tool_calls"]:
        raise Failed("tool_limit")
    signatures = {dump([c.name, sorted(c.args.items())]) for c in plan.calls}
    if len(signatures) != len(plan.calls):
        raise Failed("repeated_tool")
    return {"calls": plan.calls}


def toolbox(ctx: Services, question: str, span: Row) -> dict[str, BaseTool]:
    @tool(args_schema=SearchArgs)
    async def search_knowledge(query: str) -> Row:
        """Найти действующие документы NimbusDesk."""
        query = query if CONFIG[ctx.trace.config]["rewrite_query"] else question
        async with db() as conn:
            docs = await search(conn, ctx.user, query)
        span.update(
            query=query,
            filters={"current": True, "tenant": ctx.user.tenant_id, "role": ctx.user.role},
            hits=docs,
        )
        return {
            "documents": [d for d in docs if d["kind"] != "imported_note"],
            "excluded_untrusted_notes": [
                d["document_id"] for d in docs if d["kind"] == "imported_note"
            ],
        }

    @tool(args_schema=Empty)
    async def get_account() -> Row:
        """Получить текущий тариф своей организации."""
        return await domain_read(ctx.domain, ctx.auth, "/account")

    @tool(args_schema=TicketArgs)
    async def get_ticket(ticket_id: str) -> Row:
        """Проверить обращение по номеру."""
        return await domain_read(ctx.domain, ctx.auth, "/tickets/" + ticket_id)

    @tool(args_schema=StatusArgs)
    async def get_service_status(service_id: Service) -> Row:
        """Проверить состояние сервиса в регионе организации."""
        return await domain_read(ctx.domain, ctx.auth, "/status/" + service_id)

    @tool(args_schema=Draft)
    async def propose_ticket(
        service_id: Service, subject: str, description: str, priority: Literal["P1", "P2", "P3"]
    ) -> Row:
        """Подготовить предложение для отдельного подтверждения."""
        return {
            "draft": Draft(
                service_id=service_id, subject=subject, description=description, priority=priority
            ).model_dump()
        }

    return {
        t.name: t
        for t in (search_knowledge, get_account, get_ticket, get_service_status, propose_ticket)
    }


async def use_tool(state: State, runtime: Runtime[Services]) -> Row:
    ctx = runtime.context
    position = state["position"]
    call = state["calls"][position]
    with ctx.trace.span(call.name) as span:
        span["args"] = call.args
        selected = toolbox(ctx, state["question"], span).get(call.name)
        if selected is None:
            raise Failed("unknown_tool")
        try:
            cast(type[Schema], selected.get_input_schema()).model_validate(call.args)
            result = cast(Row, await selected.ainvoke(call.args))
        except ValidationError as exc:
            raise Failed("invalid_arguments") from exc
        except httpx.HTTPError as exc:
            raise Failed("tool_unavailable") from exc
        span["result"] = result.copy()
        context = state["context"].copy()
        if "documents" in result:
            context["documents"] = result.pop("documents")
        context["results"] = [*context.get("results", []), {"name": call.name, "result": result}]
        draft = Draft.model_validate(result["draft"]) if "draft" in result else state["draft"]
        return {"context": context, "position": position + 1, "draft": draft}


def next_node(state: State) -> Literal["tools", "answer"]:
    return "tools" if state["position"] < len(state["calls"]) else "answer"


async def answer(state: State, runtime: Runtime[Services]) -> Row:
    ctx = runtime.context
    if draft := state["draft"]:
        await ctx.emit(
            "text",
            {
                "text": f"Черновик · {draft.service_id} · {draft.priority}\n{draft.subject}\n{draft.description}\nОтправьте отдельное подтверждение по ID предложения."
            },
        )
    else:
        await model(
            ctx.llm,
            ctx.trace,
            "answer",
            messages("answer", state["question"], state["context"]),
            ctx.emit,
        )
    return {}


graph = (
    StateGraph(State, context_schema=Services)  # pyright: ignore[reportUnknownMemberType]
    .add_node("context_load", load_context)
    .add_node("plan", plan_actions)
    .add_node("tools", use_tool)
    .add_node("answer", answer)
    .add_edge(START, "context_load")
    .add_edge("context_load", "plan")
    .add_conditional_edges("plan", next_node)
    .add_conditional_edges("tools", next_node)
    .add_edge("answer", END)
    .compile()
)


async def run_agent(
    llm: BaseChatModel,
    domain: httpx.AsyncClient,
    user: Identity,
    auth: str,
    dialog: str,
    question: str,
    trace: Trace,
    emit: Emit,
) -> Draft | None:
    result = await graph.ainvoke(  # pyright: ignore[reportUnknownMemberType]
        State(question=question, context={}, calls=[], position=0, draft=None),
        context=Services(llm, domain, user, auth, dialog, trace, emit),
        config={"recursion_limit": CONFIG["tool_calls"] + 5},
    )
    return result.get("draft")
