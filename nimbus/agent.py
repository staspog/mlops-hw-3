from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Annotated, Literal

import httpx
from pydantic import Field, ValidationError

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
    b"".join(p.read_bytes() for p in sorted((ROOT / "nimbus").glob("*.py")))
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


async def model(
    client: httpx.AsyncClient,
    trace: Trace,
    stage: Literal["plan", "answer"],
    chat: list[Row],
    emit: Emit,
) -> str:
    limit: int = CONFIG["plan_tokens" if stage == "plan" else "output_tokens"]
    payload: Row = {
        "model": CONFIG["model"],
        "stream": True,
        "stream_options": {"include_usage": True},
        "max_tokens": limit,
        "top_p": CONFIG["top_p"],
        "temperature": CONFIG["temperature"],
        "presence_penalty": 0,
        "provider": {"sort": "price"},
        "reasoning_effort": "none",
        "messages": chat,
    }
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
                params={k: v for k, v in payload.items() if k != "messages"},
                first_chunk_ms=None,
                usage=None,
                cost_rub=None,
                cost_reason="нет подтверждённой ставки для модели",
            )
            try:
                async with client.stream(
                    "POST",
                    CONFIG["base_url"] + "/chat/completions",
                    json=payload,
                    headers={"Authorization": "Bearer " + os.environ.get("API_KEY", "")},
                ) as response:
                    span["http_status"] = response.status_code
                    response.raise_for_status()
                    done = False
                    reason = None
                    for_start = span["start_ms"]
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            done = True
                            break
                        chunk: Row = json.loads(data)
                        if chunk.get("error"):
                            raise Failed("provider_stream_error")
                        if chunk.get("usage"):
                            span["usage"] = chunk["usage"]
                        for choice in chunk.get("choices", []):
                            delta = choice.get("delta", {})
                            if span["first_chunk_ms"] is None and any(
                                delta.get(k) for k in ("content", "reasoning", "reasoning_content")
                            ):
                                span["first_chunk_ms"] = trace.ms() - for_start
                            reason = choice.get("finish_reason") or reason
                            fragment = delta.get("content") or ""
                            if fragment:
                                text += fragment
                                if stage == "answer":
                                    await emit("text", {"text": fragment})
                    if not done or not text.strip() or reason not in ("stop",):
                        raise Failed("output_limit" if reason == "length" else "incomplete_stream")
                    return text
            except (httpx.HTTPError, Failed) as exc:
                status = span.get("http_status", 0)
                retryable = isinstance(exc, httpx.TransportError) or status == 429 or status >= 500
                span.update(state="error", error=type(exc).__name__)
                if not retryable or attempt >= CONFIG["retries"] or (stage == "answer" and text):
                    if isinstance(exc, Failed):
                        raise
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


async def run_agent(
    client: httpx.AsyncClient,
    domain: httpx.AsyncClient,
    user: Identity,
    auth: str,
    dialog: str,
    question: str,
    trace: Trace,
    emit: Emit,
) -> Draft | None:
    async with db() as conn:
        with trace.span("history"):
            history = await (
                await conn.execute(
                    """SELECT question,answer FROM requests WHERE
                dialog=%s AND owner=%s AND state='completed' ORDER BY created DESC LIMIT 4""",
                    (dialog, user.user_id),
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
    raw = (await model(client, trace, "plan", messages("plan", question, context), emit)).strip()
    try:
        plan = Plan.model_validate_json(
            re.sub(r"^\x60\x60\x60(?:json)?\s*|\s*\x60\x60\x60$", "", raw)
        )
    except ValidationError as exc:
        raise Failed("invalid_plan") from exc
    if len(plan.calls) > CONFIG["tool_calls"]:
        raise Failed("tool_limit")
    draft = None
    seen: set[str] = set()
    results: list[Row] = []
    for call in plan.calls:
        with trace.span(call.name) as span:
            signature = dump([call.name, sorted(call.args.items())])
            if signature in seen:
                raise Failed("repeated_tool")
            seen.add(signature)
            span["args"] = call.args
            result: Row
            try:
                match call.name:
                    case "search_knowledge":
                        args = SearchArgs.model_validate(call.args)
                        query = args.query if CONFIG[trace.config]["rewrite_query"] else question
                        async with db() as conn:
                            docs = await search(conn, user, query)
                        span.update(
                            query=query,
                            filters={"current": True, "tenant": user.tenant_id, "role": user.role},
                            hits=docs,
                        )
                        context["documents"] = [d for d in docs if d["kind"] != "imported_note"]
                        rejected = [d["document_id"] for d in docs if d["kind"] == "imported_note"]
                        result = {"excluded_untrusted_notes": rejected}
                    case "get_account":
                        Empty.model_validate(call.args)
                        result = await domain_read(domain, auth, "/account")
                    case "get_ticket":
                        ticket = TicketArgs.model_validate(call.args)
                        result = await domain_read(domain, auth, "/tickets/" + ticket.ticket_id)
                    case "get_service_status":
                        service = StatusArgs.model_validate(call.args)
                        result = await domain_read(domain, auth, "/status/" + service.service_id)
                    case "propose_ticket":
                        draft = Draft.model_validate(call.args)
                        result = {"draft": draft.model_dump()}
                    case _:
                        raise Failed("unknown_tool")
            except ValidationError as exc:
                raise Failed("invalid_arguments") from exc
            except httpx.HTTPError as exc:
                raise Failed("tool_unavailable") from exc
            span["result"] = result
            results.append({"name": call.name, "result": result})
    context["results"] = results
    await model(client, trace, "answer", messages("answer", question, context), emit)
    return draft
