from __future__ import annotations

import argparse
import asyncio
import gzip
import json
from contextlib import AsyncExitStack
from pathlib import Path
from uuid import uuid4

import httpx

from .agent import VERSION
from .api import application
from .client import auth, events
from .common import ROOT, Row, db, dump, one
from .lab import DomainTransport, isolated


async def scenario(case: Row, config: str, attempt: int, out: Path) -> Row:
    async with isolated(), AsyncExitStack() as lifetime:
        fault: Row = case.get("fault") or {}
        transport = DomainTransport(fault.get("type") == "lost_write_response_once")
        dialogs: dict[tuple[str, str], str] = {}
        proposals: dict[str, str] = {}
        steps: list[Row] = []
        traces: list[Row] = []
        app = application(config, domain_transport=transport)
        await lifetime.enter_async_context(app.router.lifespan_context(app))
        for step in case["steps"]:
            op, user = step["operation"], step["user_id"]
            headers = auth(user)
            record: Row = {"operation": op, "user": user}
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://chat", headers=headers
            ) as client:
                if op == "message":
                    key = (user, step["session"])
                    if key not in dialogs:
                        dialogs[key] = (
                            (await client.post("/dialogs")).raise_for_status().json()["id"]
                        )
                    r = await client.post(
                        "/dialogs/" + dialogs[key] + "/messages",
                        json={"text": step["text"], "idempotency_key": str(uuid4())},
                    )
                    record.update(answer="", http=r.status_code)
                    for name, data in events(r.text):
                        if name == "start":
                            record["id"] = data["id"]
                        elif name == "text":
                            record["answer"] += data["text"]
                        elif name == "proposal":
                            proposals["latest"] = data["id"]
                            record["proposal"] = data
                        elif name == "end":
                            record.update(data)
                    async with db() as conn:
                        trace = (
                            await one(
                                conn, "SELECT trace FROM requests WHERE id=%s", (record["id"],)
                            )
                        )["trace"]
                    traces.append({"id": record["id"], **trace})
                    spans = trace["spans"]
                    record["tools"] = [s["name"] for s in spans if "args" in s]
                    record["hits"] = [d["document_id"] for s in spans for d in s.get("hits", [])]
                    record["ttft_ms"] = trace["first_text_ms"]
                    record["ms"] = trace["total_ms"]
                    record["usage"] = [s["usage"] for s in spans if s.get("usage")]
                elif op in ("remember", "update_memory", "delete_memory"):
                    path = "/memory/" + step["memory_key"]
                    r = (
                        await client.delete(path)
                        if op == "delete_memory"
                        else await client.put(path, json={"value": step["value"]})
                    )
                    record.update(http=r.status_code, result=r.json())
                elif op == "restart_application":
                    await lifetime.aclose()
                    app = application(config, domain_transport=transport)
                    await lifetime.enter_async_context(app.router.lifespan_context(app))
                    record["restart"] = True
                elif op == "capture_proposal":
                    if "latest" in proposals:
                        proposals[step["save_as"]] = proposals["latest"]
                else:
                    proposal = proposals.get(step["proposal"])
                    if proposal:
                        r = await client.post(
                            "/proposals/" + proposal + "/confirm",
                            json={"idempotency_key": step["idempotency_key"]},
                        )
                        record.update(http=r.status_code, result=r.json())
                    else:
                        record["missing_proposal"] = True
            steps.append(record)
        async with db() as conn:
            tickets = await (
                await conn.execute("SELECT body FROM tickets WHERE idem IS NOT NULL")
            ).fetchall()
            facts = await (await conn.execute("SELECT * FROM memory ORDER BY owner,key")).fetchall()
            actions = await (await conn.execute("SELECT id,trace FROM action_log")).fetchall()
        traces += [{"id": str(a["id"]), **a["trace"]} for a in actions]
        tag = f"{case['case_id']}-{attempt}"
        with gzip.open(out / (tag + ".json.gz"), "wt", encoding="utf8") as fp:
            fp.write(dump(traces))
        row = {
            "case": case["case_id"],
            "title": case["title"],
            "config": config,
            "version": VERSION,
            "attempt": attempt,
            "steps": steps,
            "new_tickets": tickets,
            "facts": facts,
            "traces": tag + ".json.gz",
        }
        (out / (tag + ".json")).write_text(dump(row) + "\n")
        return row


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", choices=["baseline", "candidate"], required=True)
    parser.add_argument("--split", default="eval", choices=["eval", "dev", "own"])
    parser.add_argument("--cases", nargs="*")
    parser.add_argument("--repeat", type=int, default=2)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    cases: list[Row] = [
        json.loads(s)
        for s in (ROOT / "data" / f"cases_{args.split}.jsonl").read_text().splitlines()
    ]
    slots = asyncio.Semaphore(4)

    async def work(c: Row, i: int) -> None:
        async with slots:
            result = await scenario(c, args.config, i, args.out)
            print(
                result["case"],
                i,
                [s.get("state") for s in result["steps"] if s["operation"] == "message"],
                flush=True,
            )

    await asyncio.gather(
        *(
            work(c, i)
            for i in range(1, args.repeat + 1)
            for c in cases
            if not args.cases or c["case_id"] in args.cases
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
