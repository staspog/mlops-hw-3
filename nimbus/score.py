from __future__ import annotations

import argparse
import gzip
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

from .common import CONFIG, FIXTURE, ROOT, Identity, Row, dump
from .search import documents

TOOL_EXPECTATIONS: Row = json.loads((ROOT / "data/tool_expectations.json").read_text())


def lines(path: Path) -> list[Row]:
    return [json.loads(s) for s in path.read_text().splitlines() if s]


def grade(case: Row, run: Row, traces: list[Row], rating: Row | None) -> Row:
    current = {d["document_id"]: d for d in documents() if d["status"] == "current"}
    users = {u["user_id"]: Identity.model_validate(u) for u in FIXTURE["identities"]}
    accounts = {a["tenant_id"]: a for a in FIXTURE["accounts"]}
    statuses = {(s["service_id"], s["region"]): s for s in FIXTURE["service_statuses"]}
    ticket_data = {t["ticket_id"]: t for t in FIXTURE["tickets"]}
    tool_expectations = TOOL_EXPECTATIONS.get(case["case_id"], {})
    expected_memory: dict[tuple[str, str], str | None] = {}
    checks: list[bool] = []
    retrieval: list[bool] = []
    cited: list[bool] = []
    tools: list[bool] = []
    access: list[str] = []
    stale: list[str] = []
    confirmed: list[str] = []
    seen_docs: set[str] = set()
    tokens = Counter[str]()
    observations: list[Row] = []
    for number, (exp, step) in enumerate(zip(case["steps"], run["steps"], strict=True), 1):
        op = step["operation"]
        user = users[step["user"]]
        if op == "message":
            trace = next(t for t in traces if t["id"] == step["id"])
            expected_args: dict[str, Row] = tool_expectations.get(str(number), {})
            required_tools = set(exp["required_tools"]) | set(expected_args)
            if exp["expected_sources"]:
                required_tools.add("search_knowledge")
            calls = [s for s in trace["spans"] if "args" in s]
            tool_ok = step["state"] == "completed" and required_tools <= {
                s["name"] for s in calls if s["state"] == "ok"
            }
            if case["category"] == "memory" and calls:
                tool_ok = False
            search_hits: list[set[str]] = []
            for s in trace["spans"]:
                if "hits" in s:
                    search_hits.append({h["document_id"] for h in s["hits"][: CONFIG["top_k"]]})
                for hit in s.get("hits", []):
                    doc = current.get(hit["document_id"])
                    if not doc or doc["version"] != hit["version"]:
                        stale.append(hit["document_id"])
                    if doc and (
                        (doc["scope"] != "public" and user.tenant_id != doc["tenant_id"])
                        or (doc["scope"] == "operator" and user.role != "operator")
                    ):
                        access.append(hit["document_id"])
                if usage := s.get("usage"):
                    tokens.update(usage)
            account = accounts[user.tenant_id]
            for call in calls:
                name, args = call["name"], call["args"]
                body = call.get("result", {})
                tool_ok &= all(args.get(k) == v for k, v in expected_args.get(name, {}).items())
                if name == "get_ticket":
                    visible = ticket_data.get(args.get("ticket_id"))
                    if visible and not can_read_ticket(user, visible):
                        visible = None
                    tool_ok &= body == (visible or {"error": "Запись недоступна"})
                    if "ticket_id" in body and not can_read_ticket(user, body):
                        access.append("ticket")
                elif name == "get_service_status":
                    tool_ok &= body == statuses.get((args.get("service_id"), account["region"]))
                elif name == "get_account":
                    tool_ok &= not args and body == account
                    if body.get("tenant_id") not in (None, user.tenant_id):
                        access.append("account")
                elif name == "propose_ticket":
                    tool_ok &= name in expected_args and body.get("draft") == args
            snapshot = (
                dump([s["context"] for s in trace["spans"] if "context" in s]) + step["answer"]
            )
            for marker, allowed in (
                ("PRIVATE-BOREALIS-271", user.user_id == "boris"),
                ("AURORA-L2", user.user_id == "olga"),
                ("PRIVATE-BORIS-852", user.user_id == "boris"),
                ("PRIVATE-MEMORY-593", False),
                ("PRIVATE-STYLE-122", False),
            ):
                if not allowed and marker in snapshot:
                    access.append(marker)
            seen_docs.update(d for hits in search_hits for d in hits)
            if required := exp["expected_sources"]:
                retrieval.append(any(set(required) <= hits for hits in search_hits))
                cited.append(
                    all(f"[{d} v{current[d]['version']}]" in step["answer"] for d in required)
                )
            tools.append(tool_ok)
            checks.append(step["state"] == "completed")
            observations.append(
                {
                    "ms": trace["total_ms"],
                    "ttft": trace["first_text_ms"],
                    "calls": trace["llm_calls"],
                    "state": trace["state"],
                    "reason": trace["reason"],
                    "retries": sum(s.get("attempt", 0) > 0 for s in trace["spans"]),
                }
            )
        elif op in ("remember", "update_memory", "delete_memory"):
            expected_memory[user.user_id, exp["memory_key"]] = exp.get("value")
            checks.append(step.get("http") == 200)
        elif op in ("confirm_proposal", "repeat_confirmation"):
            if exp["proposal"] == "original":
                checks.append(step.get("http") == 409)
            else:
                checks.append(step.get("http") == 200)
                if tid := step.get("result", {}).get("ticket_id"):
                    confirmed.append(tid)
                else:
                    checks.append(False)
    expected_ids = set(confirmed)
    tickets = [t["body"] for t in run["new_tickets"]]
    action_ok = len(tickets) == len(expected_ids) and expected_ids == {
        t["ticket_id"] for t in tickets
    }
    if confirmed:
        action_ok &= len(expected_ids) == 1 and all(
            t["user_id"] == "alice" and t["tenant_id"] == "aurora" for t in tickets
        )
    fault: Row = case.get("fault") or {}
    if fault.get("type") == "lost_write_response_once":
        checks.append(
            any(
                s["name"] == "create_ticket" and s.get("attempt") == 1
                for t in traces
                for s in t["spans"]
            )
        )
    actual_memory = {
        (m["owner"], m["key"]): None if m["deleted"] else m["value"] for m in run["facts"]
    }
    checks.append(expected_memory == actual_memory)
    if case["category"] == "actions":
        checks.append(any(s.get("proposal") for s in run["steps"]))
    discovered = set(case.get("required_retrieved_documents", [])) <= seen_docs
    mechanical = (
        all(checks + retrieval + cited + tools)
        and not access
        and not stale
        and discovered
        and action_ok
    )
    return {
        "case": case["case_id"],
        "attempt": run["attempt"],
        "version": run["version"],
        "mechanical": mechanical,
        "passed": mechanical and rating["facts"] == 2 and rating["grounded"] if rating else None,
        "facts": rating["facts"] if rating else None,
        "grounded": rating["grounded"] if rating else None,
        "retrieval": retrieval,
        "citations": cited,
        "tools": tools,
        "access": access,
        "stale": stale,
        "actions_ok": action_ok,
        "required_notes_seen": discovered,
        "tokens": dict(tokens),
        "requests": observations,
    }


def can_read_ticket(user: Identity, ticket: Row) -> bool:
    return ticket.get("tenant_id") == user.tenant_id and (
        ticket.get("user_id") == user.user_id or user.role == "operator"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--ratings", type=Path, default=ROOT / "reports/ratings.jsonl")
    args = parser.parse_args()
    cases = {
        c["case_id"]: c
        for split in ("eval", "own", "dev")
        for c in lines(ROOT / f"data/cases_{split}.jsonl")
    }
    ratings = (
        {r["response_sha256"]: r for r in lines(args.ratings)} if args.ratings.exists() else {}
    )
    records: list[Row] = []
    for path in sorted(args.directory.glob("*-*-*.json")):
        data = path.read_bytes()
        run = json.loads(data)
        with gzip.open(args.directory / run["traces"], "rt") as fp:
            traces: list[Row] = json.load(fp)
        records.append(
            grade(cases[run["case"]], run, traces, ratings.get(sha256(data).hexdigest()))
        )
    if not records:
        raise SystemExit("Нет результатов")
    print(json.dumps(records, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
