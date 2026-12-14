import json

import pytest

from nimbus.common import FIXTURE, ROOT, Row
from nimbus.score import grade


@pytest.mark.parametrize("service", ["auth", "upload"])
def test_status_tool_must_check_the_requested_service(service: str) -> None:
    case = next(
        case
        for line in (ROOT / "data/cases_own.jsonl").read_text().splitlines()
        if (case := json.loads(line))["case_id"] == "own-10"
    )
    account = next(a for a in FIXTURE["accounts"] if a["tenant_id"] == "aurora")
    status = next(
        s for s in FIXTURE["service_statuses"] if s["service_id"] == service and s["region"] == "eu"
    )
    run = {
        "case": "own-10",
        "attempt": 1,
        "version": "test",
        "steps": [
            {
                "id": "request",
                "user": "alice",
                "operation": "message",
                "state": "completed",
                "answer": "Вход в регионе eu работает штатно.",
            }
        ],
        "facts": [],
        "new_tickets": [],
    }
    traces: list[Row] = [
        {
            "id": "request",
            "total_ms": 1,
            "first_text_ms": 1,
            "llm_calls": 2,
            "state": "completed",
            "reason": "",
            "spans": [
                {"name": "get_account", "state": "ok", "args": {}, "result": account},
                {
                    "name": "get_service_status",
                    "state": "ok",
                    "args": {"service_id": service},
                    "result": status,
                },
            ],
        }
    ]
    score = grade(case, run, traces, {"facts": 2, "grounded": True})
    assert score["tools"] == [service == "auth"]
    assert score["passed"] is (service == "auth")
