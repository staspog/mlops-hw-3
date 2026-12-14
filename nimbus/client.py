import argparse
import json
import os
from collections.abc import Iterator
from uuid import uuid4

import httpx

from .common import Row


def auth(user: str) -> dict[str, str]:
    return {"Authorization": "Bearer " + os.environ["TOKEN_" + user.upper()]}


def events(text: str) -> Iterator[tuple[str, Row]]:
    name = ""
    for line in text.splitlines():
        if line.startswith("event: "):
            name = line[7:]
        if line.startswith("data: "):
            yield name, json.loads(line[6:])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command", choices=["new", "ask", "history", "remember", "forget", "confirm"]
    )
    parser.add_argument("args", nargs="*")
    parser.add_argument("--user", default="alice")
    parser.add_argument("--key", default=str(uuid4()))
    p = parser.parse_args()
    a: list[str] = p.args
    with httpx.Client(base_url="http://127.0.0.1:8800", headers=auth(p.user), timeout=90) as c:
        if p.command == "new" and not a:
            print(c.post("/dialogs").raise_for_status().json()["id"])
        elif p.command == "ask" and len(a) == 2:
            with c.stream(
                "POST", f"/dialogs/{a[0]}/messages", json={"text": a[1], "idempotency_key": p.key}
            ) as r:
                r.raise_for_status()
                kind = ""
                for line in r.iter_lines():
                    if line.startswith("event: "):
                        kind = line[7:]
                    elif line.startswith("data: "):
                        data: Row = json.loads(line[6:])
                        if kind == "text":
                            print(data["text"], end="", flush=True)
                        else:
                            print("\n" + kind, json.dumps(data, ensure_ascii=False))
        elif p.command == "history" and len(a) == 1:
            print(c.get("/dialogs/" + a[0]).raise_for_status().json())
        elif p.command == "remember" and len(a) == 2:
            print(c.put("/memory/" + a[0], json={"value": a[1]}).raise_for_status().json())
        elif p.command == "forget" and len(a) == 1:
            print(c.delete("/memory/" + a[0]).raise_for_status().json())
        elif p.command == "confirm" and len(a) == 1:
            print(
                c.post("/proposals/" + a[0] + "/confirm", json={"idempotency_key": p.key})
                .raise_for_status()
                .json()
            )
        else:
            parser.error("Проверьте аргументы команды")


if __name__ == "__main__":
    main()
