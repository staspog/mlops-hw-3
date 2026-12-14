import os
import subprocess
from pathlib import Path
from uuid import uuid4

import httpx

from .client import auth, events
from .common import ROOT, Row, dump


def switch(config: str) -> None:
    subprocess.run(
        ["docker", "compose", "up", "-d", "--no-deps", "--no-build", "--wait", "chat"],
        cwd=ROOT,
        env={**os.environ, "CONFIG": config},
        check=True,
    )


def main() -> None:
    records: list[Row] = []
    with httpx.Client(base_url="http://127.0.0.1:8800", headers=auth("alice"), timeout=90) as c:
        switch("baseline")
        dialog = c.post("/dialogs").raise_for_status().json()["id"]
        try:
            for config, text in (
                ("baseline", "Какой у моей организации тариф?"),
                ("candidate", "А какой предел размера файла у этого тарифа?"),
                ("baseline", "Проверь текущее состояние загрузки у нас."),
            ):
                if records:
                    switch(config)
                prior = c.get("/dialogs/" + dialog).raise_for_status().json()
                assert [r["id"] for r in prior] == [r["id"] for r in records]
                r = c.post(
                    f"/dialogs/{dialog}/messages",
                    json={"text": text, "idempotency_key": str(uuid4())},
                ).raise_for_status()
                result = list(events(r.text))
                start = dict(result)["start"]
                assert start["config"] == config and dict(result)["end"]["state"] == "completed"
                records.append(
                    {"config": config, "id": start["id"], "previous": [v["id"] for v in prior]}
                )
        finally:
            switch("baseline")
        history = c.get("/dialogs/" + dialog).raise_for_status().json()
        assert [r["id"] for r in history] == [r["id"] for r in records]
        path = Path("reports/rollout.json")
        path.write_text(dump({"dialog": dialog, "steps": records, "history": history}) + "\n")
        print(path)


if __name__ == "__main__":
    main()
