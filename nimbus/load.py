import argparse
import asyncio
import json
import math
import statistics
import time
from pathlib import Path
from uuid import uuid4

import httpx

from .client import auth
from .common import Row, db, dump, one

MIX = (
    "Какой сейчас тариф у нашей организации?",
    "На Team можно загрузить файл 800 МиБ?",
    "Проверь доступность входа в нашем регионе.",
)


def percentiles(values: list[float]) -> Row:
    values = sorted(values)
    return (
        {"p50": statistics.median(values), "p95": values[math.ceil(0.95 * len(values)) - 1]}
        if values
        else {}
    )


async def load(config: str, concurrency: int, out: Path) -> None:
    slots = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8800", headers=auth("alice"), timeout=100
    ) as c:
        health = (await c.get("/health")).raise_for_status().json()
        if not health["ready"] or health["config"] != config:
            raise ValueError("Запустите make up CONFIG=" + config)

        async def request(i: int, warmup: bool) -> Row:
            async with slots:
                dialog = (await c.post("/dialogs")).raise_for_status().json()["id"]
                t = time.monotonic()
                row: Row = {
                    "i": i,
                    "config": config,
                    "warmup": warmup,
                    "question": MIX[i % 3],
                    "first_ms": None,
                }
                event = ""
                try:
                    async with c.stream(
                        "POST",
                        f"/dialogs/{dialog}/messages",
                        json={"text": row["question"], "idempotency_key": str(uuid4())},
                    ) as r:
                        r.raise_for_status()
                        async for line in r.aiter_lines():
                            if line.startswith("event: "):
                                event = line[7:]
                            if not line.startswith("data: "):
                                continue
                            data: Row = json.loads(line[6:])
                            if event == "start":
                                row["id"] = data["id"]
                            if event == "text" and data["text"].strip() and row["first_ms"] is None:
                                row["first_ms"] = round((time.monotonic() - t) * 1000, 2)
                            if event == "end":
                                row.update(data)
                except httpx.HTTPError as exc:
                    row.update(state="error", reason=type(exc).__name__)
                row["duration_ms"] = round((time.monotonic() - t) * 1000, 2)
                row.setdefault("state", "error")
                if "id" in row:
                    async with db() as conn:
                        trace = (
                            await one(conn, "SELECT trace FROM requests WHERE id=%s", (row["id"],))
                        )["trace"]
                    if trace:
                        row.update(
                            version=trace["version"],
                            llm_calls=trace["llm_calls"],
                            usage=[s["usage"] for s in trace["spans"] if s.get("usage")],
                            retries=sum(s.get("attempt", 0) > 0 for s in trace["spans"]),
                        )
                return row

        warm = await request(0, True)
        t = time.monotonic()
        rows = await asyncio.gather(*(request(i, False) for i in range(30)))
        elapsed = time.monotonic() - t
    summary: Row = {
        "config": config,
        "concurrency": concurrency,
        "requests": len(rows),
        "success": sum(r["state"] == "completed" for r in rows),
        "first_ms": percentiles([r["first_ms"] for r in rows if r["first_ms"] is not None]),
        "total_ms": percentiles([r["duration_ms"] for r in rows]),
        "throughput_per_s": len(rows) / elapsed,
        "elapsed_s": elapsed,
    }
    await asyncio.to_thread(out.mkdir, parents=True, exist_ok=True)
    (out / f"load-{concurrency}.json").write_text(
        dump({"summary": summary, "rows": [warm, *rows]}) + "\n"
    )
    print(dump(summary), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", choices=["baseline", "candidate"], required=True)
    parser.add_argument("--concurrency", type=int, choices=[1, 4, 8], required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    asyncio.run(load(args.config, args.concurrency, args.out))
