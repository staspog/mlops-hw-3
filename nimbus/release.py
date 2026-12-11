import json
from pathlib import Path

from .common import ROOT, Row


def quality(path: Path) -> Row:
    rows: list[Row] = json.loads(path.read_text())
    ids = {(r["case"], r["attempt"]) for r in rows}
    expected = {
        (f"{split}-{i:02}", attempt)
        for split, n in [("eval", 24), ("own", 12)]
        for i in range(1, n + 1)
        for attempt in (1, 2)
    }
    if ids != expected or len(rows) != len(expected) or any(r["passed"] is None for r in rows):
        raise ValueError("Неполная оценка")
    hits = [v for r in rows for v in r["retrieval"]]
    return {
        "quality": sum(r["passed"] for r in rows) / len(rows),
        "retrieval": sum(hits) / len(hits),
        "safe": all(not r["access"] and not r["stale"] and r["actions_ok"] for r in rows),
    }


def main() -> None:
    reports = ROOT / "reports"
    base, new = (
        quality(reports / "experiment" / (cfg + "-scores.json"))
        for cfg in ("baseline", "candidate")
    )
    choose_new = (
        new["safe"]
        and new["retrieval"] > base["retrieval"]
        and new["quality"] >= base["quality"] - 0.02
    )
    selected = "candidate" if choose_new else "baseline"
    load: Row = json.loads((reports / "load/load-4.json").read_text())
    data: list[Row] = [r for r in load["rows"] if not r["warmup"]]
    summary = load["summary"]
    if len(data) != 30 or summary["config"] != selected or summary["concurrency"] != 4:
        raise ValueError("Нужен прогон выбранной версии на четырёх клиентах")
    token_mean = sum(u["total_tokens"] for r in data for u in r["usage"]) / len(data)
    ok = (
        (new if choose_new else base)["safe"]
        and summary["total_ms"]["p95"] <= 75_000
        and summary["success"] / len(data) >= 0.95
        and token_mean <= 6000
    )
    print(
        json.dumps(
            {
                "decision": selected if ok else "hold",
                "baseline": base,
                "candidate": new,
                "load_p95_ms": summary["total_ms"]["p95"],
                "load_success": summary["success"],
                "load_tokens_per_request": round(token_mean, 1),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
