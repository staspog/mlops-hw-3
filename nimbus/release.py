import argparse
import json
from pathlib import Path

from .agent import VERSION
from .common import ROOT, Row
from .load import percentiles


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
    versions = {r["version"] for r in rows}
    if len(versions) != 1:
        raise ValueError(f"Смешаны версии агента: {path}")
    hits = [v for r in rows for v in r["retrieval"]]
    return {
        "version": versions.pop(),
        "quality": sum(r["passed"] for r in rows) / len(rows),
        "retrieval": sum(hits) / len(hits),
        "safe": all(not r["access"] and not r["stale"] and r["actions_ok"] for r in rows),
    }


def main() -> None:
    reports = ROOT / "reports"
    parser = argparse.ArgumentParser()
    parser.add_argument("--experiment", type=Path, default=reports / "experiment")
    parser.add_argument("--load", type=Path, default=reports / "load/load-4.json")
    parser.add_argument("--require-current", action="store_true")
    args = parser.parse_args()
    base, new = (
        quality(args.experiment / (cfg + "-scores.json")) for cfg in ("baseline", "candidate")
    )
    evaluated_version = base["version"]
    if new["version"] != evaluated_version:
        raise ValueError("Baseline и candidate должны быть оценены на одной сборке")
    choose_new = (
        new["safe"]
        and new["retrieval"] > base["retrieval"]
        and new["quality"] >= base["quality"] - 0.02
    )
    selected = "candidate" if choose_new else "baseline"
    load: Row = json.loads(args.load.read_text())
    data: list[Row] = [r for r in load["rows"] if not r["warmup"]]
    summary = load["summary"]
    if (
        len(data) != 30
        or summary["concurrency"] != 4
        or any(r["config"] != selected or r.get("version") != evaluated_version for r in data)
    ):
        raise ValueError("Нужен прогон выбранной версии на четырёх клиентах")
    total_p95 = percentiles([r["duration_ms"] for r in data])["p95"]
    success = sum(r["state"] == "completed" for r in data)
    token_mean = sum(u["total_tokens"] for r in data for u in r["usage"]) / len(data)
    ok = (
        (new if choose_new else base)["safe"]
        and (not args.require_current or evaluated_version == VERSION)
        and total_p95 <= 75_000
        and success / len(data) >= 0.95
        and token_mean <= 6000
    )
    print(
        json.dumps(
            {
                "decision": selected if ok else "hold",
                "evaluated_version": evaluated_version,
                "working_version": VERSION,
                "baseline": base,
                "candidate": new,
                "load_p95_ms": total_p95,
                "load_success": success,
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
