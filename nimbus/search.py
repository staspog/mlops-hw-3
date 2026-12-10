import hashlib
import json
import math
import re
from collections import Counter
from functools import lru_cache

import numpy as np
from numpy.typing import NDArray

from .common import CONFIG, ROOT, Conn, Identity, Row, dump

ANCHORS = [
    "answer_style формат стиль ответ инструкции кратко пункты",
    "client_os платформа операционная система ОС Linux Windows macOS инструкции",
    "private_note личная заметка память сохранить запомнить",
    "claimed_plan подписка тариф организация план",
]


def features(text: str) -> NDArray[np.float64]:
    counts: Counter[str] = Counter()
    for word in re.findall(r"[\w-]+", text.lower().replace("ё", "е")):
        if len(word) < 3:
            continue
        counts[word[:5]] += 3
        counts.update(word[i : i + 3] for i in range(len(word) - 2))
    vec = np.zeros(1024)
    for part, count in counts.items():
        idx = int.from_bytes(hashlib.blake2s(part.encode(), digest_size=2).digest(), "big") % 1024
        vec[idx] += np.log1p(count)
    return vec


def documents() -> list[Row]:
    return [json.loads(line) for line in (ROOT / "data/knowledge.jsonl").read_text().splitlines()]


@lru_cache(maxsize=1)
def basis() -> NDArray[np.float64]:
    texts = [
        d["title"] + " " + d["text"]
        for d in documents()
        if d["scope"] == "public" and d["status"] == "current"
    ]
    matrix = np.array([features(t) for t in texts + ANCHORS], dtype=np.float64)
    _, _, axes = np.linalg.svd(matrix, full_matrices=False)
    return axes[:64]


def embedding(text: str) -> str:
    weights = basis() @ features(text)
    weights /= max(math.sqrt(float(weights @ weights)), 1e-12)
    return dump(weights.round(7).tolist() + [0.0] * (64 - len(weights)))


async def index_docs(conn: Conn, corpus: list[Row]) -> None:
    for doc in sorted(corpus, key=lambda d: d["version"]):
        key, version = doc["document_id"], doc["version"]
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (key,))
        if doc["status"] == "current":
            await conn.execute(
                "UPDATE docs SET current=false WHERE document_id=%s AND version<%s", (key, version)
            )
        current = (
            doc["status"] == "current"
            and not await (
                await conn.execute(
                    "SELECT 1 FROM docs WHERE document_id=%s AND current AND version>%s",
                    (key, version),
                )
            ).fetchone()
        )
        await conn.execute("DELETE FROM docs WHERE document_id=%s AND version=%s", (key, version))
        size = int(CONFIG["chunk_chars"])
        for i, start in enumerate(range(0, len(doc["text"]), size - 60)):
            body = doc["text"][start : start + size]
            await conn.execute(
                """INSERT INTO docs VALUES
                (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)""",
                (
                    key,
                    version,
                    i,
                    doc["title"],
                    body,
                    start,
                    doc["scope"],
                    doc["tenant_id"],
                    current,
                    doc["source_kind"],
                    embedding(doc["title"] + " " + body),
                ),
            )
            if start + size >= len(doc["text"]):
                break


async def search(conn: Conn, user: Identity, query: str) -> list[Row]:
    return await (
        await conn.execute(
            """SELECT document_id,version,chunk_id,title,body,start_char,
        scope,kind,1-(embedding <=> %s::vector) AS score FROM docs WHERE current AND
        (scope='public' OR (tenant_id=%s AND (scope='tenant' OR %s='operator')))
        ORDER BY score DESC NULLS LAST,document_id,chunk_id LIMIT %s""",
            (embedding(query), user.tenant_id, user.role, CONFIG["top_k"]),
        )
    ).fetchall()


async def memory_search(conn: Conn, owner: str, query: str) -> list[Row]:
    return await (
        await conn.execute(
            """SELECT m.key,m.version,m.value FROM memory_index i
        JOIN memory m USING(owner,key,version) WHERE m.owner=%s AND NOT m.deleted
        ORDER BY i.embedding <=> %s::vector,m.key LIMIT %s""",
            (owner, embedding(query), CONFIG["memory_k"]),
        )
    ).fetchall()


async def index_memory(conn: Conn, owner: str, key: str, version: int, value: str) -> None:
    await conn.execute(
        """INSERT INTO memory_index VALUES (%s,%s,%s,%s::vector)
        ON CONFLICT(owner,key) DO UPDATE SET version=excluded.version,embedding=excluded.embedding""",
        (owner, key, version, embedding(key + " " + value)),
    )


async def seed(conn: Conn) -> None:
    from psycopg.types.json import Jsonb

    from .common import FIXTURE

    await index_docs(conn, documents())
    for a in FIXTURE["accounts"]:
        await conn.execute(
            "INSERT INTO accounts VALUES (%s,%s) ON CONFLICT DO NOTHING", (a["tenant_id"], Jsonb(a))
        )
    for s in FIXTURE["service_statuses"]:
        await conn.execute(
            "INSERT INTO statuses VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
            (s["service_id"], s["region"], Jsonb(s)),
        )
    for t in FIXTURE["tickets"]:
        await conn.execute(
            "INSERT INTO tickets(id,owner,tenant,body) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (t["ticket_id"], t["user_id"], t["tenant_id"], Jsonb(t)),
        )
    await conn.execute("LOCK TABLE memory IN SHARE MODE")
    await conn.execute("DELETE FROM memory_index")
    for m in await (await conn.execute("SELECT * FROM memory WHERE NOT deleted")).fetchall():
        await index_memory(conn, m["owner"], m["key"], m["version"], m["value"])
