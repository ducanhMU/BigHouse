#!/usr/bin/env python3
"""Incrementally sync docs/, gold.search__support_kb, and balanced top gold.search__product_documents into pgvector."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import time
from typing import Any

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from google import genai
from google.genai import types
import psycopg
import trino
from trino.auth import BasicAuthentication
import urllib3

from chat.config import load_settings
from chat.connectors.pg_rag import EMBED_DIM, SCHEMA_SQL, vector_literal

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _parse_retry_seconds(exc: Exception, default: float) -> float:
    msg = str(exc)
    m = re.search(r"retry in (\d+(?:\.\d+)?)s", msg, re.I)
    if m:
        return min(90.0, float(m.group(1)) + 2.5)
    m2 = re.search(r"retryDelay['\"]?\s*[:=]\s*['\"]?(\d+)s", msg, re.I)
    if m2:
        return min(90.0, float(m2.group(1)) + 2.5)
    return default


def chunk_markdown(path: Path, source_type: str, max_chars: int = 1600) -> list[dict[str, Any]]:
    raw = path.read_text(encoding="utf-8")
    sections = re.split(r"(?m)^(?=#{1,3}\s+)", raw)
    docs: list[dict[str, Any]] = []
    for idx, sec in enumerate(sections):
        sec = sec.strip()
        if len(sec) < 40:
            continue
        first_line = sec.splitlines()[0].lstrip("#").strip() or path.name
        parts = [sec[i : i + max_chars] for i in range(0, len(sec), max_chars)]
        for p_idx, part in enumerate(parts):
            title = f"{path.name} — {first_line}" + (f" ({p_idx + 1})" if len(parts) > 1 else "")
            doc_id = f"{source_type}:{path.stem}:{idx}:{p_idx}"
            docs.append(
                {
                    "doc_id": doc_id,
                    "source_type": source_type,
                    "title": title,
                    "content": part,
                    "metadata": {"file": path.name},
                    "content_hash": sha256(title + "\n" + part),
                }
            )
    return docs


def embed_chunk(client: genai.Client, model: str, texts: list[str]) -> list[list[float]]:
    chunk = [t[:2000] for t in texts]
    for attempt in range(1, 7):
        try:
            resp = client.models.embed_content(
                model=model,
                contents=chunk,
                config=types.EmbedContentConfig(output_dimensionality=EMBED_DIM),
            )
            return [list(e.values) for e in resp.embeddings]
        except Exception as exc:
            if attempt == 6:
                raise
            wait_s = _parse_retry_seconds(exc, default=12.0 * attempt)
            print(f"  [embed retry {attempt}/6] {type(exc).__name__} — sleeping {wait_s:.1f}s", flush=True)
            time.sleep(wait_s)
    raise RuntimeError("unreachable")


def fetch_trino_rows(settings: Any, sql: str) -> list[dict[str, Any]]:
    conn = trino.dbapi.connect(
        host=settings.trino_host,
        port=settings.trino_port,
        user=settings.trino_gold_user,
        http_scheme="https",
        auth=BasicAuthentication(settings.trino_gold_user, settings.trino_gold_password),
        verify=settings.trino_verify_ssl,
        catalog="iceberg",
        schema="gold",
        request_timeout=45.0,
    )
    try:
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in rows]
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--docs-dir", default="/docs", help="Path containing thuat-ngu.md etc.")
    parser.add_argument("--product-limit", type=int, default=300, help="Balanced top products across categories to embed.")
    parser.add_argument("--batch-size", type=int, default=25, help="Items per embed API request (Free Tier allows 100 items/min).")
    parser.add_argument("--sleep-seconds", type=float, default=17.0, help="Pause between batches to respect Free Tier RPM.")
    parser.add_argument("--skip-products", action="store_true")
    args = parser.parse_args()

    settings = load_settings()
    assert settings.pg_rag_configured, "PG_SERVING_PASSWORD not configured"
    assert settings.gemini_api_key, "GEMINI_API_KEY not configured"

    dsn = (
        f"host={settings.pg_host} port={settings.pg_port} dbname={settings.pg_db} "
        f"user={settings.pg_user} password={settings.pg_password} connect_timeout=10"
    )
    client = genai.Client(api_key=settings.gemini_api_key, vertexai=False)

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(SCHEMA_SQL)

        # 1. Docs + Support KB (incremental upsert per batch)
        kb_items: list[dict[str, Any]] = []
        docs_root = Path(args.docs_dir)
        for fname in ("thuat-ngu.md", "giai-thich-dashboard.md", "tra-cuu-su-co.md"):
            fp = docs_root / fname
            if fp.is_file():
                kb_items.extend(chunk_markdown(fp, "doc"))
                print(f"Loaded doc chunks from {fname}", flush=True)

        if settings.trino_gold_configured:
            kb_rows = fetch_trino_rows(
                settings,
                "SELECT intent, intent_group, n_examples, question_examples, answer_template "
                "FROM iceberg.gold.search__support_kb ORDER BY intent",
            )
            for r in kb_rows:
                ex = " | ".join(str(x) for x in (r.get("question_examples") or [])[:5])
                title = f"Support FAQ: {r['intent']} ({r.get('intent_group', '')})"
                content = f"Intent: {r['intent']}\nGroup: {r.get('intent_group')}\nExamples: {ex}\nAnswer template: {r.get('answer_template')}"
                kb_items.append(
                    {
                        "doc_id": f"support_kb:{r['intent']}",
                        "source_type": "support_kb",
                        "title": title,
                        "content": content,
                        "metadata": {"intent": r["intent"], "intent_group": r.get("intent_group")},
                        "content_hash": sha256(title + "\n" + content),
                    }
                )
            print(f"Loaded {len(kb_rows)} support_kb intents", flush=True)

        existing_kb = dict(conn.execute("SELECT doc_id, content_hash FROM kb_documents").fetchall())
        todo_kb = [d for d in kb_items if existing_kb.get(d["doc_id"]) != d["content_hash"]]
        print(f"KB total={len(kb_items)}, need_embed={len(todo_kb)}", flush=True)
        for i in range(0, len(todo_kb), args.batch_size):
            batch = todo_kb[i : i + args.batch_size]
            vecs = embed_chunk(client, settings.gemini_embed_model, [d["title"] + "\n" + d["content"] for d in batch])
            with conn.cursor() as cur:
                for d, v in zip(batch, vecs):
                    cur.execute(
                        """
                        INSERT INTO kb_documents (doc_id, source_type, title, content, metadata, content_hash, embedding, updated_at)
                        VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s::vector, now())
                        ON CONFLICT (doc_id) DO UPDATE SET
                          source_type=EXCLUDED.source_type, title=EXCLUDED.title, content=EXCLUDED.content,
                          metadata=EXCLUDED.metadata, content_hash=EXCLUDED.content_hash,
                          embedding=EXCLUDED.embedding, updated_at=now()
                        """,
                        (d["doc_id"], d["source_type"], d["title"], d["content"], json.dumps(d["metadata"], ensure_ascii=False), d["content_hash"], vector_literal(v)),
                    )
            print(f"  KB upserted {min(i + len(batch), len(todo_kb))}/{len(todo_kb)}", flush=True)
            if i + args.batch_size < len(todo_kb):
                time.sleep(args.sleep_seconds)

        # 2. Balanced top products across category_l1 from gold.search__product_documents
        if not args.skip_products and settings.trino_gold_configured and args.product_limit > 0:
            prod_rows = fetch_trino_rows(
                settings,
                f"""
                WITH ranked AS (
                    SELECT product_key, markets, category_l1, category_l2,
                           CAST(price_usd AS DOUBLE) AS price_usd, avg_rating, n_reviews,
                           doc_text, doc_hash,
                           row_number() OVER (
                               PARTITION BY coalesce(category_l1, 'other')
                               ORDER BY coalesce(n_reviews, 0) DESC, coalesce(avg_rating, 0) DESC
                           ) AS cat_rn
                    FROM iceberg.gold.search__product_documents
                    WHERE doc_text IS NOT NULL AND length(doc_text) > 10 AND price_usd IS NOT NULL
                )
                SELECT product_key, markets, category_l1, category_l2,
                       price_usd, avg_rating, n_reviews, doc_text, doc_hash
                FROM ranked
                ORDER BY cat_rn ASC, coalesce(n_reviews, 0) DESC
                LIMIT {int(args.product_limit)}
                """,
            )
            existing_prod = dict(conn.execute("SELECT product_key, doc_hash FROM product_embeddings").fetchall())
            todo_prod = [r for r in prod_rows if existing_prod.get(r["product_key"]) != str(r.get("doc_hash") or sha256(str(r["doc_text"])))]
            print(f"Products fetched={len(prod_rows)}, need_embed={len(todo_prod)}", flush=True)
            for i in range(0, len(todo_prod), args.batch_size):
                batch = todo_prod[i : i + args.batch_size]
                texts = [
                    f"{r.get('category_l1') or ''} {r.get('category_l2') or ''} | {r.get('markets') or ''} | {r['doc_text']}"
                    for r in batch
                ]
                vecs = embed_chunk(client, settings.gemini_embed_model, texts)
                with conn.cursor() as cur:
                    for r, v in zip(batch, vecs):
                        dh = str(r.get("doc_hash") or sha256(str(r["doc_text"])))
                        cur.execute(
                            """
                            INSERT INTO product_embeddings
                              (product_key, markets, category_l1, category_l2, price_usd, avg_rating, n_reviews, doc_text, doc_hash, embedding, updated_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::vector, now())
                            ON CONFLICT (product_key) DO UPDATE SET
                              markets=EXCLUDED.markets, category_l1=EXCLUDED.category_l1, category_l2=EXCLUDED.category_l2,
                              price_usd=EXCLUDED.price_usd, avg_rating=EXCLUDED.avg_rating, n_reviews=EXCLUDED.n_reviews,
                              doc_text=EXCLUDED.doc_text, doc_hash=EXCLUDED.doc_hash, embedding=EXCLUDED.embedding, updated_at=now()
                            """,
                            (
                                r["product_key"], r.get("markets"), r.get("category_l1"), r.get("category_l2"),
                                r.get("price_usd"), r.get("avg_rating"), r.get("n_reviews"),
                                str(r["doc_text"])[:1500], dh, vector_literal(v),
                            ),
                        )
                print(f"  Products upserted {min(i + len(batch), len(todo_prod))}/{len(todo_prod)}", flush=True)
                if i + args.batch_size < len(todo_prod):
                    time.sleep(args.sleep_seconds)

        kb_c = conn.execute("SELECT count(*) FROM kb_documents").fetchone()[0]
        p_c = conn.execute("SELECT count(*) FROM product_embeddings").fetchone()[0]
        cats = conn.execute("SELECT category_l1, count(*) FROM product_embeddings GROUP BY 1 ORDER BY 2 DESC LIMIT 10").fetchall()
        print(f"SYNC DONE: kb_documents={kb_c}, product_embeddings={p_c}", flush=True)
        print(f"TOP CATEGORIES: {cats}", flush=True)


if __name__ == "__main__":
    main()
