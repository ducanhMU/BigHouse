import json
import re
import time
import uuid
from typing import Any, Optional

import httpx
import trino

from .config import settings
from .gemini_client import gemini_service
from .logging_setup import logger
from .metadata_catalog import metadata_catalog
from .metrics import (
    LAKEHOUSE_RECORDS_SYNCED_TOTAL,
    LAKEHOUSE_SYNC_DURATION,
    LAKEHOUSE_SYNC_RUNS_TOTAL,
)
from .pixel_rag import pixel_rag

SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$")


class LakehouseGoldConnector:
    """Connects BigHouse Lakekeeper + Trino Gold tables into Serving pgvector & lineage."""

    def _trino_connect(self, user: str, password: str, catalog: str = "iceberg", schema: str = "gold"):
        auth = trino.auth.BasicAuthentication(user, password) if password else None
        return trino.dbapi.connect(
            host=settings.trino_host,
            port=settings.trino_port,
            user=user,
            catalog=catalog,
            schema=schema,
            http_scheme="https",
            verify=False,
            auth=auth,
            request_timeout=15.0,
        )

    def check_trino_health(self) -> bool:
        try:
            conn = self._trino_connect(
                settings.trino_serving_user,
                settings.trino_serving_user_password,
                catalog="iceberg",
                schema="gold",
            )
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            conn.close()
            return True
        except Exception:
            return False

    def list_lakekeeper_namespaces_and_gold_tables(self) -> tuple[bool, list[str], list[str]]:
        lakekeeper_ok = False
        namespaces: list[str] = []
        gold_tables: list[str] = []

        try:
            with httpx.Client(timeout=4.0) as client:
                cfg_resp = client.get(
                    f"{settings.lakekeeper_catalog_uri.rstrip('/')}/v1/config",
                    params={"warehouse": settings.lakekeeper_warehouse},
                )
                if cfg_resp.status_code == 200:
                    lakekeeper_ok = True
                    cfg = cfg_resp.json()
                    prefix = {**cfg.get("defaults", {}), **cfg.get("overrides", {})}.get("prefix", "")
                    if prefix:
                        ns_resp = client.get(f"{settings.lakekeeper_catalog_uri.rstrip('/')}/v1/{prefix}/namespaces")
                        if ns_resp.status_code == 200:
                            namespaces = [".".join(n) for n in ns_resp.json().get("namespaces", [])]
                        tbl_resp = client.get(
                            f"{settings.lakekeeper_catalog_uri.rstrip('/')}/v1/{prefix}/namespaces/gold/tables"
                        )
                        if tbl_resp.status_code == 200:
                            gold_tables = [
                                f"gold.{t.get('name')}"
                                for t in tbl_resp.json().get("identifiers", [])
                                if t.get("name")
                            ]
        except Exception as exc:
            logger.debug("lakekeeper_status_check_failed", error=str(exc))

        return lakekeeper_ok, namespaces, gold_tables

    def get_status(self) -> dict[str, Any]:
        lakekeeper_ok, namespaces, lk_gold_tables = self.list_lakekeeper_namespaces_and_gold_tables()
        trino_ok = False
        trino_gold_tables: list[str] = []

        try:
            conn = self._trino_connect(
                settings.trino_serving_user,
                settings.trino_serving_user_password,
                catalog="iceberg",
                schema="gold",
            )
            cur = conn.cursor()
            cur.execute("SHOW TABLES FROM iceberg.gold")
            trino_gold_tables = [f"gold.{r[0]}" for r in cur.fetchall()]
            conn.close()
            trino_ok = True
        except Exception as exc:
            logger.debug("trino_gold_list_failed", error=str(exc))

        merged_tables = sorted(set(lk_gold_tables + trino_gold_tables))
        return {
            "lakekeeper_connected": lakekeeper_ok,
            "trino_connected": trino_ok,
            "lakekeeper_catalog_uri": settings.lakekeeper_catalog_uri,
            "warehouse": settings.lakekeeper_warehouse,
            "namespaces": namespaces,
            "gold_tables": merged_tables,
        }

    def sync_gold_to_serving(
        self,
        table_name: Optional[str] = None,
        limit_rows: int = 100,
        trigger_source: str = "manual",
    ) -> dict[str, Any]:
        """Read Gold tables via Trino (`serving_user`, SELECT-only) and index into pgvector + lineage."""
        start = time.perf_counter()
        synced_tables: list[dict[str, Any]] = []
        total_records = 0

        try:
            conn = self._trino_connect(
                settings.trino_serving_user,
                settings.trino_serving_user_password,
                catalog="iceberg",
                schema="gold",
            )
            cur = conn.cursor()

            if table_name:
                clean = table_name.strip()
                if not SAFE_IDENT_RE.match(clean):
                    raise ValueError(f"Invalid table identifier: {table_name}")
                short = clean.split(".")[-1]
                targets = [short]
            else:
                cur.execute("SHOW TABLES FROM iceberg.gold")
                targets = [r[0] for r in cur.fetchall()]

            for tbl in targets:
                if not SAFE_IDENT_RE.match(tbl):
                    continue
                cur.execute(f"SELECT * FROM iceberg.gold.{tbl} LIMIT {int(limit_rows)}")
                cols = [desc[0] for desc in (cur.description or [])]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                if not rows:
                    continue
                indexed = self._upsert_gold_records(f"iceberg.gold.{tbl}", rows)
                synced_tables.append({"source": f"iceberg.gold.{tbl}", "records": indexed})
                total_records += indexed

            conn.close()
            duration = time.perf_counter() - start
            LAKEHOUSE_SYNC_RUNS_TOTAL.labels(trigger_source=trigger_source, status="ok").inc()
            LAKEHOUSE_SYNC_DURATION.observe(duration)
            pixel_rag.refresh_corpus_gauges()

            logger.info(
                "lakehouse_gold_sync_complete",
                trigger_source=trigger_source,
                tables_count=len(synced_tables),
                total_records=total_records,
                duration_ms=round(duration * 1000, 1),
            )
            return {
                "status": "ok",
                "trigger_source": trigger_source,
                "tables_synced": synced_tables,
                "total_records_indexed": total_records,
                "duration_ms": round(duration * 1000, 1),
            }
        except Exception as exc:
            LAKEHOUSE_SYNC_RUNS_TOTAL.labels(trigger_source=trigger_source, status="error").inc()
            logger.error("lakehouse_gold_sync_failed", trigger_source=trigger_source, error=str(exc))
            raise

    def _upsert_gold_records(self, source_name: str, records: list[dict[str, Any]]) -> int:
        doc_id = "gold_" + uuid.uuid5(uuid.NAMESPACE_DNS, source_name).hex[:10]
        doc_fqn = f"lakehouse.{source_name}"
        zero_visual = [0.0] * 24
        zero_visual[0] = 1.0

        batch_size = 10
        patch_records: list[dict[str, Any]] = []
        for idx in range(0, len(records), batch_size):
            batch = records[idx : idx + batch_size]
            text_block = f"Lakehouse Gold Table: {source_name}\n" + "\n".join(
                json.dumps(r, ensure_ascii=False, default=str) for r in batch
            )
            vec = gemini_service.embed_text(text_block)
            pid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{doc_id}:gold:{idx}"))
            patch_records.append(
                {
                    "id": pid,
                    "doc_id": doc_id,
                    "doc_fqn": doc_fqn,
                    "filename": source_name,
                    "media_type": "lakehouse_gold",
                    "page_num": (idx // batch_size) + 1,
                    "patch_label": f"gold_rows_{idx + 1}_{idx + len(batch)}",
                    "bbox": [0.0, 0.0, 1.0, 1.0],
                    "raw_key": "",
                    "full_image_key": "",
                    "patch_image_key": "",
                    "caption": f"Gold layer batch ({len(batch)} rows) synced from {source_name}",
                    "region_note": text_block,
                    "ocr_text": text_block,
                    "visual_elements": list(batch[0].keys()) if batch else [],
                    "dominant_colors": [],
                    "semantic_vec": vec,
                    "visual_vec": zero_visual,
                    "indexed_at": time.time(),
                }
            )

        pixel_rag.upsert_patches(patch_records)

        metadata_catalog.upsert_entity(
            fqn=doc_fqn,
            entity_type="table",
            name=source_name,
            display_name=f"Gold: {source_name}",
            description=f"Trino/Iceberg Gold dataset ({len(records)} rows, {len(patch_records)} pgvector chunks).",
            owner="data-flow",
            tags=["Lakehouse.Gold", "Iceberg.Trino", "ServingSynced"],
            properties={"source_name": source_name, "rows": len(records), "chunks": len(patch_records)},
        )
        metadata_catalog.add_lineage(
            doc_fqn,
            "pgvector.serving.pixel_rag_patches",
            "pipeline.lakehouse_to_serving_sync",
            "syncedInto",
            {"rows": len(records)},
        )
        LAKEHOUSE_RECORDS_SYNCED_TOTAL.labels(table_name=source_name).inc(len(records))
        return len(records)


lakehouse_connector = LakehouseGoldConnector()

