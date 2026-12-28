"""Offline unit tests for BigHouse Serving System (no Gemini / Lakehouse calls)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fastapi import HTTPException
from fastapi.testclient import TestClient
from google.genai import errors

from chat.app import (
    ToolRegistry,
    _generate_with_retry_and_fallback,
    _resolve_mode,
    _retry_delay_seconds,
    _run_tool,
    allowed_modes_for_user,
    app,
    auto_domains_for_user,
)
from chat.cache import MetadataCache
from chat.config import Settings
from chat.connectors.gold_data import validate_gold_sql
from chat.connectors.ops_logs import redact_secrets
from chat.connectors.pg_rag import PgVectorRAGClient, vector_literal


def _make_settings(*, rbac: bool = False, configured: bool = True) -> Settings:
    pw = "dummy" if configured else ""
    url = "http://stub" if configured else ""
    return Settings(
        gemini_api_key="AIzaDummyKey" if configured else "",
        gemini_chat_model="gemini-3.5-flash-lite",
        gemini_embed_model="gemini-embedding-001",
        http_timeout_seconds=5.0,
        enable_user_rbac=rbac,
        trino_host="trino" if configured else "",
        trino_port=8443,
        trino_verify_ssl=False,
        trino_gold_user="serving_user",
        trino_gold_password=pw,
        superset_url=url,
        superset_user="serving_user",
        superset_password=pw,
        openmetadata_url=url,
        openmetadata_token=pw,
        lakehouse_trino_service="lakehouse_trino",
        prometheus_url=url,
        elasticsearch_url=url,
        es_user="serving_ops",
        es_password=pw,
        es_logs_index="logs-docker-*",
        airflow_url=url,
        airflow_user="serving_ops",
        airflow_password=pw,
        trino_ops_user="serving_ops",
        trino_ops_password=pw,
        pg_host="postgres" if configured else "",
        pg_port=5432,
        pg_user="serving",
        pg_password=pw,
        pg_db="serving",
        redis_host="",
        redis_port=6379,
        redis_db=2,
    )


class _Dummy:
    pass


class ServingUnitTests(unittest.TestCase):
    def test_validate_gold_sql_allows_readonly(self):
        sql, err = validate_gold_sql("SELECT market, sum(revenue_usd) FROM iceberg.gold.sales__daily GROUP BY 1;")
        self.assertIsNone(err)
        self.assertTrue(sql.startswith("SELECT"))

        sql2, err2 = validate_gold_sql("WITH x AS (SELECT 1 AS n) SELECT * FROM x")
        self.assertIsNone(err2)
        self.assertIn("WITH x AS", sql2)

    def test_validate_gold_sql_blocks_injection_and_other_schemas(self):
        bad_queries = [
            "",
            "DROP TABLE iceberg.gold.sales__daily",
            "INSERT INTO iceberg.gold.sales__daily VALUES (1)",
            "SELECT * FROM iceberg.gold.sales__daily; DROP TABLE x",
            "SELECT * FROM iceberg.bronze.olist_orders",
            "SELECT * FROM iceberg.silver.orders",
            "SELECT * FROM ops.public.ingest_log",
            "SELECT * FROM system.runtime.nodes",
            "DELETE FROM iceberg.gold.sales__daily",
        ]
        for q in bad_queries:
            sql, err = validate_gold_sql(q)
            self.assertIsNone(sql, f"Should block: {q}")
            self.assertIsNotNone(err, f"Missing error message for: {q}")

    def test_validate_gold_sql_ignores_keywords_inside_strings(self):
        sql, err = validate_gold_sql("SELECT 'delete drop bronze.' AS note FROM iceberg.gold.search__support_kb")
        self.assertIsNone(err)
        self.assertIsNotNone(sql)

    def test_redact_secrets(self):
        fake_aiza = "AIza" + "FakeTestKey" + "0" * 16
        fake_aq = "AQ." + "FakeTestKey" + "0" * 16
        raw = f"Bearer abcdefghijklmnop password=mysecretvalue {fake_aiza} {fake_aq}"
        cleaned = redact_secrets(raw)
        self.assertNotIn("abcdefghijklmnop", cleaned)
        self.assertNotIn("mysecretvalue", cleaned)
        self.assertNotIn(fake_aiza, cleaned)
        self.assertNotIn(fake_aq, cleaned)
        self.assertIn("[REDACTED]", cleaned)

    def test_vector_literal(self):
        self.assertEqual(vector_literal([1, 0.5, -0.25]), "[1.000000,0.500000,-0.250000]")

    def test_tool_registry_mode_isolation_and_dedup(self):
        d = _Dummy()
        reg = ToolRegistry(d, d, d, d, d, d, d, pg_rag=d)

        auto_decls, auto_h, auto_act = reg.for_mode("auto")
        self.assertEqual(len(auto_decls), len(auto_h), "No duplicate tool declarations in auto mode")
        self.assertIn("gold_query_readonly", auto_h)
        self.assertIn("rag_search_products", auto_h)
        self.assertIn("rag_search_knowledge", auto_h)
        self.assertIn("om_get_table_lineage", auto_h)
        self.assertIn("prom_cluster_health", auto_h)
        self.assertTrue(auto_act.get("pgvector"))

        data_decls, data_h, _ = reg.for_mode("data")
        self.assertIn("gold_query_readonly", data_h)
        self.assertIn("rag_search_products", data_h)
        self.assertIn("rag_search_knowledge", data_h)
        self.assertNotIn("om_get_table_lineage", data_h)
        self.assertNotIn("prom_cluster_health", data_h)
        self.assertEqual(len(data_decls), len(data_h))

        _, cat_h, _ = reg.for_mode("catalog")
        self.assertIn("om_get_table_lineage", cat_h)
        self.assertIn("rag_search_knowledge", cat_h)
        self.assertNotIn("rag_search_products", cat_h)
        self.assertNotIn("gold_query_readonly", cat_h)
        self.assertNotIn("airflow_list_dags", cat_h)

        _, ops_h, _ = reg.for_mode("ops")
        self.assertIn("airflow_list_dags", ops_h)
        self.assertIn("trino_get_ingest_logs", ops_h)
        self.assertNotIn("gold_query_readonly", ops_h)
        self.assertNotIn("om_get_table_lineage", ops_h)

        _, chat_h, chat_act = reg.for_mode("chat_only")
        self.assertEqual(chat_h, {})
        self.assertEqual(chat_act, {})

        # Analyst auto scoping excludes Ops tools
        _, analyst_auto_h, analyst_act = reg.for_mode("auto", allowed_domains={"data", "catalog"})
        self.assertIn("gold_query_readonly", analyst_auto_h)
        self.assertIn("om_get_table_lineage", analyst_auto_h)
        self.assertNotIn("prom_cluster_health", analyst_auto_h)
        self.assertNotIn("airflow_list_dags", analyst_auto_h)
        self.assertNotIn("prometheus", analyst_act)

    def test_rbac_modes_and_resolve(self):
        s_on = _make_settings(rbac=True)
        self.assertEqual(allowed_modes_for_user("user", s_on), {"data", "chat_only"})
        self.assertEqual(allowed_modes_for_user("analyst", s_on), {"auto", "data", "catalog", "chat_only"})
        self.assertEqual(allowed_modes_for_user("team", s_on), {"auto", "data", "catalog", "ops", "chat_only"})
        self.assertEqual(allowed_modes_for_user("unknown_guest", s_on), {"data", "chat_only"})

        self.assertEqual(auto_domains_for_user("analyst", s_on), {"data", "catalog"})
        self.assertEqual(auto_domains_for_user("team", s_on), {"data", "catalog", "ops"})

        with self.assertRaises(HTTPException) as ctx:
            _resolve_mode("ops", s_on, "user")
        self.assertEqual(ctx.exception.status_code, 403)

        with self.assertRaises(HTTPException) as ctx2:
            _resolve_mode("catalog", s_on, "user")
        self.assertEqual(ctx2.exception.status_code, 403)

        with self.assertRaises(HTTPException) as ctx3:
            _resolve_mode("ops", s_on, "analyst")
        self.assertEqual(ctx3.exception.status_code, 403)

        self.assertEqual(_resolve_mode("data", s_on, "user"), "data")
        self.assertEqual(_resolve_mode(None, s_on, "user"), "data")

        s_off = _make_settings(rbac=False)
        self.assertEqual(_resolve_mode("ops", s_off, "user"), "ops")

    def test_fallback_chat_only_when_unconfigured(self):
        s_empty = _make_settings(configured=False)
        self.assertEqual(s_empty.default_mode, "chat_only")
        self.assertEqual(_resolve_mode("auto", s_empty, "team"), "chat_only")
        with self.assertRaises(HTTPException) as ctx:
            _resolve_mode("data", s_empty, "team")
        self.assertEqual(ctx.exception.status_code, 503)

    def test_metadata_cache_memory_fallback(self):
        cache = MetadataCache(_make_settings(configured=False))
        calls = 0

        async def loader():
            nonlocal calls
            calls += 1
            return {"count": 37, "call": calls}

        async def run():
            a = await cache.get_or_load("gold_tables:all", 60, loader)
            b = await cache.get_or_load("gold_tables:all", 60, loader)
            return a, b

        a, b = asyncio.run(run())
        self.assertEqual(calls, 1)
        self.assertEqual(a, b)

    def test_metrics_and_status_endpoints(self):
        app.state.settings = _make_settings(rbac=True)
        app.state.model = "gemini-3.5-flash-lite"
        app.state.models = {"gemini-3.5-flash-lite": "BigHouse 3.5 Flash Lite"}
        app.state.gemini = None
        client = TestClient(app)

        r_metrics = client.get("/metrics")
        self.assertEqual(r_metrics.status_code, 200)
        self.assertIn("serving_chat_requests_total", r_metrics.text)
        self.assertIn("serving_cache_events_total", r_metrics.text)

        r_user = client.get("/api/chat/status", headers={"X-Auth-User": "user"})
        self.assertEqual(r_user.status_code, 200)
        body = r_user.json()
        self.assertEqual(body["user"], "user")
        self.assertTrue(body["rbac_enabled"])
        modes = {m["id"]: m["allowed"] for m in body["modes"]}
        self.assertTrue(modes["data"])
        self.assertTrue(modes["chat_only"])
        self.assertFalse(modes["catalog"])
        self.assertFalse(modes["ops"])

    def test_retry_delay_parsing_and_fallback(self):
        self.assertAlmostEqual(_retry_delay_seconds(RuntimeError("Please retry in 4.5s"), 2.0), 5.0, places=2)
        self.assertEqual(_retry_delay_seconds(RuntimeError("Please retry in 45s"), 2.0), 12.0)

        class FakeResp:
            def __init__(self, text):
                self.text = text
                self.function_calls = []
                self.candidates = []

        class FakeModels:
            def __init__(self, outcomes):
                self.outcomes = outcomes
                self.calls = []

            async def generate_content(self, model, contents, config):
                self.calls.append(model)
                res = self.outcomes.pop(0)
                if isinstance(res, Exception):
                    raise res
                return res

        class FakeGemini:
            def __init__(self, outcomes):
                self.models = FakeModels(outcomes)

        err429 = errors.APIError(429, {"error": {"message": "Please retry in 2s"}}, None)
        models_map = {"gemini-3.5-flash-lite": "A", "gemini-3.1-flash-lite": "B"}

        async def noop_sleep(_d):
            return None

        async def run():
            # Case 1: 429 once -> recovers on same primary model
            g1 = FakeGemini([err429, FakeResp("ok primary")])
            with patch("chat.app.asyncio.sleep", side_effect=noop_sleep):
                resp1, m1 = await _generate_with_retry_and_fallback(g1, "gemini-3.5-flash-lite", models_map, [], None)
            self.assertEqual(resp1.text, "ok primary")
            self.assertEqual(m1, "gemini-3.5-flash-lite")
            self.assertEqual(g1.models.calls, ["gemini-3.5-flash-lite", "gemini-3.5-flash-lite"])

            # Case 2: primary 429 three times -> falls back to alternate model
            g2 = FakeGemini([err429, err429, err429, FakeResp("ok alt")])
            with patch("chat.app.asyncio.sleep", side_effect=noop_sleep):
                resp2, m2 = await _generate_with_retry_and_fallback(g2, "gemini-3.5-flash-lite", models_map, [], None)
            self.assertEqual(resp2.text, "ok alt")
            self.assertEqual(m2, "gemini-3.1-flash-lite")
            self.assertEqual(
                g2.models.calls,
                ["gemini-3.5-flash-lite", "gemini-3.5-flash-lite", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"],
            )

        asyncio.run(run())

    def test_pg_rag_lexical_fallback_on_embed_error(self):
        class FakeCursor:
            def __init__(self, rows):
                self._rows = rows

            def fetchall(self):
                return self._rows

        class FakeConn:
            def __init__(self):
                self.queries = []

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                self.queries.append((sql, params))
                return FakeCursor(
                    [
                        {
                            "product_key": "amazon:TEST1",
                            "markets": "US",
                            "category_l1": "electronics",
                            "category_l2": "audio",
                            "price_usd": 19.5,
                            "avg_rating": 4.6,
                            "n_reviews": 120,
                            "doc_text": "Wireless headphones",
                            "score": 0.5,
                        }
                    ]
                )

        rag = PgVectorRAGClient(_make_settings())
        with patch.object(rag, "_embed_query_sync", side_effect=RuntimeError("429 quota")), patch.object(
            rag, "_connect", return_value=FakeConn()
        ):
            res = rag._search_products_sync("headphones", max_price_usd=25.0, min_rating=4.0, market="US", limit=5)
        self.assertEqual(res["returned"], 1)
        self.assertIn("Lexical fallback", res["source"])

    def test_run_tool_treats_none_error_as_ok(self):
        async def ok_handler(_args):
            return {"chart_id": 51, "error": None, "data": [1]}

        async def bad_handler(_args):
            return {"error": "boom"}

        res_ok, ok1 = asyncio.run(_run_tool("superset_get_chart_data", {}, {"superset_get_chart_data": ok_handler}))
        res_bad, ok2 = asyncio.run(_run_tool("superset_get_chart_data", {}, {"superset_get_chart_data": bad_handler}))
        self.assertTrue(ok1)
        self.assertFalse(ok2)
        self.assertEqual(res_ok["chart_id"], 51)
        self.assertEqual(res_bad["error"], "boom")


if __name__ == "__main__":
    unittest.main()
