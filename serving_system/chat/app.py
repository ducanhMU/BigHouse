"""Serve the BigHouse chat UI with Gemini and 8 read-only Lakehouse connectors."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing, asynccontextmanager
import json
import logging
from pathlib import Path
import random
import re
from time import perf_counter
from typing import Any, Literal, TypedDict

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from google import genai
from google.genai import errors, types
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

from chat.cache import MetadataCache
from chat.config import Settings, load_settings
from chat.connectors.gold_data import TrinoGoldClient
from chat.connectors.openmetadata import OpenMetadataClient
from chat.connectors.ops_logs import (
    AirflowClient,
    ElasticsearchLogsClient,
    TrinoOpsClient,
    redact_secrets,
)
from chat.connectors.pg_rag import PgVectorRAGClient
from chat.connectors.prometheus import PrometheusClient
from chat.connectors.superset import SupersetClient
from chat.metrics import (
    CHAT_REQUESTS,
    CHAT_TTFT,
    OUTPUT_TOKENS,
    TOOL_CALLS,
    TOOL_DURATION,
    configure_json_logging,
    log_event,
)

DEFAULT_MODEL = "gemini-3.1-flash-lite"
MODEL_DISPLAY_NAMES = {
    DEFAULT_MODEL: "BigHouse 3.1 Flash Lite",
    "gemini-3.5-flash-lite": "BigHouse 3.5 Flash Lite",
}
STREAM_TYPE = "application/x-ndjson"
FRONTEND = Path(__file__).resolve().parents[1] / "frontend"
LOGGER = logging.getLogger(__name__)
MAX_TOOL_ROUNDS = 6
RETRYABLE_GEMINI_CODES = {429, 500, 503, 504}
ALL_MODES: tuple[str, ...] = ("auto", "data", "catalog", "ops", "chat_only")

ChatMode = Literal["auto", "data", "catalog", "ops", "chat_only"]

TOOL_LABELS: dict[str, str] = {
    # Hybrid RAG (pgvector)
    "rag_search_products": "Tìm sản phẩm (Hybrid RAG pgvector)",
    "rag_search_knowledge": "Tra cứu thuật ngữ & FAQ (pgvector)",
    # Data (Trino gold + Superset)
    "gold_list_tables": "Liệt kê 37 bảng iceberg.gold",
    "gold_describe_table": "Xem cột bảng gold (Trino)",
    "gold_query_readonly": "Truy vấn SQL chỉ đọc trên gold",
    "gold_get_recommendations": "Tra cứu gợi ý sản phẩm (reco__*)",
    "gold_search_support_kb": "Tìm kho CSKH (search__support_kb)",
    "superset_list_dashboards": "Liệt kê dashboard Superset",
    "superset_list_charts": "Tìm biểu đồ Superset",
    "superset_get_chart_data": "Lấy số liệu biểu đồ Superset",
    # Catalog (OpenMetadata)
    "om_list_tables": "Liệt kê bảng OpenMetadata",
    "om_search_tables": "Tìm bảng trong OpenMetadata",
    "om_get_table_details": "Xem schema & mô tả bảng",
    "om_get_table_lineage": "Tra cứu lineage bảng",
    # Ops (Prometheus + ES + Airflow + Trino ops)
    "prom_cluster_health": "Kiểm tra sức khỏe cụm (Prometheus)",
    "prom_resource_metrics": "Xem CPU/RAM container (Prometheus)",
    "es_search_airflow_task_logs": "Đọc log task Airflow (ES)",
    "es_search_container_logs": "Đọc log container (ES)",
    "es_list_log_containers": "Thống kê log container (ES)",
    "airflow_list_dags": "Liệt kê DAG Airflow",
    "airflow_get_dag_runs": "Xem lượt chạy DAG Airflow",
    "airflow_get_task_instances": "Xem task trong DAG run",
    "trino_get_ingest_logs": "Đọc ops.public.ingest_log",
    "trino_get_ingest_checkpoints": "Đọc ops.public.ingest_checkpoint",
}


class ReplyMetrics(TypedDict, total=False):
    ttft_ms: int
    output_tokens: int


class ToolEvent(TypedDict, total=False):
    name: str
    label: str
    status: Literal["running", "done", "error"]


class ReplyEvent(TypedDict, total=False):
    delta: str
    done: bool
    metrics: ReplyMetrics
    tool_event: ToolEvent
    tools_used: list[str]
    model: str


class Message(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    role: Literal["user", "assistant"]
    content: str = Field(min_length=1, max_length=24000)


class ChatRequest(BaseModel):
    messages: list[Message] = Field(min_length=1, max_length=41)
    model: str | None = Field(default=None, min_length=1, max_length=128)
    mode: ChatMode | None = Field(default=None)

    @model_validator(mode="after")
    def validate_conversation(self):
        if any(
            message.role != ("assistant" if index % 2 else "user")
            for index, message in enumerate(self.messages)
        ) or self.messages[-1].role != "user":
            raise ValueError("Alternate user and assistant messages, ending with a user message.")
        if sum(len(message.content) for message in self.messages) > 180_000:
            raise ValueError("Conversation is too long. Start a new conversation.")
        return self


def _request_user(request: Request) -> str | None:
    raw = request.headers.get("x-auth-user", "").strip()
    return raw[:64] if raw else None


def allowed_modes_for_user(username: str | None, settings: Settings) -> set[ChatMode]:
    """Return permitted chat modes based on X-Auth-User when ENABLE_USER_RBAC is enabled."""
    if not settings.enable_user_rbac or not username:
        return set(ALL_MODES)  # type: ignore[return-value]
    user = username.lower()
    if user in {"team", "admin"}:
        return set(ALL_MODES)  # type: ignore[return-value]
    if user == "analyst":
        return {"auto", "data", "catalog", "chat_only"}
    # 'user' and any unrecognized identity get least-privilege business access.
    return {"data", "chat_only"}


def auto_domains_for_user(username: str | None, settings: Settings) -> set[str]:
    """Scope which domains Auto mode exposes to the current user."""
    if settings.enable_user_rbac and username:
        user = username.lower()
        if user == "analyst":
            return {"data", "catalog"}
        if user not in {"team", "admin"}:
            return {"data"}
    return {"data", "catalog", "ops"}


def _build_system_instruction(mode: ChatMode, active_connectors: dict[str, bool], scoped_domains: set[str]) -> str:
    enabled_list = [name for name, ok in active_connectors.items() if ok]
    base = [
        "You are BigHouse, the AI engineering & analytics assistant for the BigHouse Hybrid Lakehouse (GlobalMart: 4 markets BR, UK, VN, US).",
        "Always reply in the user's language (Vietnamese if the user writes Vietnamese).",
        "Formatting: use plain Unicode arrows (→) instead of LaTeX math like $\\rightarrow$.",
        "Be accurate, concise, and strictly grounded in tool outputs.",
        "Never invent numbers, product names, table names, column descriptions, lineage edges, DAG statuses, run IDs, timestamps, or log errors.",
    ]
    if mode == "chat_only" or not enabled_list:
        base.append(
            "This session is in chat-only mode with no connected data or tools. "
            "When asked about actual datasets, metrics, metadata, DAGs, or logs, explain that limitation and offer general guidance."
        )
        return " ".join(base)

    base.append(f"Connected read-only sources for this mode ({mode}): {', '.join(enabled_list)}.")
    if mode == "data":
        base.append(
            "You are acting as the Data Agent (Business/End-user scope). "
            "You ONLY have read-only access to Superset API, Trino iceberg.gold (37 gold tables), and pgvector Hybrid RAG (products, glossary, support FAQ). "
            "You do NOT have access to OpenMetadata catalog/lineage, Prometheus, Elasticsearch, Airflow, or Trino ops in this mode; "
            "if the user asks about those, tell them to switch to Catalog (OM), Ops & Logs, or Auto mode."
        )
    elif mode == "catalog":
        base.append(
            "You are acting as the Catalog Agent (BA/DA/DS scope). "
            "You ONLY have read-only access to OpenMetadata (schemas, column descriptions, tags, lineage) and pgvector glossary/docs search. "
            "You do NOT have access to business row data (Superset / Trino gold) or Ops/Logs in this mode; "
            "if the user asks about metrics/revenue or logs/DAGs, tell them to switch to Data, Ops & Logs, or Auto mode."
        )
    elif mode == "ops":
        base.append(
            "You are acting as the Ops & Logs Agent (Admin scope). "
            "You ONLY have read-only access to Prometheus, Elasticsearch logs-docker-*, Airflow REST API v2, and Trino ops catalog. "
            "You do NOT have access to business gold data or OpenMetadata catalog/lineage in this mode; "
            "if the user asks about those, tell them to switch to Data, Catalog (OM), or Auto mode."
        )
    elif scoped_domains == {"data", "catalog"}:
        base.append(
            "You are in Auto mode (Analyst scope: Data + Catalog only). "
            "You do NOT have access to Ops/Logs tools (Prometheus, Elasticsearch, Airflow, Trino ops)."
        )
    else:
        base.append(
            "You have read-only access to ALL 3 domains: Data (Superset + Trino iceberg.gold + pgvector Hybrid RAG), Catalog (OpenMetadata), and Ops (Prometheus + Elasticsearch + Airflow API v2 + Trino ops)."
        )

    rules = [
        "Usage rules:",
        "- For natural-language product search (e.g. Vietnamese query, price cap, rating filter, market), call rag_search_products first.",
        "- For business glossary / KPI definitions (e.g. order_value vs payment_value), dashboard explanations, troubleshooting guides, or support FAQs (English or Vietnamese), call rag_search_knowledge first.",
        "- Prefer approved Superset charts (superset_list_charts / superset_get_chart_data) for executive KPIs when a matching chart exists (sales, delivery SLA, seller scorecard).",
        "- For ad-hoc analytics or topics outside Superset: call gold_list_tables (or use the exact specialized table below), gold_describe_table when unsure of columns, then gold_query_readonly with valid Trino SQL on iceberg.gold.* only. For multi-part questions, issue independent tool calls in parallel:",
        "  · Daily revenue/new vs repeat: sales__daily | By state/payment method/order: sales__orders_wide | Categories: sales__category_monthly | Top products: sales__product_monthly",
        "  · Sellers (orders, revenue, late %, rating): ops__seller_scorecard | Delivery SLA: ops__delivery_sla | Returns: ops__returns | Order lifecycle: ops__order_lifecycle",
        "  · Late delivery impact on rating/tickets/repurchase: cx__late_delivery_impact | Complaints/tickets/sentiment: cx__complaint_topics, cx__tickets_daily, cx__review_sentiment",
        "  · Repeat customers (n_orders >= 2), RFM, customer LTV: journey__customer_360 | Path/timeline: journey__path_to_purchase, journey__customer_timeline",
        "  · Funnel conversion & zero-result searches: funnel__daily, funnel__search_terms, funnel__product",
        "  · ML M1–M6 metrics & M5 importance: ml__model_runs, ml__m5_feature_importance, ml__ticket_intent_eval | DQ checks: dq__daily, dq__freshness, dq__reconciliation, dq__injected_vs_detected",
        "- GlobalMart conventions: compare across markets using *_usd columns; use *_local for single-market currency details; filter is_valid_sale = true on sales__orders_wide and use order_value_usd for revenue (payment_value_usd can be NULL for UK); Olist products have title = NULL so never fabricate product names.",
        "- Always format Markdown tables cleanly with one row per line (never combine rows on one line with '| |') and matching '|' pipes in the separator row.",
        "- When answering from gold_query_readonly, cite the table(s) used and include a compact SQL block so users can verify the numbers.",
        "- For product recommendations use gold_get_recommendations; for exact Bitext intent listing use gold_search_support_kb.",
        "- For table schemas, column descriptions, tags, or lineage: call OpenMetadata tools and cite full FQNs (lakehouse_trino.iceberg.<schema>.<table>).",
        "- For cluster health or CPU/RAM: call prom_cluster_health or prom_resource_metrics.",
        "- For DAG statuses or failed tasks: call Airflow tools (runs sorted by run_after; keep exact dag_run_id with '+00:00'), then es_search_airflow_task_logs.",
        "- For container logs: call es_list_log_containers or es_search_container_logs.",
        "- For ingestion history/row counts: call trino_get_ingest_logs (ops.public.ingest_log) or trino_get_ingest_checkpoints.",
    ]
    base.append("\n".join(rules))
    return "\n".join(base)


ToolHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class ToolRegistry:
    """Holds role-scoped Gemini tool declarations and their async handlers."""

    def __init__(
        self,
        gold: TrinoGoldClient | None,
        superset: SupersetClient | None,
        om: OpenMetadataClient | None,
        prom: PrometheusClient | None,
        es: ElasticsearchLogsClient | None,
        af: AirflowClient | None,
        trino_ops: TrinoOpsClient | None,
        pg_rag: PgVectorRAGClient | None = None,
        cache: MetadataCache | None = None,
    ) -> None:
        self._gold = gold
        self._superset = superset
        self._om = om
        self._prom = prom
        self._es = es
        self._af = af
        self._trino_ops = trino_ops
        self._pg_rag = pg_rag
        self._cache = cache

    async def _cached(self, key: str, ttl_seconds: int, loader: Callable[[], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
        if self._cache is None:
            return await loader()
        return await self._cache.get_or_load(key, ttl_seconds, loader)

    def _rag_knowledge_tool(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        if self._pg_rag is None:
            return []
        rag = self._pg_rag
        return [
            (
                types.FunctionDeclaration(
                    name="rag_search_knowledge",
                    description="Hybrid RAG search (pgvector cosine + tsvector RRF) over BigHouse docs (thuat-ngu.md, giai-thich-dashboard.md, tra-cuu-su-co.md) and customer support FAQs (gold.search__support_kb).",
                    parameters_json_schema={
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "Question or terms in Vietnamese or English."},
                            "limit": {"type": "integer", "description": "Max documents (1-12). Default 6."},
                        },
                        "required": ["query"],
                    },
                ),
                lambda args: rag.search_knowledge(query=str(args.get("query", "")), limit=args.get("limit", 6)),
            )
        ]

    def _rag_product_tool(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        if self._pg_rag is None:
            return []
        rag = self._pg_rag
        return [
            (
                types.FunctionDeclaration(
                    name="rag_search_products",
                    description="Hybrid RAG product search (pgvector cosine + tsvector RRF) over indexed gold.search__product_documents with exact USD price, rating, and market filters.",
                    parameters_json_schema={
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "Natural-language product query in Vietnamese or English."},
                            "max_price_usd": {"type": "number", "description": "Optional maximum price in USD."},
                            "min_rating": {"type": "number", "description": "Optional minimum average rating (0-5)."},
                            "market": {"type": "string", "description": "Optional market filter (BR, UK, VN, US, EXT)."},
                            "limit": {"type": "integer", "description": "Max products (1-15). Default 8."},
                        },
                        "required": ["query"],
                    },
                ),
                lambda args: rag.search_products(
                    query=str(args.get("query", "")),
                    max_price_usd=float(args["max_price_usd"]) if args.get("max_price_usd") is not None else None,
                    min_rating=float(args["min_rating"]) if args.get("min_rating") is not None else None,
                    market=args.get("market"),
                    limit=args.get("limit", 8),
                ),
            )
        ]

    def _data_tools(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        tools: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
        tools.extend(self._rag_product_tool())
        tools.extend(self._rag_knowledge_tool())
        if self._gold is not None:
            gold = self._gold
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="gold_list_tables",
                            description="List available tables in iceberg.gold grouped by topic (sales, ops, cx, funnel, journey, ml, reco, dq, search).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "topic": {"type": "string", "description": "Optional topic prefix: sales, ops, cx, funnel, journey, ml, reco, dq, search."},
                                },
                            },
                        ),
                        lambda args: self._cached(
                            f"gold_tables:{(args.get('topic') or 'all').strip().lower()}",
                            120,
                            lambda: gold.list_tables(topic=args.get("topic")),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="gold_describe_table",
                            description="Get column names and Trino data types for a table in iceberg.gold.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "table_name": {"type": "string", "description": "Gold table name, e.g. 'sales__daily' or 'cx__complaint_topics'."},
                                },
                                "required": ["table_name"],
                            },
                        ),
                        lambda args: gold.describe_table(str(args.get("table_name", ""))),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="gold_query_readonly",
                            description="Execute a single read-only Trino SELECT/WITH query on iceberg.gold.* tables (auto-limited to <=100 rows).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "sql": {"type": "string", "description": "Trino SQL SELECT or WITH query referencing only iceberg.gold tables."},
                                    "limit": {"type": "integer", "description": "Max rows to return (1-100). Default 50."},
                                },
                                "required": ["sql"],
                            },
                        ),
                        lambda args: gold.query_readonly(sql=str(args.get("sql", "")), limit=args.get("limit", 50)),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="gold_get_recommendations",
                            description="Fetch ALS personalized recommendations (reco__user_top_n) or similar products (reco__item_similar) enriched with search__product_documents.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "product_key": {"type": "string", "description": "Optional product_key for similar items."},
                                    "customer_key": {"type": "string", "description": "Optional customer_key for personalized top-N."},
                                    "limit": {"type": "integer", "description": "Max recommendations (1-25). Default 10."},
                                },
                            },
                        ),
                        lambda args: gold.get_recommendations(
                            product_key=args.get("product_key"),
                            customer_key=args.get("customer_key"),
                            limit=args.get("limit", 10),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="gold_search_support_kb",
                            description="Search the customer support FAQ/intent knowledge base in iceberg.gold.search__support_kb (27 Bitext intents).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "query": {"type": "string", "description": "Keywords (e.g. 'cancel', 'refund', 'invoice', 'shipping')."},
                                    "limit": {"type": "integer", "description": "Max intents (1-27). Default 8."},
                                },
                                "required": ["query"],
                            },
                        ),
                        lambda args: gold.search_support_kb(query=str(args.get("query", "")), limit=args.get("limit", 8)),
                    ),
                ]
            )
        if self._superset is not None:
            ss = self._superset
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="superset_list_dashboards",
                            description="List approved Superset dashboards accessible to serving_user.",
                            parameters_json_schema={"type": "object", "properties": {}},
                        ),
                        lambda _args: self._cached("ss_dashboards:all", 120, ss.list_dashboards),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="superset_list_charts",
                            description="Search approved Superset charts by keyword (e.g. 'giao trễ', 'người bán', 'doanh thu').",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "keyword": {"type": "string", "description": "Optional substring filter on chart name or dataset."},
                                    "limit": {"type": "integer", "description": "Max charts (1-100). Default 30."},
                                },
                            },
                        ),
                        lambda args: self._cached(
                            f"ss_charts:{(args.get('keyword') or 'all').strip().lower()}:{int(args.get('limit', 30))}",
                            120,
                            lambda: ss.list_charts(keyword=args.get("keyword"), limit=args.get("limit", 30)),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="superset_get_chart_data",
                            description="Fetch exact approved KPI/chart data and SQL from Superset by chart_id.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "chart_id": {"type": "integer", "description": "Exact chart_id from superset_list_charts."},
                                    "max_rows": {"type": "integer", "description": "Max data rows to return (1-60). Default 30."},
                                },
                                "required": ["chart_id"],
                            },
                        ),
                        lambda args: ss.get_chart_data(chart_id=int(args.get("chart_id", 0)), max_rows=args.get("max_rows", 30)),
                    ),
                ]
            )
        return tools

    def _catalog_tools(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        tools: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
        tools.extend(self._rag_knowledge_tool())
        if self._om is None:
            return tools
        om = self._om
        tools.extend(
            [
                (
                    types.FunctionDeclaration(
                        name="om_list_tables",
                        description="List tables registered in OpenMetadata (source DBs, bronze, silver, gold).",
                        parameters_json_schema={
                            "type": "object",
                            "properties": {
                                "schema_filter": {"type": "string", "description": "Optional substring filter such as 'gold', 'silver', 'bronze', 'olist', or 'shop'."},
                                "limit": {"type": "integer", "description": "Max tables to return (1-100). Default 40."},
                            },
                        },
                    ),
                    lambda args: self._cached(
                        f"om_tables:{(args.get('schema_filter') or 'all').strip().lower()}:{int(args.get('limit', 40))}",
                        120,
                        lambda: om.list_tables(schema_filter=args.get("schema_filter"), limit=args.get("limit", 40)),
                    ),
                ),
                (
                    types.FunctionDeclaration(
                        name="om_search_tables",
                        description="Search tables in OpenMetadata by keyword (table name, column, or description).",
                        parameters_json_schema={
                            "type": "object",
                            "properties": {
                                "query": {"type": "string", "description": "Search keyword (e.g. 'orders', 'seller', 'review')."},
                                "schema_filter": {"type": "string", "description": "Optional substring filter like 'gold', 'silver', 'bronze'."},
                                "limit": {"type": "integer", "description": "Max results (1-25). Default 10."},
                            },
                            "required": ["query"],
                        },
                    ),
                    lambda args: om.search_tables(
                        query=str(args.get("query", "")),
                        schema_filter=args.get("schema_filter"),
                        limit=args.get("limit", 10),
                    ),
                ),
                (
                    types.FunctionDeclaration(
                        name="om_get_table_details",
                        description="Get table description, columns, types, tags (e.g. Ingest.Daily), owners, and custom properties from OpenMetadata.",
                        parameters_json_schema={
                            "type": "object",
                            "properties": {
                                "table_name": {"type": "string", "description": "Full FQN (lakehouse_trino.iceberg.gold.sales__orders_wide) or short name (gold.sales__orders_wide)."},
                            },
                            "required": ["table_name"],
                        },
                    ),
                    lambda args: om.get_table_details(str(args.get("table_name", ""))),
                ),
                (
                    types.FunctionDeclaration(
                        name="om_get_table_lineage",
                        description="Get upstream and downstream table lineage from OpenMetadata (source -> bronze -> silver -> gold).",
                        parameters_json_schema={
                            "type": "object",
                            "properties": {
                                "table_name": {"type": "string", "description": "Full FQN or short name (e.g. gold.sales__orders_wide)."},
                                "upstream_depth": {"type": "integer", "description": "Upstream hops (0-5). Default 3."},
                                "downstream_depth": {"type": "integer", "description": "Downstream hops (0-5). Default 2."},
                            },
                            "required": ["table_name"],
                        },
                    ),
                    lambda args: om.get_table_lineage(
                        table_name=str(args.get("table_name", "")),
                        upstream_depth=args.get("upstream_depth", 3),
                        downstream_depth=args.get("downstream_depth", 2),
                    ),
                ),
            ]
        )
        return tools

    def _ops_tools(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        tools: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
        if self._prom is not None:
            prom = self._prom
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="prom_cluster_health",
                            description="Check Prometheus scrape target health (up/down), Trino running queries, and host RAM usage %.",
                            parameters_json_schema={"type": "object", "properties": {}},
                        ),
                        lambda _args: prom.cluster_health(),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="prom_resource_metrics",
                            description="Inspect container memory (MB) and 5m CPU usage (%) from Prometheus cAdvisor metrics.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "service_filter": {"type": "string", "description": "Optional substring filter (e.g. 'trino', 'spark', 'airflow')."},
                                    "limit": {"type": "integer", "description": "Max containers (1-30). Default 12."},
                                },
                            },
                        ),
                        lambda args: prom.resource_metrics(service_filter=args.get("service_filter"), limit=args.get("limit", 12)),
                    ),
                ]
            )
        if self._es is not None:
            es = self._es
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="es_search_airflow_task_logs",
                            description="Search Airflow task execution logs in Elasticsearch (logs-docker-*, container.name='airflow-task'). Set only_errors=true to inspect failures.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "dag_id": {"type": "string", "description": "Filter by airflow.dag_id."},
                                    "task_id": {"type": "string", "description": "Filter by airflow.task_id."},
                                    "run_id": {"type": "string", "description": "Filter by airflow.run_id."},
                                    "only_errors": {"type": "boolean", "description": "If true, filter log.level='error'."},
                                    "keyword": {"type": "string", "description": "Optional full-text query on log message."},
                                    "hours": {"type": "integer", "description": "Lookback window in hours (1-720). Default 72."},
                                    "limit": {"type": "integer", "description": "Max log lines (1-50). Default 20."},
                                },
                            },
                        ),
                        lambda args: es.search_airflow_task_logs(
                            dag_id=args.get("dag_id"),
                            task_id=args.get("task_id"),
                            run_id=args.get("run_id"),
                            only_errors=bool(args.get("only_errors", False)),
                            keyword=args.get("keyword"),
                            hours=args.get("hours", 72),
                            limit=args.get("limit", 20),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="es_search_container_logs",
                            description="Search Docker container logs in Elasticsearch (logs-docker-*).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "container_name": {"type": "string", "description": "Exact container name, e.g. 'lakehouse-trino-1', 'lakehouse-nifi-1', 'lakehouse-openmetadata-1'."},
                                    "service_name": {"type": "string", "description": "Optional compose service name."},
                                    "keyword": {"type": "string", "description": "Optional keyword query on log message."},
                                    "hours": {"type": "integer", "description": "Lookback window in hours (1-168). Default 6."},
                                    "limit": {"type": "integer", "description": "Max log lines (1-50). Default 25."},
                                },
                            },
                        ),
                        lambda args: es.search_container_logs(
                            container_name=args.get("container_name"),
                            service_name=args.get("service_name"),
                            keyword=args.get("keyword"),
                            hours=args.get("hours", 6),
                            limit=args.get("limit", 25),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="es_list_log_containers",
                            description="Aggregate log volume by container.name and log.level in Elasticsearch (logs-docker-*).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "hours": {"type": "integer", "description": "Lookback window in hours (1-168). Default 24."},
                                },
                            },
                        ),
                        lambda args: es.list_log_containers(hours=args.get("hours", 24)),
                    ),
                ]
            )
        if self._af is not None:
            af = self._af
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="airflow_list_dags",
                            description="List Airflow DAGs via REST API v2 (paused state, schedule, tags).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "limit": {"type": "integer", "description": "Max DAGs (1-100). Default 25."},
                                },
                            },
                        ),
                        lambda args: self._cached(
                            f"af_dags:{int(args.get('limit', 25))}",
                            90,
                            lambda: af.list_dags(limit=args.get("limit", 25)),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="airflow_get_dag_runs",
                            description="Get recent DAG runs sorted by run_after descending (supports manual runs with null logical_date).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "dag_id": {"type": "string", "description": "Exact Airflow dag_id."},
                                    "state": {"type": "string", "description": "Optional filter: queued, running, success, failed."},
                                    "limit": {"type": "integer", "description": "Max runs (1-30). Default 10."},
                                },
                                "required": ["dag_id"],
                            },
                        ),
                        lambda args: af.get_dag_runs(
                            dag_id=str(args.get("dag_id", "")),
                            state=args.get("state"),
                            limit=args.get("limit", 10),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="airflow_get_task_instances",
                            description="Get task instances for a specific Airflow DAG run to pinpoint failed tasks.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "dag_id": {"type": "string", "description": "Exact Airflow dag_id."},
                                    "dag_run_id": {"type": "string", "description": "Exact dag_run_id copied verbatim from airflow_get_dag_runs (keep '+00:00' suffix, do not change to 'Z')."},
                                    "state": {"type": "string", "description": "Optional filter: failed, success, running, skipped, upstream_failed."},
                                    "limit": {"type": "integer", "description": "Max tasks (1-100). Default 50."},
                                },
                                "required": ["dag_id", "dag_run_id"],
                            },
                        ),
                        lambda args: af.get_task_instances(
                            dag_id=str(args.get("dag_id", "")),
                            dag_run_id=str(args.get("dag_run_id", "")),
                            state=args.get("state"),
                            limit=args.get("limit", 50),
                        ),
                    ),
                ]
            )
        if self._trino_ops is not None:
            trino_ops = self._trino_ops
            tools.extend(
                [
                    (
                        types.FunctionDeclaration(
                            name="trino_get_ingest_logs",
                            description="Query recent ingestion runs from Trino ops.public.ingest_log (table, mode, batch_id, row_count, status, message).",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "table_filter": {"type": "string", "description": "Optional substring matching table_key or target_table (e.g. 'olist', 'shop')."},
                                    "status": {"type": "string", "description": "Optional status filter (e.g. 'FAILED', 'SUCCESS')."},
                                    "limit": {"type": "integer", "description": "Max rows (1-50). Default 20."},
                                },
                            },
                        ),
                        lambda args: trino_ops.get_ingest_logs(
                            table_filter=args.get("table_filter"),
                            status=args.get("status"),
                            limit=args.get("limit", 20),
                        ),
                    ),
                    (
                        types.FunctionDeclaration(
                            name="trino_get_ingest_checkpoints",
                            description="Query ingestion checkpoints from Trino ops.public.ingest_checkpoint.",
                            parameters_json_schema={
                                "type": "object",
                                "properties": {
                                    "table_filter": {"type": "string", "description": "Optional substring filter."},
                                },
                            },
                        ),
                        lambda args: trino_ops.get_ingest_checkpoints(table_filter=args.get("table_filter")),
                    ),
                ]
            )
        return tools

    def for_mode(
        self,
        mode: ChatMode,
        allowed_domains: set[str] | None = None,
    ) -> tuple[list[types.FunctionDeclaration], dict[str, ToolHandler], dict[str, bool]]:
        domains = allowed_domains if allowed_domains is not None else {"data", "catalog", "ops"}
        pairs: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
        active: dict[str, bool] = {}
        if mode in ("auto", "data") and "data" in domains:
            pairs.extend(self._data_tools())
            if self._gold is not None:
                active["trino_gold"] = True
            if self._superset is not None:
                active["superset"] = True
            if self._pg_rag is not None:
                active["pgvector"] = True
        if mode in ("auto", "catalog") and "catalog" in domains:
            pairs.extend(self._catalog_tools())
            if self._om is not None:
                active["openmetadata"] = True
            if self._pg_rag is not None:
                active["pgvector"] = True
        if mode in ("auto", "ops") and "ops" in domains:
            pairs.extend(self._ops_tools())
            if self._prom is not None:
                active["prometheus"] = True
            if self._es is not None:
                active["elasticsearch"] = True
            if self._af is not None:
                active["airflow"] = True
            if self._trino_ops is not None:
                active["trino_ops"] = True
        decls: list[types.FunctionDeclaration] = []
        handlers: dict[str, ToolHandler] = {}
        for decl, handler in pairs:
            if decl.name and decl.name not in handlers:
                decls.append(decl)
                handlers[decl.name] = handler
        return decls, handlers, active


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_json_logging()
    settings = load_settings()
    app.state.settings = settings
    app.state.model = settings.gemini_chat_model or DEFAULT_MODEL
    app.state.models = dict(MODEL_DISPLAY_NAMES)
    app.state.models.setdefault(app.state.model, "BigHouse Gemini")

    gold_client = TrinoGoldClient(settings) if settings.trino_gold_configured else None
    superset_client = SupersetClient(settings) if settings.superset_configured else None
    om_client = OpenMetadataClient(settings) if settings.openmetadata_configured else None
    prom_client = PrometheusClient(settings) if settings.prometheus_configured else None
    es_client = ElasticsearchLogsClient(settings) if settings.elasticsearch_configured else None
    af_client = AirflowClient(settings) if settings.airflow_configured else None
    trino_ops_client = TrinoOpsClient(settings) if settings.trino_ops_configured else None
    pg_rag_client = PgVectorRAGClient(settings) if (settings.pg_rag_configured and settings.gemini_api_key) else None
    cache = MetadataCache(settings)

    if pg_rag_client is not None:
        try:
            await asyncio.to_thread(pg_rag_client.ensure_schema_sync)
        except Exception as exc:
            LOGGER.warning("pgvector schema init skipped: %s", type(exc).__name__)

    app.state.pg_rag = pg_rag_client
    app.state.cache = cache
    app.state.tools = ToolRegistry(
        gold_client,
        superset_client,
        om_client,
        prom_client,
        es_client,
        af_client,
        trino_ops_client,
        pg_rag=pg_rag_client,
        cache=cache,
    )

    app.state.gemini = None
    try:
        if settings.gemini_api_key:
            async with genai.Client(api_key=settings.gemini_api_key, vertexai=False).aio as client:
                app.state.gemini = client
                yield
        else:
            yield
    finally:
        await cache.aclose()
        for client in (superset_client, om_client, prom_client, es_client, af_client):
            if client is not None:
                await client.aclose()


app = FastAPI(title="BigHouse Chat", lifespan=lifespan)
app.add_middleware(
    TrustedHostMiddleware,
    allowed_hosts=["localhost", "127.0.0.1", "serving-chat", "app", "testserver", "*.ts.net"],
)


def _available_modes(settings: Settings, username: str | None = None) -> list[dict[str, Any]]:
    permitted = allowed_modes_for_user(username, settings)
    scoped = auto_domains_for_user(username, settings)
    auto_desc = (
        "Data + Catalog (chỉ đọc)"
        if scoped == {"data", "catalog"}
        else "Data + Catalog + Ops (8 nguồn)"
    )
    return [
        {
            "id": "auto",
            "label": "Auto",
            "description": auto_desc,
            "available": settings.data_enabled or settings.catalog_enabled or settings.ops_enabled,
            "allowed": "auto" in permitted,
        },
        {
            "id": "data",
            "label": "Data (Gold & BI)",
            "description": "Superset, 37 bảng gold & RAG",
            "available": settings.data_enabled,
            "allowed": "data" in permitted,
        },
        {
            "id": "catalog",
            "label": "Catalog (OM)",
            "description": "OpenMetadata & thuật ngữ RAG",
            "available": settings.catalog_enabled or settings.pg_rag_configured,
            "allowed": "catalog" in permitted,
        },
        {
            "id": "ops",
            "label": "Ops & Logs",
            "description": "Prometheus, ES, Airflow, Trino ops",
            "available": settings.ops_enabled,
            "allowed": "ops" in permitted,
        },
        {
            "id": "chat_only",
            "label": "Chat only",
            "description": "Chỉ Gemini, không gọi tool",
            "available": True,
            "allowed": "chat_only" in permitted,
        },
    ]


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/chat/status")
async def status(request: Request):
    settings: Settings = request.app.state.settings
    model = request.app.state.model
    models = request.app.state.models
    username = _request_user(request)
    permitted = allowed_modes_for_user(username, settings)
    default_mode = settings.default_mode if settings.default_mode in permitted else (
        "data" if "data" in permitted and settings.data_enabled else "chat_only"
    )
    return {
        "configured": request.app.state.gemini is not None,
        "model": model,
        "display_name": models[model],
        "models": [{"id": model_id, "display_name": label} for model_id, label in models.items()],
        "mode": default_mode,
        "user": username,
        "rbac_enabled": settings.enable_user_rbac,
        "connectors": settings.connector_status(),
        "modes": _available_modes(settings, username),
    }


def _resolve_mode(requested: ChatMode | None, settings: Settings, username: str | None = None) -> ChatMode:
    permitted = allowed_modes_for_user(username, settings)
    if requested is None:
        if settings.default_mode in permitted:
            return settings.default_mode  # type: ignore[return-value]
        return "data" if ("data" in permitted and settings.data_enabled) else "chat_only"
    if requested not in permitted:
        raise HTTPException(
            403,
            f"Tài khoản '{username or 'guest'}' không có quyền sử dụng chế độ '{requested}'.",
        )
    if requested == "data" and not settings.data_enabled:
        raise HTTPException(503, "Data connectors (Superset / Trino gold / pgvector) are not configured on this server.")
    if requested == "catalog" and not (settings.catalog_enabled or settings.pg_rag_configured):
        raise HTTPException(503, "OpenMetadata connector is not configured on this server.")
    if requested == "ops" and not settings.ops_enabled:
        raise HTTPException(503, "Ops & Logs connectors are not configured on this server.")
    if requested == "auto" and not (settings.data_enabled or settings.catalog_enabled or settings.ops_enabled):
        return "chat_only"
    return requested


def _extract_output_tokens(response: Any) -> int | None:
    usage = getattr(response, "usage_metadata", None)
    if usage is None:
        return None
    val = getattr(usage, "candidates_token_count", None)
    return int(val) if isinstance(val, int) else None


def _response_has_content(response: Any) -> bool:
    if getattr(response, "function_calls", None):
        return True
    candidates = getattr(response, "candidates", None) or []
    model_content = getattr(candidates[0], "content", None) if candidates else None
    parts = getattr(model_content, "parts", None) or []
    text = "".join(p.text for p in parts if isinstance(getattr(p, "text", None), str)) or (
        getattr(response, "text", None) or ""
    )
    return bool(text.strip())


def _alternate_model(model: str, models: dict[str, str]) -> str | None:
    for candidate in models:
        if candidate != model:
            return candidate
    return None


def _retry_delay_seconds(exc: Exception, default_delay: float) -> float:
    """Parse API retryDelay when available (clamped) or return jittered backoff."""
    msg = str(exc)
    match = re.search(r"retry in (\d+(?:\.\d+)?)s|retryDelay['\"]?\s*[:=]\s*['\"]?(\d+)s", msg, re.I)
    if match:
        raw = float(match.group(1) or match.group(2))
        return min(12.0, max(1.0, raw + 0.5))
    return default_delay + random.uniform(0.15, 0.65)


async def _generate_with_retry_and_fallback(
    gemini: Any,
    model: str,
    models: dict[str, str],
    contents: list[types.Content],
    config: types.GenerateContentConfig,
) -> tuple[Any, str]:
    """Retry on transient Gemini 429/5xx or empty response with backoff, then fall back."""
    schedule: list[tuple[str, float]] = [(model, 2.5), (model, 5.0)]
    alt = _alternate_model(model, models)
    if alt:
        schedule.append((alt, 1.0))

    last_exc: Exception | None = None
    last_resp: Any = None
    cand_model = model
    delay_next = 0.0
    for idx in range(len(schedule) + 1):
        if delay_next > 0:
            await asyncio.sleep(delay_next)
        try:
            resp = await gemini.models.generate_content(
                model=cand_model,
                contents=contents,
                config=config,
            )
            last_resp = resp
            if _response_has_content(resp) or idx == len(schedule):
                if cand_model != model:
                    log_event("gemini_fallback", primary=model, fallback=cand_model)
                return resp, cand_model
            log_event("gemini_empty_retry", model=cand_model, attempt=idx + 1)
            cand_model, delay_next = schedule[idx]
        except errors.APIError as exc:
            last_exc = exc
            if exc.code not in RETRYABLE_GEMINI_CODES or idx == len(schedule):
                raise
            next_model, base_delay = schedule[idx]
            delay_next = _retry_delay_seconds(exc, base_delay)
            log_event(
                "gemini_retry",
                model=cand_model,
                next_model=next_model,
                code=exc.code,
                attempt=idx + 1,
                delay_s=round(delay_next, 2),
            )
            cand_model = next_model
    if last_resp is not None:
        return last_resp, cand_model
    assert last_exc is not None
    raise last_exc


async def _run_tool(name: str, args: dict[str, Any], handlers: dict[str, ToolHandler]) -> tuple[dict[str, Any], bool]:
    handler = handlers.get(name)
    if handler is None:
        TOOL_CALLS.labels(tool=name or "unknown", status="forbidden").inc()
        return {"error": f"Tool '{name}' is not allowed in the current mode."}, False
    started = perf_counter()
    try:
        result = await handler(args)
        ok = not bool(result.get("error"))
        TOOL_DURATION.labels(tool=name).observe(perf_counter() - started)
        TOOL_CALLS.labels(tool=name, status="ok" if ok else "error").inc()
        return result, ok
    except httpx.HTTPStatusError as exc:
        TOOL_DURATION.labels(tool=name).observe(perf_counter() - started)
        TOOL_CALLS.labels(tool=name, status="error").inc()
        body = redact_secrets(exc.response.text, max_len=240)
        LOGGER.warning("Tool %s HTTP %s: %s", name, exc.response.status_code, body)
        return {"error": f"Upstream HTTP {exc.response.status_code}: {body}"}, False
    except httpx.RequestError as exc:
        TOOL_DURATION.labels(tool=name).observe(perf_counter() - started)
        TOOL_CALLS.labels(tool=name, status="error").inc()
        LOGGER.warning("Tool %s network error: %s", name, type(exc).__name__)
        return {"error": f"Could not reach upstream service ({type(exc).__name__})."}, False
    except Exception as exc:
        TOOL_DURATION.labels(tool=name).observe(perf_counter() - started)
        TOOL_CALLS.labels(tool=name, status="error").inc()
        LOGGER.warning("Tool %s failed: %s", name, type(exc).__name__)
        return {"error": f"Tool error: {redact_secrets(str(exc), max_len=240)}"}, False


def _handle_gemini_error(exc: errors.APIError) -> HTTPException:
    LOGGER.warning("Gemini returned HTTP %s", exc.code)
    if exc.code == 429:
        return HTTPException(429, "Gemini rate limit or quota reached. Try again later.")
    if exc.code in (401, 403):
        return HTTPException(502, "Gemini rejected the API credentials or model access.")
    if exc.code == 400:
        return HTTPException(502, "Gemini rejected the request. Check the API key and model settings.")
    if exc.code == 404:
        return HTTPException(502, "The configured Gemini model is unavailable.")
    return HTTPException(502, "Gemini could not complete the request. Try again.")


async def _record_outcome(
    request: Request,
    username: str | None,
    mode: ChatMode,
    used_model: str,
    tools_used: list[str],
    metrics: ReplyMetrics,
    status_label: str,
) -> None:
    CHAT_REQUESTS.labels(mode=mode, model=used_model, status=status_label).inc()
    if "ttft_ms" in metrics:
        CHAT_TTFT.labels(mode=mode).observe(metrics["ttft_ms"] / 1000.0)
    if "output_tokens" in metrics and metrics["output_tokens"] > 0:
        OUTPUT_TOKENS.labels(model=used_model).inc(metrics["output_tokens"])
    log_event(
        "chat_request",
        username=username,
        mode=mode,
        model=used_model,
        tools=tools_used,
        ttft_ms=metrics.get("ttft_ms"),
        output_tokens=metrics.get("output_tokens"),
        status=status_label,
    )
    pg_rag: PgVectorRAGClient | None = getattr(request.app.state, "pg_rag", None)
    if pg_rag is not None:
        await pg_rag.record_audit(
            username=username,
            mode=mode,
            model=used_model,
            tools_used=tools_used,
            ttft_ms=metrics.get("ttft_ms"),
            output_tokens=metrics.get("output_tokens"),
            status=status_label,
        )


async def generate_reply(
    request: Request,
    payload: ChatRequest,
    model: str,
    mode: ChatMode,
    username: str | None = None,
) -> AsyncIterator[ReplyEvent]:
    settings: Settings = request.app.state.settings
    scoped_domains = auto_domains_for_user(username, settings) if mode == "auto" else {"data", "catalog", "ops"}
    decls, handlers, active_connectors = request.app.state.tools.for_mode(mode, scoped_domains)
    system_instruction = _build_system_instruction(mode, active_connectors, scoped_domains)
    contents: list[types.Content] = [
        types.Content(
            role="model" if message.role == "assistant" else "user",
            parts=[types.Part.from_text(text=message.content)],
        )
        for message in payload.messages
    ]
    base_config_kwargs: dict[str, Any] = {
        "system_instruction": system_instruction,
        "max_output_tokens": 4096,
    }
    tool_config_kwargs = dict(base_config_kwargs)
    if decls:
        tool_config_kwargs["tools"] = [types.Tool(function_declarations=decls)]

    metrics: ReplyMetrics = {}
    tools_used: list[str] = []
    used_model = model
    started = perf_counter()
    status_label = "ok"

    try:
        async with asyncio.timeout(75):
            if not decls:
                alt = _alternate_model(model, request.app.state.models)
                stream_models = [model, model] + ([alt] if alt else [])
                for s_idx, cand_model in enumerate(stream_models):
                    used_model = cand_model
                    try:
                        stream = await request.app.state.gemini.models.generate_content_stream(
                            model=cand_model,
                            contents=contents,
                            config=types.GenerateContentConfig(**base_config_kwargs),
                        )
                        async with aclosing(stream):
                            async for chunk in stream:
                                tokens = _extract_output_tokens(chunk)
                                if tokens is not None:
                                    metrics["output_tokens"] = tokens
                                text = chunk.text
                                if not text:
                                    continue
                                if "ttft_ms" not in metrics and text.strip():
                                    metrics["ttft_ms"] = round((perf_counter() - started) * 1000)
                                    yield {"delta": text, "metrics": {"ttft_ms": metrics["ttft_ms"]}}
                                else:
                                    yield {"delta": text}
                        if "ttft_ms" in metrics:
                            break
                        if s_idx < len(stream_models) - 1:
                            log_event("gemini_stream_empty_fallback", primary=cand_model, fallback=stream_models[s_idx + 1])
                            continue
                    except errors.APIError as exc:
                        if "ttft_ms" not in metrics and exc.code in RETRYABLE_GEMINI_CODES and s_idx < len(stream_models) - 1:
                            delay_s = _retry_delay_seconds(exc, 2.5 if s_idx == 0 else 1.0)
                            log_event("gemini_stream_retry", model=cand_model, code=exc.code, delay_s=round(delay_s, 2))
                            await asyncio.sleep(delay_s)
                            continue
                        raise
                if "ttft_ms" not in metrics:
                    raise HTTPException(502, "Gemini returned no text. Try rephrasing your message.")
                yield {"done": True, "metrics": metrics, "tools_used": tools_used, "model": used_model}
                return

            final_text = ""
            total_tokens = 0
            for _round in range(MAX_TOOL_ROUNDS):
                response, used_model = await _generate_with_retry_and_fallback(
                    request.app.state.gemini,
                    model,
                    request.app.state.models,
                    contents,
                    types.GenerateContentConfig(**tool_config_kwargs),
                )
                tokens = _extract_output_tokens(response)
                if tokens is not None:
                    total_tokens += tokens

                candidates = getattr(response, "candidates", None) or []
                model_content = getattr(candidates[0], "content", None) if candidates else None
                function_calls = getattr(response, "function_calls", None) or []

                if not function_calls:
                    parts = getattr(model_content, "parts", None) or []
                    final_text = "".join(
                        p.text for p in parts if isinstance(getattr(p, "text", None), str)
                    ) or (getattr(response, "text", None) or "")
                    break

                if model_content is not None:
                    contents.append(model_content)

                response_parts: list[types.Part] = []
                for call in function_calls:
                    name = str(getattr(call, "name", "") or "")
                    raw_args = getattr(call, "args", None)
                    args = dict(raw_args) if isinstance(raw_args, dict) else {}
                    label = TOOL_LABELS.get(name, name)
                    yield {"tool_event": {"name": name, "label": label, "status": "running"}}
                    result, ok = await _run_tool(name, args, handlers)
                    if name and name not in tools_used:
                        tools_used.append(name)
                    yield {
                        "tool_event": {
                            "name": name,
                            "label": label,
                            "status": "done" if ok else "error",
                        }
                    }
                    response_parts.append(types.Part.from_function_response(name=name, response=result))

                contents.append(types.Content(role="user", parts=response_parts))
            else:
                stream = await request.app.state.gemini.models.generate_content_stream(
                    model=used_model,
                    contents=contents,
                    config=types.GenerateContentConfig(**base_config_kwargs),
                )
                async with aclosing(stream):
                    async for chunk in stream:
                        tokens = _extract_output_tokens(chunk)
                        if tokens is not None:
                            metrics["output_tokens"] = total_tokens + tokens
                        text = chunk.text
                        if not text:
                            continue
                        if "ttft_ms" not in metrics and text.strip():
                            metrics["ttft_ms"] = round((perf_counter() - started) * 1000)
                            yield {"delta": text, "metrics": {"ttft_ms": metrics["ttft_ms"]}}
                        else:
                            yield {"delta": text}
                if "ttft_ms" not in metrics:
                    raise HTTPException(502, "Gemini returned no text. Try rephrasing your message.")
                yield {"done": True, "metrics": metrics, "tools_used": tools_used, "model": used_model}
                return

            if not final_text.strip():
                raise HTTPException(502, "Gemini returned no text. Try rephrasing your message.")
            metrics["ttft_ms"] = round((perf_counter() - started) * 1000)
            if total_tokens > 0:
                metrics["output_tokens"] = total_tokens
            yield {"delta": final_text, "metrics": metrics}
            yield {"done": True, "metrics": metrics, "tools_used": tools_used, "model": used_model}

    except errors.APIError as exc:
        status_label = f"gemini_{exc.code}"
        raise _handle_gemini_error(exc) from None
    except TimeoutError:
        status_label = "timeout"
        raise HTTPException(504, "Gemini or lakehouse tools took too long to respond. Try again.") from None
    except HTTPException as exc:
        status_label = f"http_{exc.status_code}"
        raise
    except Exception as exc:
        status_label = "error"
        LOGGER.warning("Gemini request failed: %s", type(exc).__name__)
        raise HTTPException(502, "Could not reach Gemini. Check the server connection and try again.") from None
    finally:
        await _record_outcome(request, username, mode, used_model, tools_used, metrics, status_label)


@app.post("/api/chat")
async def chat(request: Request, payload: ChatRequest):
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != "application/json":
        raise HTTPException(415, "Send an application/json request.")
    if request.app.state.gemini is None:
        raise HTTPException(503, "Set GEMINI_API_KEY in BigHouse/.env and restart the chat server.")
    model = payload.model or request.app.state.model
    if model not in request.app.state.models:
        raise HTTPException(422, "Choose a model listed by the BigHouse chat status endpoint.")
    username = _request_user(request)
    try:
        mode = _resolve_mode(payload.mode, request.app.state.settings, username)
    except HTTPException as exc:
        CHAT_REQUESTS.labels(mode=payload.mode or "none", model=model, status=f"http_{exc.status_code}").inc()
        raise

    if STREAM_TYPE in request.headers.get("accept", "").split(",")[0].strip():
        async def events():
            try:
                async with aclosing(generate_reply(request, payload, model, mode, username)) as reply:
                    async for event in reply:
                        yield json.dumps(event, ensure_ascii=False) + "\n"
            except HTTPException as exc:
                yield json.dumps({"error": exc.detail}, ensure_ascii=False) + "\n"

        return StreamingResponse(events(), media_type=STREAM_TYPE, headers={"Cache-Control": "no-store"})

    chunks: list[str] = []
    metrics: ReplyMetrics = {}
    tools_used: list[str] = []
    used_model = model
    async for event in generate_reply(request, payload, model, mode, username):
        if "delta" in event:
            chunks.append(event["delta"])
        if event.get("done"):
            metrics = event.get("metrics", {})
            tools_used = event.get("tools_used", [])
            used_model = event.get("model", model)
    return {
        "reply": "".join(chunks).strip(),
        "metrics": metrics,
        "tools_used": tools_used,
        "mode": mode,
        "model": used_model,
    }


app.mount("/", StaticFiles(directory=FRONTEND, html=True), name="frontend")
