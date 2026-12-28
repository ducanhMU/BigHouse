"""Serve the BigHouse chat UI with Gemini, OpenMetadata catalog, and Ops/Logs tools."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing, asynccontextmanager
import json
import logging
from pathlib import Path
from time import perf_counter
from typing import Any, Literal, TypedDict

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from google import genai
from google.genai import errors, types
import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

from chat.config import Settings, load_settings
from chat.connectors.openmetadata import OpenMetadataClient
from chat.connectors.ops_logs import (
    AirflowClient,
    ElasticsearchLogsClient,
    TrinoOpsClient,
    redact_secrets,
)

DEFAULT_MODEL = "gemini-3.1-flash-lite"
MODEL_DISPLAY_NAMES = {
    DEFAULT_MODEL: "BigHouse 3.1 Flash Lite",
    "gemini-3.5-flash-lite": "BigHouse 3.5 Flash Lite",
}
STREAM_TYPE = "application/x-ndjson"
FRONTEND = Path(__file__).resolve().parents[1] / "frontend"
LOGGER = logging.getLogger(__name__)
MAX_TOOL_ROUNDS = 5

ChatMode = Literal["auto", "catalog", "ops", "chat_only"]

TOOL_LABELS: dict[str, str] = {
    "om_list_tables": "Liệt kê bảng OpenMetadata",
    "om_search_tables": "Tìm bảng trong OpenMetadata",
    "om_get_table_details": "Xem schema & mô tả bảng",
    "om_get_table_lineage": "Tra cứu lineage bảng",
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


def _build_system_instruction(mode: ChatMode, active_connectors: dict[str, bool]) -> str:
    enabled_list = [name for name, ok in active_connectors.items() if ok]
    base = [
        "You are BigHouse, the AI engineering assistant for the BigHouse Lakehouse platform.",
        "Always reply in the user's language (Vietnamese if the user writes Vietnamese).",
        "Formatting: use plain Unicode arrows (→) instead of LaTeX math like $\\rightarrow$.",
        "Be accurate, concise, and strictly grounded in tool outputs.",
        "Never invent table names, column descriptions, lineage edges, DAG statuses, run IDs, timestamps, or log errors.",
    ]
    if mode == "chat_only" or not enabled_list:
        base.append(
            "This session is in chat-only mode with no connected data or tools. "
            "When asked about actual datasets, metadata, DAGs, or logs, explain that limitation and offer general guidance."
        )
        return " ".join(base)

    base.append(f"Connected read-only sources for this mode ({mode}): {', '.join(enabled_list)}.")
    if mode == "catalog":
        base.append(
            "You are acting as the Catalog Agent (BA/DA/DS scope). "
            "You only have read-only access to OpenMetadata. You do NOT have access to logs, Airflow, or Trino ops in this mode; "
            "if the user asks about operational logs or DAG runs, tell them to switch to Ops & Logs or Auto mode."
        )
    elif mode == "ops":
        base.append(
            "You are acting as the Ops & Logs Agent (Admin scope). "
            "You only have read-only access to Elasticsearch logs-docker-*, Airflow REST API v2, and Trino ops catalog (ingest_log/checkpoint). "
            "You do NOT have access to OpenMetadata catalog/lineage in this mode; "
            "if the user asks about table metadata or lineage, tell them to switch to Catalog or Auto mode."
        )
    else:
        base.append(
            "You have read-only access to OpenMetadata (catalog/lineage) and operational logs (Elasticsearch, Airflow API v2, Trino ops catalog)."
        )

    base.append(
        "Usage rules:\n"
        "- For table schemas, columns, descriptions, tags, or lineage: always call OpenMetadata tools. "
        "Cite full FQNs (lakehouse_trino.iceberg.<schema>.<table>).\n"
        "- For DAG statuses or failed tasks: call Airflow tools (dag runs are sorted by run_after because manual runs can have null logical_date), "
        "then call es_search_airflow_task_logs (optionally with only_errors=true) to inspect root-cause messages.\n"
        "- For container errors or runtime issues: call es_list_log_containers or es_search_container_logs.\n"
        "- For ingestion history, row counts, or failed loads: call trino_get_ingest_logs (ops.public.ingest_log) or trino_get_ingest_checkpoints.\n"
        "- Always cite concrete evidence from tools (FQN, dag_id/task_id/run_id, @timestamp, batch_id, row_count, status).\n"
        "- Note that you do NOT yet query row-level business tables (e.g., revenue numbers in iceberg.gold) directly; explain that if asked."
    )
    return "\n".join(base)


ToolHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class ToolRegistry:
    """Holds role-scoped Gemini tool declarations and their async handlers."""

    def __init__(
        self,
        om: OpenMetadataClient | None,
        es: ElasticsearchLogsClient | None,
        af: AirflowClient | None,
        trino_ops: TrinoOpsClient | None,
    ) -> None:
        self._om = om
        self._es = es
        self._af = af
        self._trino_ops = trino_ops

    def _catalog_tools(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        if self._om is None:
            return []
        om = self._om
        return [
            (
                types.FunctionDeclaration(
                    name="om_list_tables",
                    description="List tables registered in OpenMetadata (source DBs, bronze, silver, gold).",
                    parameters_json_schema={
                        "type": "object",
                        "properties": {
                            "schema_filter": {
                                "type": "string",
                                "description": "Optional substring filter such as 'gold', 'silver', 'bronze', 'olist', or 'shop'.",
                            },
                            "limit": {"type": "integer", "description": "Max tables to return (1-100). Default 40."},
                        },
                    },
                ),
                lambda args: om.list_tables(
                    schema_filter=args.get("schema_filter"),
                    limit=args.get("limit", 40),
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
                            "table_name": {
                                "type": "string",
                                "description": "Full FQN (lakehouse_trino.iceberg.gold.sales__orders_wide) or short name (gold.sales__orders_wide).",
                            },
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
                            "table_name": {
                                "type": "string",
                                "description": "Full FQN or short name (e.g. gold.sales__orders_wide).",
                            },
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

    def _ops_tools(self) -> list[tuple[types.FunctionDeclaration, ToolHandler]]:
        tools: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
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
                        lambda args: af.list_dags(limit=args.get("limit", 25)),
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

    def for_mode(self, mode: ChatMode) -> tuple[list[types.FunctionDeclaration], dict[str, ToolHandler], dict[str, bool]]:
        pairs: list[tuple[types.FunctionDeclaration, ToolHandler]] = []
        active: dict[str, bool] = {}
        if mode in ("auto", "catalog"):
            pairs.extend(self._catalog_tools())
            if self._om is not None:
                active["openmetadata"] = True
        if mode in ("auto", "ops"):
            pairs.extend(self._ops_tools())
            if self._es is not None:
                active["elasticsearch"] = True
            if self._af is not None:
                active["airflow"] = True
            if self._trino_ops is not None:
                active["trino_ops"] = True
        decls = [decl for decl, _ in pairs]
        handlers = {decl.name: handler for decl, handler in pairs if decl.name}
        return decls, handlers, active


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    app.state.settings = settings
    app.state.model = settings.gemini_chat_model or DEFAULT_MODEL
    app.state.models = dict(MODEL_DISPLAY_NAMES)
    app.state.models.setdefault(app.state.model, "BigHouse Gemini")

    om_client = OpenMetadataClient(settings) if settings.openmetadata_configured else None
    es_client = ElasticsearchLogsClient(settings) if settings.elasticsearch_configured else None
    af_client = AirflowClient(settings) if settings.airflow_configured else None
    trino_ops_client = TrinoOpsClient(settings) if settings.trino_ops_configured else None
    app.state.tools = ToolRegistry(om_client, es_client, af_client, trino_ops_client)

    app.state.gemini = None
    try:
        if settings.gemini_api_key:
            async with genai.Client(api_key=settings.gemini_api_key, vertexai=False).aio as client:
                app.state.gemini = client
                yield
        else:
            yield
    finally:
        for client in (om_client, es_client, af_client):
            if client is not None:
                await client.aclose()


app = FastAPI(title="BigHouse Chat", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])


def _available_modes(settings: Settings) -> list[dict[str, Any]]:
    return [
        {
            "id": "auto",
            "label": "Auto",
            "description": "OpenMetadata + Logs & Ops",
            "available": settings.catalog_enabled or settings.ops_enabled,
        },
        {
            "id": "catalog",
            "label": "Catalog (OM)",
            "description": "Chỉ đọc OpenMetadata (schema, lineage)",
            "available": settings.catalog_enabled,
        },
        {
            "id": "ops",
            "label": "Ops & Logs",
            "description": "Chỉ đọc ES logs, Airflow API, Trino ops",
            "available": settings.ops_enabled,
        },
        {
            "id": "chat_only",
            "label": "Chat only",
            "description": "Chỉ trò chuyện Gemini, không gọi tool",
            "available": True,
        },
    ]


@app.get("/api/chat/status")
async def status(request: Request):
    settings: Settings = request.app.state.settings
    model = request.app.state.model
    models = request.app.state.models
    return {
        "configured": request.app.state.gemini is not None,
        "model": model,
        "display_name": models[model],
        "models": [{"id": model_id, "display_name": label} for model_id, label in models.items()],
        "mode": settings.default_mode,
        "connectors": settings.connector_status(),
        "modes": _available_modes(settings),
    }


def _resolve_mode(requested: ChatMode | None, settings: Settings) -> ChatMode:
    if requested is None:
        return settings.default_mode  # type: ignore[return-value]
    if requested == "catalog" and not settings.catalog_enabled:
        raise HTTPException(503, "OpenMetadata connector is not configured on this server.")
    if requested == "ops" and not settings.ops_enabled:
        raise HTTPException(503, "Ops & Logs connectors are not configured on this server.")
    if requested == "auto" and not (settings.catalog_enabled or settings.ops_enabled):
        return "chat_only"
    return requested


def _extract_output_tokens(response: Any) -> int | None:
    usage = getattr(response, "usage_metadata", None)
    if usage is None:
        return None
    val = getattr(usage, "candidates_token_count", None)
    return int(val) if isinstance(val, int) else None


async def _run_tool(name: str, args: dict[str, Any], handlers: dict[str, ToolHandler]) -> tuple[dict[str, Any], bool]:
    handler = handlers.get(name)
    if handler is None:
        return {"error": f"Tool '{name}' is not allowed in the current mode."}, False
    try:
        result = await handler(args)
        return result, "error" not in result
    except httpx.HTTPStatusError as exc:
        body = redact_secrets(exc.response.text, max_len=240)
        LOGGER.warning("Tool %s HTTP %s: %s", name, exc.response.status_code, body)
        return {"error": f"Upstream HTTP {exc.response.status_code}: {body}"}, False
    except httpx.RequestError as exc:
        LOGGER.warning("Tool %s network error: %s", name, type(exc).__name__)
        return {"error": f"Could not reach upstream service ({type(exc).__name__})."}, False
    except Exception as exc:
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


async def generate_reply(
    request: Request,
    payload: ChatRequest,
    model: str,
    mode: ChatMode,
) -> AsyncIterator[ReplyEvent]:
    decls, handlers, active_connectors = request.app.state.tools.for_mode(mode)
    system_instruction = _build_system_instruction(mode, active_connectors)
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
    started = perf_counter()

    try:
        async with asyncio.timeout(75):
            if not decls:
                stream = await request.app.state.gemini.models.generate_content_stream(
                    model=model,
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
                if "ttft_ms" not in metrics:
                    raise HTTPException(502, "Gemini returned no text. Try rephrasing your message.")
                yield {"done": True, "metrics": metrics, "tools_used": tools_used}
                return

            # Tool-calling loop: keep model Content verbatim to preserve thought_signature.
            final_text = ""
            total_tokens = 0
            for _round in range(MAX_TOOL_ROUNDS):
                response = await request.app.state.gemini.models.generate_content(
                    model=model,
                    contents=contents,
                    config=types.GenerateContentConfig(**tool_config_kwargs),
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
                # Hit max tool rounds: request final synthesis without tools.
                stream = await request.app.state.gemini.models.generate_content_stream(
                    model=model,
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
                yield {"done": True, "metrics": metrics, "tools_used": tools_used}
                return

            if not final_text.strip():
                raise HTTPException(502, "Gemini returned no text. Try rephrasing your message.")
            metrics["ttft_ms"] = round((perf_counter() - started) * 1000)
            if total_tokens > 0:
                metrics["output_tokens"] = total_tokens
            yield {"delta": final_text, "metrics": metrics}
            yield {"done": True, "metrics": metrics, "tools_used": tools_used}

    except errors.APIError as exc:
        raise _handle_gemini_error(exc) from None
    except TimeoutError:
        raise HTTPException(504, "Gemini or lakehouse tools took too long to respond. Try again.") from None
    except HTTPException:
        raise
    except Exception as exc:
        LOGGER.warning("Gemini request failed: %s", type(exc).__name__)
        raise HTTPException(502, "Could not reach Gemini. Check the server connection and try again.") from None


@app.post("/api/chat")
async def chat(request: Request, payload: ChatRequest):
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != "application/json":
        raise HTTPException(415, "Send an application/json request.")
    if request.app.state.gemini is None:
        raise HTTPException(503, "Set GEMINI_API_KEY in BigHouse/.env and restart the chat server.")
    model = payload.model or request.app.state.model
    if model not in request.app.state.models:
        raise HTTPException(422, "Choose a model listed by the BigHouse chat status endpoint.")
    mode = _resolve_mode(payload.mode, request.app.state.settings)

    if STREAM_TYPE in request.headers.get("accept", "").split(",")[0].strip():
        async def events():
            try:
                async with aclosing(generate_reply(request, payload, model, mode)) as reply:
                    async for event in reply:
                        yield json.dumps(event, ensure_ascii=False) + "\n"
            except HTTPException as exc:
                yield json.dumps({"error": exc.detail}, ensure_ascii=False) + "\n"

        return StreamingResponse(events(), media_type=STREAM_TYPE, headers={"Cache-Control": "no-store"})

    chunks: list[str] = []
    metrics: ReplyMetrics = {}
    tools_used: list[str] = []
    async for event in generate_reply(request, payload, model, mode):
        if "delta" in event:
            chunks.append(event["delta"])
        if event.get("done"):
            metrics = event.get("metrics", {})
            tools_used = event.get("tools_used", [])
    return {"reply": "".join(chunks).strip(), "metrics": metrics, "tools_used": tools_used, "mode": mode}


app.mount("/", StaticFiles(directory=FRONTEND, html=True), name="frontend")
