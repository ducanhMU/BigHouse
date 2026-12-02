import base64
import hashlib
import json
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Optional

import redis
import structlog
from fastapi import FastAPI, File, HTTPException, Query, Request, Response, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from .agents import agent_orchestrator
from .config import settings
from .gemini_client import gemini_service
from .lakehouse_connector import lakehouse_connector
from .logging_setup import logger
from .metadata_catalog import metadata_catalog
from .metrics import (
    ACTIVE_CHAT_STREAMS,
    HTTP_REQUESTS_TOTAL,
    LLM_REQUEST_DURATION,
    LLM_REQUESTS_TOTAL,
    LLM_TOKENS_TOTAL,
    LLM_TTFT_SECONDS,
    SEMANTIC_CACHE_EVENTS,
    collect_telemetry_snapshot,
)
from .pixel_rag import pixel_rag
from .storage import object_storage

redis_client: Optional[redis.Redis] = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global redis_client
    logger.info("serving_startup_begin", service=settings.service_name, version=settings.service_version)
    redis_client = redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        decode_responses=True,
    )
    object_storage.ensure_buckets()
    metadata_catalog.init()
    pixel_rag.ensure_schema()
    logger.info("serving_startup_ready")
    yield
    metadata_catalog.close()
    if redis_client:
        redis_client.close()
    logger.info("serving_shutdown_complete")


app = FastAPI(
    title="BigHouse Multi-Agent & PixelRAG Serving Gateway",
    version=settings.service_version,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_observability_middleware(request: Request, call_next):
    trace_id = request.headers.get("X-Trace-ID") or uuid.uuid4().hex[:16]
    request.state.trace_id = trace_id
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(trace_id=trace_id, path=request.url.path, method=request.method)

    start = time.perf_counter()
    try:
        response = await call_next(request)
        status_code = response.status_code
    except Exception as exc:
        HTTP_REQUESTS_TOTAL.labels(method=request.method, path=request.url.path, status="500").inc()
        logger.exception("http_request_unhandled_error", error=str(exc))
        raise

    duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
    if request.url.path != "/metrics":
        HTTP_REQUESTS_TOTAL.labels(method=request.method, path=request.url.path, status=str(status_code)).inc()
        logger.info("http_request", status_code=status_code, latency_ms=duration_ms)

    response.headers["X-Trace-ID"] = trace_id
    return response


# --- Schemas ---
class ChatAttachment(BaseModel):
    name: str
    mime_type: str = "image/png"
    data_base64: str


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    conversation_id: str = Field(default_factory=lambda: uuid.uuid4().hex[:12])
    message: str
    history: list[ChatMessage] = Field(default_factory=list)
    model: str = Field(default=settings.gemini_chat_model)
    user_role: str = Field(default="user")  # user | catalog | ops
    agent_mode: str = Field(default="auto")  # auto | data | catalog | ops | pixel_rag
    rag_enabled: bool = True
    top_k: int = Field(default=4, ge=1, le=10)
    temperature: float = Field(default=0.3, ge=0.0, le=1.5)
    use_cache: bool = True
    attachments: list[ChatAttachment] = Field(default_factory=list)


class OpenAIMessage(BaseModel):
    role: str
    content: str


class OpenAIChatRequest(BaseModel):
    model: str = Field(default=settings.gemini_chat_model)
    messages: list[OpenAIMessage]
    user_role: str = "user"
    agent_mode: str = "auto"
    rag_enabled: bool = True
    top_k: int = 4
    temperature: float = 0.3
    stream: bool = False


class SearchRequest(BaseModel):
    query: str
    top_k: int = Field(default=5, ge=1, le=20)


class LakehouseSyncRequest(BaseModel):
    table_name: Optional[str] = None
    limit_rows: int = Field(default=100, ge=1, le=2000)
    trigger_source: str = "manual"


# --- Health & Metrics ---
@app.get("/health")
def health():
    return {"status": "ok", "service": settings.service_name, "version": settings.service_version}


@app.get("/ready")
def ready():
    deps = {
        "postgres": metadata_catalog.health_check(),
        "redis": _check_redis(),
        "storage": object_storage.health_check(),
        "trino": lakehouse_connector.check_trino_health(),
        "openmetadata": metadata_catalog.check_openmetadata_health(),
        "prometheus": agent_orchestrator.check_prometheus(),
        "elasticsearch": agent_orchestrator.check_elasticsearch(),
        "airflow": agent_orchestrator.check_airflow(),
        "superset": agent_orchestrator.check_superset(),
    }
    core_ok = deps["postgres"] and deps["redis"]
    return {"ready": core_ok, "dependencies": deps}


def _check_redis() -> bool:
    try:
        return bool(redis_client and redis_client.ping())
    except Exception:
        return False


@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/models")
def list_models():
    return {
        "models": [
            {"id": "gemini-3.5-flash-lite", "label": "Gemini 3.5 Flash-Lite", "tier": "fast-multimodal"},
            {"id": "gemini-4-hydrogen", "label": "Gemini 4 Hydrogen", "tier": "frontier-reasoning"},
            {"id": "gemini-3.8-flash", "label": "Gemini 3.8 Flash", "tier": "balanced-multimodal"},
            {"id": "gemini-3.5-flash", "label": "Gemini 3.5 Flash", "tier": "multimodal"},
        ]
    }


@app.get("/api/roles")
def list_roles():
    return {"roles": agent_orchestrator.list_roles()}


# --- Pixel RAG Endpoints ---
@app.post("/api/rag/ingest")
async def ingest_asset(file: UploadFile = File(...)):
    raw_bytes = await file.read()
    if not raw_bytes:
        raise HTTPException(status_code=400, detail="Empty file uploaded")
    return pixel_rag.ingest_file(
        filename=file.filename or "untitled",
        content=raw_bytes,
        content_type=file.content_type or "application/octet-stream",
    )


@app.get("/api/rag/documents")
def get_documents():
    docs = pixel_rag.list_documents()
    return {"documents": docs, "total": len(docs)}


@app.delete("/api/rag/documents/{doc_id}")
def remove_document(doc_id: str):
    pixel_rag.delete_document(doc_id)
    return {"deleted": doc_id}


@app.post("/api/rag/search")
def search_pixel_rag(req: SearchRequest):
    results = pixel_rag.search(query=req.query, top_k=req.top_k)
    return {"query": req.query, "results": results}


@app.get("/api/rag/assets/{bucket}/{object_path:path}")
def proxy_asset(bucket: str, object_path: str):
    if bucket not in {settings.serving_s3_raw_bucket, settings.serving_s3_patch_bucket}:
        raise HTTPException(status_code=403, detail="Bucket access denied")
    data = object_storage.get_bytes(bucket, object_path)
    if data is None:
        raise HTTPException(status_code=404, detail="Asset not found")
    media_type = "image/png" if object_path.endswith(".png") else "application/octet-stream"
    return Response(content=data, media_type=media_type, headers={"Cache-Control": "public, max-age=3600"})


# --- Chat & OpenAI-Compatible Serving ---
@app.post("/api/chat/stream")
async def chat_stream(req: ChatRequest, request: Request):
    trace_id = getattr(request.state, "trace_id", uuid.uuid4().hex[:16])

    allowed_ok, resolved_agent, block_msg = agent_orchestrator.resolve_agent(
        req.user_role, req.agent_mode, req.message
    )
    rag_mode = f"{resolved_agent}+pixel_rag" if req.rag_enabled else resolved_agent

    query_img_bytes: Optional[bytes] = None
    query_img_mime = "image/png"
    user_images: list[tuple[bytes, str, str]] = []
    for att in req.attachments:
        try:
            raw = base64.b64decode(att.data_base64.split(",")[-1])
            user_images.append((raw, att.mime_type, f"User Attachment: {att.name}"))
            if query_img_bytes is None:
                query_img_bytes = raw
                query_img_mime = att.mime_type
        except Exception:
            continue

    cache_key = _build_cache_key(
        req.model, req.user_role, resolved_agent, req.rag_enabled, req.top_k, req.message, len(req.attachments)
    )
    cached_payload = None
    if allowed_ok and req.use_cache and not req.attachments and not req.history and redis_client:
        try:
            raw_cached = redis_client.get(cache_key)
            if raw_cached:
                cached_payload = json.loads(raw_cached)
                SEMANTIC_CACHE_EVENTS.labels(result="hit").inc()
            else:
                SEMANTIC_CACHE_EVENTS.labels(result="miss").inc()
        except Exception:
            pass
    elif allowed_ok and req.use_cache:
        SEMANTIC_CACHE_EVENTS.labels(result="miss").inc()

    async def event_generator():
        ACTIVE_CHAT_STREAMS.inc()
        req_start = time.perf_counter()
        ttft_ms = 0.0
        prompt_tokens = 0
        completion_tokens = 0
        status = "ok"
        citations: list[dict[str, Any]] = []
        tool_traces: list[dict[str, Any]] = []
        full_answer = ""

        try:
            if not allowed_ok:
                yield _sse(
                    "meta",
                    {
                        "trace_id": trace_id,
                        "cache_hit": False,
                        "rag_mode": "guardrail_blocked",
                        "user_role": req.user_role,
                        "agent_used": resolved_agent,
                        "citations": [],
                        "tool_traces": [],
                    },
                )
                yield _sse("token", {"text": block_msg or "Yêu cầu bị chặn bởi guardrail phân quyền."})
                total_ms = round((time.perf_counter() - req_start) * 1000.0, 2)
                yield _sse(
                    "done",
                    {
                        "trace_id": trace_id,
                        "cache_hit": False,
                        "ttft_ms": total_ms,
                        "total_ms": total_ms,
                        "prompt_tokens": 0,
                        "completion_tokens": 0,
                    },
                )
                LLM_REQUESTS_TOTAL.labels(model=req.model, rag_mode="guardrail_blocked", status="blocked").inc()
                metadata_catalog.log_inference_audit(
                    trace_id=trace_id,
                    conversation_id=req.conversation_id,
                    model_name=req.model,
                    rag_mode="guardrail_blocked",
                    retrieved_fqns=[],
                    ttft_ms=total_ms,
                    total_ms=total_ms,
                    prompt_tokens=0,
                    completion_tokens=0,
                    cache_hit=False,
                    status="blocked",
                    user_role=req.user_role,
                    agent_used=resolved_agent,
                )
                return

            if cached_payload is not None:
                citations = cached_payload.get("citations", [])
                tool_traces = cached_payload.get("tool_traces", [])
                answer = cached_payload.get("answer", "")
                yield _sse(
                    "meta",
                    {
                        "trace_id": trace_id,
                        "cache_hit": True,
                        "rag_mode": rag_mode,
                        "user_role": req.user_role,
                        "agent_used": resolved_agent,
                        "citations": citations,
                        "tool_traces": tool_traces,
                    },
                )
                yield _sse("token", {"text": answer})
                total_ms = round((time.perf_counter() - req_start) * 1000.0, 2)
                yield _sse(
                    "done",
                    {
                        "trace_id": trace_id,
                        "cache_hit": True,
                        "ttft_ms": 1.0,
                        "total_ms": total_ms,
                        "prompt_tokens": 0,
                        "completion_tokens": len(answer.split()),
                    },
                )
                LLM_REQUESTS_TOTAL.labels(model=req.model, rag_mode=rag_mode, status="ok").inc()
                LLM_REQUEST_DURATION.labels(model=req.model, rag_mode=rag_mode).observe(total_ms / 1000.0)
                metadata_catalog.log_inference_audit(
                    trace_id=trace_id,
                    conversation_id=req.conversation_id,
                    model_name=req.model,
                    rag_mode=rag_mode,
                    retrieved_fqns=[c["doc_fqn"] for c in citations if c.get("doc_fqn")],
                    ttft_ms=1.0,
                    total_ms=total_ms,
                    prompt_tokens=0,
                    completion_tokens=len(answer.split()),
                    cache_hit=True,
                    user_role=req.user_role,
                    agent_used=resolved_agent,
                )
                return

            # 1. Run Multi-Agent Tools (Catalog / Ops / Data)
            if resolved_agent in {"catalog", "ops", "data"}:
                tool_traces = agent_orchestrator.run_agent_tools(
                    user_role=req.user_role,
                    agent_name=resolved_agent,
                    model=req.model,
                    message=req.message,
                )

            # 2. Pixel RAG Retrieval (pgvector dual-vector search)
            rag_images: list[tuple[bytes, str, str]] = []
            if req.rag_enabled:
                citations = pixel_rag.search(
                    query=req.message,
                    top_k=req.top_k,
                    query_image_bytes=query_img_bytes,
                    query_image_mime=query_img_mime,
                )
                seen_keys = set()
                for c in citations:
                    img_key = c.get("patch_image_key") or c.get("full_image_key")
                    if img_key and img_key not in seen_keys and len(rag_images) < 4:
                        img_bytes = object_storage.get_bytes(settings.serving_s3_patch_bucket, img_key)
                        if img_bytes:
                            rag_images.append(
                                (img_bytes, "image/png", f"{c['filename']} p{c['page_num']} ({c['patch_label']}, score={c['score']})")
                            )
                            seen_keys.add(img_key)

            yield _sse(
                "meta",
                {
                    "trace_id": trace_id,
                    "cache_hit": False,
                    "rag_mode": rag_mode,
                    "user_role": req.user_role,
                    "agent_used": resolved_agent,
                    "citations": citations,
                    "tool_traces": tool_traces,
                },
            )

            system_instruction, grounded_prompt = _build_grounded_prompt(
                user_message=req.message,
                user_role=req.user_role,
                agent_name=resolved_agent,
                tool_traces=tool_traces,
                citations=citations,
                rag_enabled=req.rag_enabled,
            )
            all_images = user_images + rag_images

            first_token_seen = False
            for evt in gemini_service.stream_chat(
                model=req.model,
                system_instruction=system_instruction,
                user_prompt=grounded_prompt,
                history=[h.model_dump() for h in req.history],
                image_parts=all_images,
                temperature=req.temperature,
            ):
                if evt["type"] == "text":
                    if not first_token_seen:
                        first_token_seen = True
                        ttft_sec = time.perf_counter() - req_start
                        ttft_ms = round(ttft_sec * 1000.0, 2)
                        LLM_TTFT_SECONDS.labels(model=req.model, rag_mode=rag_mode).observe(ttft_sec)
                    full_answer += evt["text"]
                    yield _sse("token", {"text": evt["text"]})
                elif evt["type"] == "usage":
                    prompt_tokens = evt.get("prompt_tokens", 0)
                    completion_tokens = evt.get("completion_tokens", 0)
                elif evt["type"] == "error":
                    status = "error"
                    yield _sse("error", {"error": evt["error"]})

            total_sec = time.perf_counter() - req_start
            total_ms = round(total_sec * 1000.0, 2)

            LLM_REQUESTS_TOTAL.labels(model=req.model, rag_mode=rag_mode, status=status).inc()
            LLM_REQUEST_DURATION.labels(model=req.model, rag_mode=rag_mode).observe(total_sec)
            if prompt_tokens:
                LLM_TOKENS_TOTAL.labels(model=req.model, direction="prompt").inc(prompt_tokens)
            if completion_tokens:
                LLM_TOKENS_TOTAL.labels(model=req.model, direction="completion").inc(completion_tokens)

            if status == "ok" and req.use_cache and not req.attachments and not req.history and redis_client and full_answer:
                try:
                    redis_client.setex(
                        cache_key,
                        300,
                        json.dumps({"answer": full_answer, "citations": citations, "tool_traces": tool_traces}),
                    )
                except Exception:
                    pass

            metadata_catalog.log_inference_audit(
                trace_id=trace_id,
                conversation_id=req.conversation_id,
                model_name=req.model,
                rag_mode=rag_mode,
                retrieved_fqns=list({c["doc_fqn"] for c in citations if c.get("doc_fqn")}),
                ttft_ms=ttft_ms,
                total_ms=total_ms,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cache_hit=False,
                status=status,
                user_role=req.user_role,
                agent_used=resolved_agent,
            )

            logger.info(
                "chat_stream_complete",
                model=req.model,
                user_role=req.user_role,
                agent_used=resolved_agent,
                rag_mode=rag_mode,
                tool_calls=len(tool_traces),
                citations_count=len(citations),
                ttft_ms=ttft_ms,
                total_ms=total_ms,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                status=status,
            )

            yield _sse(
                "done",
                {
                    "trace_id": trace_id,
                    "cache_hit": False,
                    "ttft_ms": ttft_ms,
                    "total_ms": total_ms,
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                },
            )
        finally:
            ACTIVE_CHAT_STREAMS.dec()

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.post("/v1/chat/completions")
def openai_compatible_chat(req: OpenAIChatRequest, request: Request):
    """OpenAI-compatible serving endpoint with multi-agent routing & PixelRAG."""
    trace_id = getattr(request.state, "trace_id", uuid.uuid4().hex[:16])
    user_msgs = [m for m in req.messages if m.role == "user"]
    if not user_msgs:
        raise HTTPException(status_code=400, detail="At least one user message is required")
    last_query = user_msgs[-1].content
    history = [{"role": m.role, "content": m.content} for m in req.messages[:-1]]

    allowed_ok, resolved_agent, block_msg = agent_orchestrator.resolve_agent(
        req.user_role, req.agent_mode, last_query
    )
    if not allowed_ok:
        raise HTTPException(status_code=403, detail=block_msg)

    start = time.perf_counter()
    tool_traces = (
        agent_orchestrator.run_agent_tools(req.user_role, resolved_agent, req.model, last_query)
        if resolved_agent in {"catalog", "ops", "data"}
        else []
    )
    citations = pixel_rag.search(query=last_query, top_k=req.top_k) if req.rag_enabled else []
    rag_images: list[tuple[bytes, str, str]] = []
    for c in citations[:3]:
        key = c.get("patch_image_key") or c.get("full_image_key")
        if key:
            data = object_storage.get_bytes(settings.serving_s3_patch_bucket, key)
            if data:
                rag_images.append((data, "image/png", f"{c['filename']} ({c['patch_label']})"))

    sys_inst, prompt = _build_grounded_prompt(
        last_query, req.user_role, resolved_agent, tool_traces, citations, req.rag_enabled
    )
    chunks: list[str] = []
    prompt_tokens = 0
    completion_tokens = 0
    for evt in gemini_service.stream_chat(req.model, sys_inst, prompt, history, rag_images, req.temperature):
        if evt["type"] == "text":
            chunks.append(evt["text"])
        elif evt["type"] == "usage":
            prompt_tokens = evt["prompt_tokens"]
            completion_tokens = evt["completion_tokens"]
        elif evt["type"] == "error":
            LLM_REQUESTS_TOTAL.labels(model=req.model, rag_mode="openai_compat", status="error").inc()
            raise HTTPException(status_code=502, detail=evt["error"])

    total_sec = time.perf_counter() - start
    LLM_REQUESTS_TOTAL.labels(model=req.model, rag_mode="openai_compat", status="ok").inc()
    LLM_REQUEST_DURATION.labels(model=req.model, rag_mode="openai_compat").observe(total_sec)
    answer = "".join(chunks)

    return {
        "id": f"chatcmpl-{trace_id}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": req.model,
        "choices": [{"index": 0, "message": {"role": "assistant", "content": answer}, "finish_reason": "stop"}],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
        "agent_used": resolved_agent,
        "tool_traces": tool_traces,
        "pixel_rag_citations": citations,
    }


# --- Metadata, Lineage & Live OpenMetadata Catalog ---
@app.get("/api/metadata/entities")
def list_metadata_entities(
    entity_type: Optional[str] = Query(default=None),
    q: Optional[str] = Query(default=None),
):
    return {"entities": metadata_catalog.list_entities(entity_type=entity_type, query=q)}


@app.get("/api/metadata/lineage")
def get_metadata_lineage():
    return metadata_catalog.get_lineage_graph()


@app.get("/api/metadata/audits")
def get_inference_audits(limit: int = Query(default=30, ge=1, le=200)):
    return {"audits": metadata_catalog.list_recent_audits(limit=limit)}


@app.get("/api/metadata/openmetadata/search")
def search_external_openmetadata(q: str = Query(default="*"), limit: int = Query(default=15, ge=1, le=50)):
    return metadata_catalog.search_openmetadata_tables(query=q, limit=limit)


# --- Lakehouse Gold Connector (Trino + Lakekeeper / Airflow Webhook) ---
@app.get("/api/lakehouse/status")
def get_lakehouse_status():
    return lakehouse_connector.get_status()


@app.post("/api/lakehouse/sync")
@app.post("/api/lakehouse/webhook/airflow")
def sync_lakehouse_gold(req: LakehouseSyncRequest = LakehouseSyncRequest()):
    return lakehouse_connector.sync_gold_to_serving(
        table_name=req.table_name,
        limit_rows=req.limit_rows,
        trigger_source=req.trigger_source,
    )


# --- Telemetry Summary for UI ---
@app.get("/api/telemetry/summary")
def get_telemetry_summary():
    pixel_rag.refresh_corpus_gauges()
    snapshot = collect_telemetry_snapshot()
    snapshot["services"] = {
        "serving": True,
        "postgres": metadata_catalog.health_check(),
        "redis": _check_redis(),
        "trino": lakehouse_connector.check_trino_health(),
        "openmetadata": metadata_catalog.check_openmetadata_health(),
        "prometheus": agent_orchestrator.check_prometheus(),
        "elasticsearch": agent_orchestrator.check_elasticsearch(),
        "airflow": agent_orchestrator.check_airflow(),
        "superset": agent_orchestrator.check_superset(),
    }
    return snapshot


# --- Helpers ---
def _sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


def _build_cache_key(
    model: str, user_role: str, agent: str, rag_enabled: bool, top_k: int, message: str, attachment_count: int
) -> str:
    raw = f"{model}:{user_role}:{agent}:{rag_enabled}:{top_k}:{attachment_count}:{message.strip().lower()}"
    return "serving:cache:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _build_grounded_prompt(
    user_message: str,
    user_role: str,
    agent_name: str,
    tool_traces: list[dict[str, Any]],
    citations: list[dict[str, Any]],
    rag_enabled: bool,
) -> tuple[str, str]:
    sections: list[str] = []

    if tool_traces:
        trace_lines = []
        for idx, tr in enumerate(tool_traces, start=1):
            res_str = json.dumps(tr.get("result", {}), ensure_ascii=False, default=str)[:3500]
            trace_lines.append(f"[Tool {idx}: {tr['tool']}({json.dumps(tr.get('args', {}), ensure_ascii=False)})]\n{res_str}")
        sections.append("### Live Lakehouse Agent Tool Results\n" + "\n\n".join(trace_lines))

    if rag_enabled and citations:
        context_lines = []
        for idx, c in enumerate(citations, start=1):
            context_lines.append(
                f"[Source {idx}] File: {c['filename']} (Page {c['page_num']}, Patch: {c['patch_label']}, Score: {c['score']})\n"
                f"Caption: {c.get('caption', '')}\n"
                f"Region detail: {c.get('region_note', '')}\n"
                f"OCR/Text: {(c.get('ocr_text') or '')[:900]}"
            )
        sections.append("### Retrieved Pixel RAG Context\n" + "\n\n".join(context_lines))

    system_inst = (
        f"You are the BigHouse Lakehouse Multi-Agent Assistant (active agent: `{agent_name}`, user role: `{user_role}`). "
        "Ground your response strictly on the live tool results and/or retrieved Pixel RAG patches provided below. "
        "Do not fabricate metrics, table names, or log lines that are not present in the tool outputs. "
        "Cite visual/RAG sources as [Source 1], [Source 2] and tool evidence clearly using clean markdown in the user's language."
    )

    if not sections:
        return system_inst, user_message

    prompt = "\n\n".join(sections) + f"\n\n### User Question\n{user_message}"
    return system_inst, prompt

