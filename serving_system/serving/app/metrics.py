from prometheus_client import Counter, Gauge, Histogram, REGISTRY

# --- Serving & LLM Gateway Metrics ---
HTTP_REQUESTS_TOTAL = Counter(
    "pixelrag_http_requests_total",
    "Total HTTP requests handled by the serving gateway",
    ["method", "path", "status"],
)

LLM_REQUESTS_TOTAL = Counter(
    "pixelrag_llm_requests_total",
    "Total LLM chat/completion requests",
    ["model", "rag_mode", "status"],
)

LLM_REQUEST_DURATION = Histogram(
    "pixelrag_llm_request_duration_seconds",
    "End-to-end LLM + RAG/Agent serving latency in seconds",
    ["model", "rag_mode"],
    buckets=(0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0),
)

LLM_TTFT_SECONDS = Histogram(
    "pixelrag_llm_ttft_seconds",
    "Time to first token (TTFT) in seconds for streaming responses",
    ["model", "rag_mode"],
    buckets=(0.05, 0.1, 0.25, 0.5, 0.8, 1.2, 2.0, 4.0, 8.0),
)

LLM_TOKENS_TOTAL = Counter(
    "pixelrag_llm_tokens_total",
    "Estimated/reported LLM tokens processed",
    ["model", "direction"],
)

ACTIVE_CHAT_STREAMS = Gauge(
    "pixelrag_active_chat_streams",
    "Currently open SSE chat streams",
)

SEMANTIC_CACHE_EVENTS = Counter(
    "pixelrag_cache_events_total",
    "Redis RAG/chat cache outcomes",
    ["result"],
)

# --- Multi-Agent & Guardrail Metrics ---
AGENT_CALLS_TOTAL = Counter(
    "serving_agent_calls_total",
    "Multi-agent tool invocations partitioned by agent, tool, and status",
    ["agent", "tool", "status"],
)

GUARDRAIL_BLOCKS_TOTAL = Counter(
    "serving_guardrail_blocks_total",
    "Requests or tool calls blocked by role-based guardrails",
    ["role", "reason"],
)

# --- Pixel RAG Metrics ---
RAG_INGESTIONS_TOTAL = Counter(
    "pixelrag_ingestions_total",
    "Total documents/images ingested into Pixel RAG",
    ["media_type", "status"],
)

RAG_INGESTION_DURATION = Histogram(
    "pixelrag_ingestion_duration_seconds",
    "Time spent tiling, vision-analyzing, embedding, and storing assets",
    ["media_type"],
    buckets=(0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 45.0),
)

RAG_RETRIEVAL_DURATION = Histogram(
    "pixelrag_retrieval_duration_seconds",
    "Pixel RAG hybrid retrieval duration in seconds",
    ["mode"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0),
)

RAG_SIMILARITY_SCORE = Histogram(
    "pixelrag_top_similarity_score",
    "Top-1 similarity score returned by Pixel RAG retrieval",
    buckets=(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0),
)

RAG_CORPUS_DOCUMENTS = Gauge(
    "pixelrag_corpus_documents",
    "Current count of unique documents/images indexed in Pixel RAG",
)

RAG_CORPUS_PATCHES = Gauge(
    "pixelrag_corpus_patches",
    "Current count of visual patches/chunks stored in pgvector",
)

# --- External Dependency & Lineage Metrics ---
GEMINI_API_CALLS_TOTAL = Counter(
    "pixelrag_gemini_api_calls_total",
    "Gemini API calls by operation and status",
    ["operation", "status"],
)

METADATA_LINEAGE_EVENTS_TOTAL = Counter(
    "pixelrag_metadata_lineage_events_total",
    "OpenMetadata-compatible entity and lineage events emitted",
    ["event_type"],
)

LAKEHOUSE_SYNC_RUNS_TOTAL = Counter(
    "pixelrag_lakehouse_sync_runs_total",
    "Upstream Lakehouse Gold -> Serving sync runs",
    ["trigger_source", "status"],
)

LAKEHOUSE_RECORDS_SYNCED_TOTAL = Counter(
    "pixelrag_lakehouse_records_synced_total",
    "Gold layer records indexed into Serving/pgvector",
    ["table_name"],
)

LAKEHOUSE_SYNC_DURATION = Histogram(
    "pixelrag_lakehouse_sync_duration_seconds",
    "Duration of Gold layer -> Serving sync runs",
    buckets=(0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
)


def collect_telemetry_snapshot() -> dict:
    """Read key counters and histograms directly from Prometheus REGISTRY for the UI summary."""
    summary = {
        "llm_requests": 0.0,
        "llm_errors": 0.0,
        "cache_hits": 0.0,
        "cache_misses": 0.0,
        "ingestions": 0.0,
        "prompt_tokens": 0.0,
        "completion_tokens": 0.0,
        "active_streams": 0.0,
        "corpus_documents": 0.0,
        "corpus_patches": 0.0,
        "agent_calls": 0.0,
        "guardrail_blocks": 0.0,
        "avg_latency_ms": 0.0,
        "avg_ttft_ms": 0.0,
    }

    duration_sum = 0.0
    duration_count = 0.0
    ttft_sum = 0.0
    ttft_count = 0.0

    for metric in REGISTRY.collect():
        for sample in metric.samples:
            name = sample.name
            val = float(sample.value)
            labels = sample.labels

            if name == "pixelrag_llm_requests_total":
                summary["llm_requests"] += val
                if labels.get("status") != "ok":
                    summary["llm_errors"] += val
            elif name == "pixelrag_cache_events_total":
                if labels.get("result") == "hit":
                    summary["cache_hits"] += val
                elif labels.get("result") == "miss":
                    summary["cache_misses"] += val
            elif name == "pixelrag_ingestions_total" and labels.get("status") == "ok":
                summary["ingestions"] += val
            elif name == "pixelrag_llm_tokens_total":
                if labels.get("direction") == "prompt":
                    summary["prompt_tokens"] += val
                elif labels.get("direction") == "completion":
                    summary["completion_tokens"] += val
            elif name == "pixelrag_active_chat_streams":
                summary["active_streams"] = val
            elif name == "pixelrag_corpus_documents":
                summary["corpus_documents"] = val
            elif name == "pixelrag_corpus_patches":
                summary["corpus_patches"] = val
            elif name == "serving_agent_calls_total":
                summary["agent_calls"] += val
            elif name == "serving_guardrail_blocks_total":
                summary["guardrail_blocks"] += val
            elif name == "pixelrag_llm_request_duration_seconds_sum":
                duration_sum += val
            elif name == "pixelrag_llm_request_duration_seconds_count":
                duration_count += val
            elif name == "pixelrag_llm_ttft_seconds_sum":
                ttft_sum += val
            elif name == "pixelrag_llm_ttft_seconds_count":
                ttft_count += val

    if duration_count > 0:
        summary["avg_latency_ms"] = round((duration_sum / duration_count) * 1000.0, 1)
    if ttft_count > 0:
        summary["avg_ttft_ms"] = round((ttft_sum / ttft_count) * 1000.0, 1)

    total_cache = summary["cache_hits"] + summary["cache_misses"]
    summary["cache_hit_rate"] = round((summary["cache_hits"] / total_cache) * 100.0, 1) if total_cache > 0 else 0.0
    return summary

