"""Prometheus metrics and structured JSON logging for BigHouse Chat."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import sys
from typing import Any

from prometheus_client import Counter, Histogram

CHAT_REQUESTS = Counter(
    "serving_chat_requests_total",
    "Total chat requests handled by BigHouse Chat.",
    ["mode", "model", "status"],
)
CHAT_TTFT = Histogram(
    "serving_chat_ttft_seconds",
    "Time from request start to first visible reply text.",
    ["mode"],
    buckets=(0.5, 1, 2, 3, 5, 8, 12, 20, 35, 60),
)
OUTPUT_TOKENS = Counter(
    "serving_output_tokens_total",
    "Total Gemini output tokens reported.",
    ["model"],
)
TOOL_CALLS = Counter(
    "serving_tool_calls_total",
    "Total tool invocations by tool name and status.",
    ["tool", "status"],
)
TOOL_DURATION = Histogram(
    "serving_tool_duration_seconds",
    "Duration of individual tool calls in seconds.",
    ["tool"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20),
)
CACHE_EVENTS = Counter(
    "serving_cache_events_total",
    "Metadata cache hit/miss counts.",
    ["key_prefix", "result"],
)

_EVENT_LOGGER = logging.getLogger("bighouse.serving")


def configure_json_logging() -> None:
    if _EVENT_LOGGER.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    _EVENT_LOGGER.addHandler(handler)
    _EVENT_LOGGER.setLevel(logging.INFO)
    _EVENT_LOGGER.propagate = False


def log_event(event: str, **fields: Any) -> None:
    """Emit one-line structured JSON log to stdout for Filebeat -> Elasticsearch."""
    configure_json_logging()
    payload = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "service": "serving-chat",
        "event": event,
        **fields,
    }
    _EVENT_LOGGER.info(json.dumps(payload, ensure_ascii=False, default=str))
