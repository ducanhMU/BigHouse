"""Serve the BigHouse chat UI and proxy text generation to Gemini."""

import asyncio
import json
import logging
import os
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager
from pathlib import Path
from time import perf_counter
from typing import Literal, TypedDict

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from google import genai
from google.genai import errors, types
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

DEFAULT_MODEL = "gemini-3.1-flash-lite"
MODEL_DISPLAY_NAMES = {
    DEFAULT_MODEL: "BigHouse 3.1 Flash Lite",
    "gemini-3.5-flash-lite": "BigHouse 3.5 Flash Lite",
}
STREAM_TYPE = "application/x-ndjson"
FRONTEND = Path(__file__).resolve().parents[1] / "frontend"
LOGGER = logging.getLogger(__name__)
GENERATION_CONFIG = types.GenerateContentConfig(
    system_instruction=(
        "You are BigHouse, a general assistant for AI engineering, SQL, and data projects. "
        "This chat has no connected project data or tools. When asked about actual datasets, "
        "records, recommendations, or server state, explain that limitation and offer general guidance. "
        "Reply in the user's language."
    ),
    max_output_tokens=4096,
)


class ReplyMetrics(TypedDict, total=False):
    ttft_ms: int
    output_tokens: int


class ReplyEvent(TypedDict, total=False):
    delta: str
    done: bool
    metrics: ReplyMetrics


class Message(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    role: Literal["user", "assistant"]
    content: str = Field(min_length=1, max_length=24000)


class ChatRequest(BaseModel):
    messages: list[Message] = Field(min_length=1, max_length=41)
    model: str | None = Field(default=None, min_length=1, max_length=128)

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


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.model = os.environ.get("GEMINI_CHAT_MODEL", "").strip() or DEFAULT_MODEL
    app.state.models = dict(MODEL_DISPLAY_NAMES)
    app.state.models.setdefault(app.state.model, "BigHouse Gemini")
    app.state.gemini = None
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        yield
        return
    async with genai.Client(api_key=api_key, vertexai=False).aio as client:
        app.state.gemini = client
        yield


app = FastAPI(title="BigHouse Chat", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])


@app.get("/api/chat/status")
async def status(request: Request):
    model = request.app.state.model
    models = request.app.state.models
    return {
        "configured": request.app.state.gemini is not None,
        "model": model,
        "display_name": models[model],
        "models": [{"id": model_id, "display_name": label} for model_id, label in models.items()],
        "mode": "chat_only",
    }


async def generate_reply(request: Request, payload: ChatRequest, model: str) -> AsyncIterator[ReplyEvent]:
    contents = [
        types.Content(
            role="model" if message.role == "assistant" else "user",
            parts=[types.Part.from_text(text=message.content)],
        )
        for message in payload.messages
    ]
    metrics: ReplyMetrics = {}
    try:
        async with asyncio.timeout(75):
            started = perf_counter()
            stream = await request.app.state.gemini.models.generate_content_stream(
                model=model,
                contents=contents,
                config=GENERATION_CONFIG,
            )
            async with aclosing(stream):
                async for chunk in stream:
                    usage = chunk.usage_metadata
                    if usage is not None and usage.candidates_token_count is not None:
                        metrics["output_tokens"] = usage.candidates_token_count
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
    except errors.APIError as exc:
        LOGGER.warning("Gemini returned HTTP %s", exc.code)
        if exc.code == 429:
            raise HTTPException(429, "Gemini rate limit or quota reached. Try again later.") from None
        if exc.code in (401, 403):
            raise HTTPException(502, "Gemini rejected the API credentials or model access.") from None
        if exc.code == 400:
            raise HTTPException(502, "Gemini rejected the request. Check the API key and model settings.") from None
        if exc.code == 404:
            raise HTTPException(502, "The configured Gemini model is unavailable.") from None
        raise HTTPException(502, "Gemini could not complete the request. Try again.") from None
    except TimeoutError:
        raise HTTPException(504, "Gemini took too long to respond. Try again.") from None
    except HTTPException:
        raise
    except Exception as exc:
        LOGGER.warning("Gemini request failed: %s", type(exc).__name__)
        raise HTTPException(502, "Could not reach Gemini. Check the server connection and try again.") from None
    yield {"done": True, "metrics": metrics}


@app.post("/api/chat")
async def chat(request: Request, payload: ChatRequest):
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != "application/json":
        raise HTTPException(415, "Send an application/json request.")
    if request.app.state.gemini is None:
        raise HTTPException(503, "Set GEMINI_API_KEY in BigHouse/.env and restart the chat server.")
    model = payload.model or request.app.state.model
    if model not in request.app.state.models:
        raise HTTPException(422, "Choose a model listed by the BigHouse chat status endpoint.")
    if STREAM_TYPE in request.headers.get("accept", "").split(",")[0].strip():
        async def events():
            try:
                async with aclosing(generate_reply(request, payload, model)) as reply:
                    async for event in reply:
                        yield json.dumps(event) + "\n"
            except HTTPException as exc:
                yield json.dumps({"error": exc.detail}) + "\n"

        return StreamingResponse(events(), media_type=STREAM_TYPE, headers={"Cache-Control": "no-store"})
    chunks = []
    metrics = {}
    async for event in generate_reply(request, payload, model):
        if "delta" in event:
            chunks.append(event["delta"])
        if event.get("done"):
            metrics = event["metrics"]
    return {"reply": "".join(chunks).strip(), "metrics": metrics}


app.mount("/", StaticFiles(directory=FRONTEND, html=True), name="frontend")
