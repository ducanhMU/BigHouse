import hashlib
import json
import math
from typing import Any, Callable, Generator, Optional

from google import genai
from google.genai import types

from .config import settings
from .logging_setup import logger
from .metrics import GEMINI_API_CALLS_TOTAL


class GeminiService:
    """Wrapper over google-genai SDK for multimodal vision indexing, embeddings, tool-calling, and streaming."""

    def __init__(self) -> None:
        self._client: Optional[genai.Client] = None

    @property
    def client(self) -> Optional[genai.Client]:
        if self._client is None and settings.gemini_api_key:
            self._client = genai.Client(api_key=settings.gemini_api_key)
        return self._client

    def embed_text(self, text: str) -> list[float]:
        """Generate 768-dim embedding via gemini-embedding-001 with deterministic fallback."""
        clean_text = (text or "").strip()[:8000]
        if not clean_text:
            return [0.0] * settings.embedding_dim

        if self.client is not None:
            try:
                resp = self.client.models.embed_content(
                    model=settings.gemini_embed_model,
                    contents=clean_text,
                    config=types.EmbedContentConfig(output_dimensionality=settings.embedding_dim),
                )
                GEMINI_API_CALLS_TOTAL.labels(operation="embed", status="ok").inc()
                return list(resp.embeddings[0].values)
            except Exception as exc:
                GEMINI_API_CALLS_TOTAL.labels(operation="embed", status="error").inc()
                logger.warning("gemini_embed_fallback", error=str(exc))

        return self._deterministic_fallback_embedding(clean_text, settings.embedding_dim)

    def analyze_image_for_rag(self, image_bytes: bytes, mime_type: str, filename: str) -> dict[str, Any]:
        """Use Gemini multimodal vision to extract caption, OCR text, and quadrant notes for Pixel RAG."""
        prompt = (
            "You are a precision multimodal visual document indexer for Pixel RAG. "
            "Analyze this image carefully and return ONLY valid JSON with these keys:\n"
            '- "caption": concise 2-3 sentence description of the visual content, layout, charts, diagrams, or objects.\n'
            '- "ocr_text": verbatim readable text, labels, numbers, table values, or code visible in the image.\n'
            '- "visual_elements": list of up to 8 key visual entities/components.\n'
            '- "quadrants": object with keys "top_left", "top_right", "bottom_left", "bottom_right" '
            "briefly describing what appears in each quadrant of the image.\n"
        )

        if self.client is not None:
            try:
                resp = self.client.models.generate_content(
                    model=settings.gemini_chat_model,
                    contents=[
                        types.Part.from_bytes(data=image_bytes, mime_type=mime_type),
                        prompt,
                    ],
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        temperature=0.1,
                    ),
                )
                GEMINI_API_CALLS_TOTAL.labels(operation="vision_index", status="ok").inc()
                parsed = json.loads(resp.text or "{}")
                if isinstance(parsed, dict):
                    return {
                        "caption": str(parsed.get("caption", "")),
                        "ocr_text": str(parsed.get("ocr_text", "")),
                        "visual_elements": parsed.get("visual_elements", []),
                        "quadrants": parsed.get("quadrants", {}),
                    }
            except Exception as exc:
                GEMINI_API_CALLS_TOTAL.labels(operation="vision_index", status="error").inc()
                logger.warning("gemini_vision_index_fallback", filename=filename, error=str(exc))

        return {
            "caption": f"Visual image asset '{filename}' indexed at pixel level.",
            "ocr_text": "",
            "visual_elements": [filename],
            "quadrants": {},
        }

    def run_tool_planning(
        self,
        model: str,
        system_instruction: str,
        user_prompt: str,
        tool_declarations: list[dict[str, Any]],
        tool_executor: Callable[[str, dict[str, Any]], dict[str, Any]],
        max_rounds: int = 4,
    ) -> list[dict[str, Any]]:
        """Execute multi-step Gemini function calling loop and return executed tool traces."""
        if self.client is None or not tool_declarations:
            return []

        func_decls = [
            types.FunctionDeclaration(
                name=td["name"],
                description=td["description"],
                parameters=td["parameters"],
            )
            for td in tool_declarations
        ]
        tool_cfg = types.Tool(function_declarations=func_decls)

        contents: list[Any] = [types.Content(role="user", parts=[types.Part.from_text(text=user_prompt)])]
        traces: list[dict[str, Any]] = []

        for _round in range(max_rounds):
            try:
                resp = self.client.models.generate_content(
                    model=model,
                    contents=contents,
                    config=types.GenerateContentConfig(
                        system_instruction=system_instruction,
                        tools=[tool_cfg],
                        temperature=0.1,
                    ),
                )
                GEMINI_API_CALLS_TOTAL.labels(operation="tool_plan", status="ok").inc()
            except Exception as exc:
                GEMINI_API_CALLS_TOTAL.labels(operation="tool_plan", status="error").inc()
                logger.warning("gemini_tool_plan_failed", model=model, error=str(exc))
                break

            candidate = resp.candidates[0] if getattr(resp, "candidates", None) else None
            if not candidate or not getattr(candidate, "content", None):
                break

            parts = candidate.content.parts or []
            fn_calls = [p.function_call for p in parts if getattr(p, "function_call", None)]
            if not fn_calls:
                break

            contents.append(candidate.content)
            response_parts: list[types.Part] = []
            for fc in fn_calls:
                name = fc.name
                args = dict(fc.args or {})
                result = tool_executor(name, args)
                traces.append({"tool": name, "args": args, "result": result})
                response_parts.append(
                    types.Part.from_function_response(
                        name=name,
                        response={"result": result},
                    )
                )
            contents.append(types.Content(role="user", parts=response_parts))

        return traces

    def stream_chat(
        self,
        model: str,
        system_instruction: str,
        user_prompt: str,
        history: list[dict[str, str]],
        image_parts: list[tuple[bytes, str, str]],
        temperature: float = 0.3,
    ) -> Generator[dict[str, Any], None, None]:
        """Stream text chunks from Gemini VLM along with token usage metadata."""
        if self.client is None:
            yield {
                "type": "text",
                "text": (
                    "**GEMINI_API_KEY chưa được cấu hình** trong `.env`.\n\n"
                    "Nếu bạn vừa gọi agent/tool nội bộ, kết quả dữ liệu trực tiếp từ hạ tầng "
                    "(OpenMetadata / Superset / Trino / Prometheus / Elasticsearch / Airflow / PixelRAG) "
                    "vẫn hiển thị ở phần **Agent Tool Traces** & **Citations**."
                ),
            }
            yield {"type": "usage", "prompt_tokens": 0, "completion_tokens": 0}
            return

        contents: list[Any] = []
        for turn in history[-8:]:
            role = "user" if turn.get("role") == "user" else "model"
            text = turn.get("content", "")
            if text:
                contents.append(types.Content(role=role, parts=[types.Part.from_text(text=text)]))

        user_parts: list[Any] = []
        for img_bytes, mime, label in image_parts:
            user_parts.append(types.Part.from_text(text=f"[Visual Reference: {label}]"))
            user_parts.append(types.Part.from_bytes(data=img_bytes, mime_type=mime))
        user_parts.append(types.Part.from_text(text=user_prompt))
        contents.append(types.Content(role="user", parts=user_parts))

        prompt_tokens = 0
        completion_tokens = 0
        candidate_models = [model] + [
            fb for fb in ("gemini-3.5-flash-lite", "gemini-4-hydrogen") if fb != model
        ]

        last_error: Optional[Exception] = None
        for attempt_idx, active_model in enumerate(candidate_models):
            emitted_any_text = False
            try:
                stream = self.client.models.generate_content_stream(
                    model=active_model,
                    contents=contents,
                    config=types.GenerateContentConfig(
                        system_instruction=system_instruction,
                        temperature=temperature,
                    ),
                )
                for chunk in stream:
                    if getattr(chunk, "usage_metadata", None):
                        prompt_tokens = getattr(chunk.usage_metadata, "prompt_token_count", prompt_tokens) or prompt_tokens
                        completion_tokens = (
                            getattr(chunk.usage_metadata, "candidates_token_count", completion_tokens) or completion_tokens
                        )
                    text = getattr(chunk, "text", None)
                    if text:
                        emitted_any_text = True
                        yield {"type": "text", "text": text}
                GEMINI_API_CALLS_TOTAL.labels(
                    operation="generate",
                    status="fallback_ok" if attempt_idx > 0 else "ok",
                ).inc()
                yield {
                    "type": "usage",
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                }
                return
            except Exception as exc:
                last_error = exc
                GEMINI_API_CALLS_TOTAL.labels(operation="generate", status="error").inc()
                logger.warning("gemini_stream_attempt_failed", model=active_model, attempt=attempt_idx + 1, error=str(exc))
                if emitted_any_text:
                    break

        logger.error("gemini_stream_failed", model=model, error=str(last_error))
        yield {"type": "error", "error": str(last_error)}

    @staticmethod
    def _deterministic_fallback_embedding(text: str, dim: int) -> list[float]:
        vec = [0.0] * dim
        tokens = text.lower().split()
        for idx, tok in enumerate(tokens[:512]):
            digest = hashlib.sha256(tok.encode("utf-8")).digest()
            slot = int.from_bytes(digest[:4], "little") % dim
            sign = 1.0 if digest[4] % 2 == 0 else -1.0
            vec[slot] += sign * (1.0 / (1.0 + 0.01 * idx))
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]


gemini_service = GeminiService()

