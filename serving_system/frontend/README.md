# BigHouse frontend

A static chat interface with a bundled Markdown renderer for the serving system, inspired by the referenced AI Chat V2 layout. It works on desktop and mobile and keeps conversation history and the configured endpoint in the browser's local storage.

## Run locally

From the repository root, with Python 3.11 or later and `GEMINI_API_KEY` set in the ignored `.env`:

```bash
uv venv .venv
uv pip install --python .venv/bin/python -r serving_system/chat/requirements.txt
.venv/bin/python -m uvicorn serving_system.chat.app:app --env-file .env --host 127.0.0.1 --port 8501
```

Open <http://127.0.0.1:8501>. The UI detects the built-in Gemini backend and streams replies. This mode answers general questions without accessing Olist, Trino, or pgvector. The model picker offers **BigHouse 3.1 Flash Lite** (`gemini-3.1-flash-lite`) and **BigHouse 3.5 Flash Lite** (`gemini-3.5-flash-lite`). Set `GEMINI_CHAT_MODEL` in `.env` to try a different Gemini text generation model, then restart. The browser does not receive the API key. The model picker shows **BigHouse Luna-6** and **BigHouse Terra 6.1** as unavailable until an OpenAI backend is implemented.

To test the API directly:

```bash
curl -sS http://127.0.0.1:8501/api/chat \
  -H 'Content-Type: application/json' \
  -d '{"messages":[{"role":"user","content":"Explain pgvector in one sentence."}]}'
```

Pass `"model":"gemini-3.5-flash-lite"` alongside `messages` to choose 3.5 Flash Lite. Omit `model` to use the server default.

Interactive API docs are at <http://127.0.0.1:8501/docs>. To stream a reply in a client, send `Accept: application/x-ndjson` and read the `delta` lines until `done` or `error`. The status endpoint at `/api/chat/status` reports configuration without calling Gemini.

Each BigHouse reply shows its output token count and time to first token (TTFT). TTFT measures the time from the server's Gemini request to the first visible text. Output tokens come from Gemini's response candidate count, which is separate from prompt and thinking tokens. The JSON response and the final stream event include these numbers in `metrics.output_tokens` and `metrics.ttft_ms`. The first visible stream delta also carries `metrics.ttft_ms`. If the provider omits a value, the UI leaves that value out.

For a static preview with a custom backend, run `python3 -m http.server 8080 --directory serving_system/frontend` and enter the endpoint in **Connection settings**. Clear that setting to return to the built-in backend when it is available.

## Backend contract

The configured HTTP(S) endpoint receives a JSON `POST` with the current conversation:

```json
{"messages":[{"role":"user","content":"What is in the gold layer?"}]}
```

It must return a successful JSON response with a nonempty `reply` string:

```json
{"reply":"Here is what I found..."}
```

Roles are `user` and `assistant`; previous messages are included in order. For a different origin, the backend must allow the frontend origin and the `Content-Type` header through CORS. An endpoint shown as configured has not been checked for availability. Failed requests restore the draft. The frontend does not provide authentication; add an appropriate authenticated backend and access controls before deploying for shared use. Do not put API keys or credentials in the endpoint URL or send data to an unapproved service.

Conversation history is browser-local, not stored in PostgreSQL or synchronized between devices. Deleting a conversation removes it from this browser's local storage.

## Run as a Lakehouse Compose service

After the change has been merged and the shared checkout updated, the service is available in the `serving` profile. The team must enable `serving` in the shared `COMPOSE_PROFILES` before using the approved `lh deploy serving` workflow; coordinate this shared configuration change with the infrastructure owner. It binds port `8501` to `${BIND_IP}` (default `127.0.0.1`) and serves static files; it does not start an AI backend. When the VM binds to loopback, use the team's SSH tunnel workflow to forward port 8501 to your machine.

## Icons

The BigHouse mark was created with built-in ImageGen. The model picker uses the [Google Gemini sparkle](https://commons.wikimedia.org/wiki/File:Google_Gemini_icon_2025.svg) and the [OpenAI Blossom](https://openai.com/brand/) as provider identifiers.

ImageGen prompt:

> Use case: logo-brand. Asset type: square BigHouse AI chat app icon, for a sidebar and favicon. Create one original simple geometric house silhouette built from three interlocking violet architectural layers with a small luminous lavender doorway, a subtle reference to a data lakehouse. Flat, crisp, strong readable silhouette at 24 px, vivid indigo-violet and lavender compatible with light and dark UI. Center the mark, occupying about 80% of a square canvas. True transparent background and transparent negative space, no square backing, no gradients outside the mark, no shadows, no text, no watermark.
