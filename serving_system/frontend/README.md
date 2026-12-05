# Lakehouse AI frontend

A dependency-free chat interface for the serving system, inspired by the referenced AI Chat V2 layout. It works on desktop and mobile and keeps conversation history and the configured endpoint in the browser's local storage.

## Run locally

From the repository root:

```bash
python3 -m http.server 8080 --directory serving_system/frontend
```

Open <http://localhost:8080>. Choose a suggested prompt or type your own. Use **Connection settings** to configure an AI backend before sending a message. The interface does not contain a model or connect to the lakehouse by itself.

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
