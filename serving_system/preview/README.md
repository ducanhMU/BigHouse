# BigHouse team preview

This Compose project runs the chat UI and Gemini API separately from the lakehouse stack. It uses a distinct project and publishes the gateway's local port only on VM loopback. All routes, including the chat API, require individual HTTP Basic credentials. The app does not receive those credentials and has no lakehouse connection.

Set `BIGHOUSE_PREVIEW_SECRETS_DIR` to a private directory outside the Git checkout. Provide `gemini.env` with `GEMINI_API_KEY` and `htpasswd` with one crypt SHA-512 or bcrypt hash per teammate. Give the gateway read access to the hash file. Keep the secret directory accessible only to the deployment owner.

## Fixed VM endpoint

On the VM, put `NGROK_AUTHTOKEN` in `ngrok.env` inside the same private directory and set the file mode to `0600`. Use a dedicated agent credential from the team's ngrok account. The account's assigned development domain stays the same across tunnel restarts. Traffic inspection in the agent is disabled.

Run the following from the VM checkout. Verify the gateway returns `401` without credentials and serves the chat with a team login before starting the stable tunnel.

```bash
export BIGHOUSE_PREVIEW_SECRETS_DIR="$HOME/.bighouse-preview"
docker compose -f serving_system/preview/compose.yml up -d --build gateway
docker compose -f serving_system/preview/compose.yml -f serving_system/preview/compose.stable.yml up -d stable-tunnel
docker compose -f serving_system/preview/compose.yml -f serving_system/preview/compose.stable.yml logs stable-tunnel
```

Use the HTTPS URL from the logs to open chat. Send authenticated JSON `POST` requests to `/api/chat` on the same host. If ngrok shows a one-time browser notice, continue to the site. API clients can send the `ngrok-skip-browser-warning` header. Docker's restart policy brings the three containers back when Docker starts on the VM. To stop the fixed endpoint, use `stop stable-tunnel` with both Compose files.

## Temporary Quick Tunnel

From the repository root, start the private gateway and verify that `http://127.0.0.1:18501/` and `/api/chat` reject unauthenticated requests before starting the tunnel:

```bash
docker compose -f serving_system/preview/compose.yml up -d --build gateway
docker compose -f serving_system/preview/compose.yml --profile public up -d tunnel
docker compose -f serving_system/preview/compose.yml logs tunnel
```

The tunnel logs show the public HTTPS origin. Users can sign in there or send an authenticated JSON `POST` to `/api/chat`. Distribute credentials privately. Cloudflare Quick Tunnels are intended for testing. Their address may change after a restart. Check the logs again if the previous URL stops working.

To stop the preview and its public endpoint:

```bash
docker compose -f serving_system/preview/compose.yml --profile public down
```
