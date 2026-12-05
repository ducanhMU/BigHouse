# BigHouse team preview

This Compose project runs the chat UI and Gemini API separately from the lakehouse stack. It uses a distinct project and publishes the gateway's local port only on VM loopback. All routes, including the chat API, require individual HTTP Basic credentials. The app does not receive those credentials and has no lakehouse connection.

Set `BIGHOUSE_PREVIEW_SECRETS_DIR` to a private directory outside the Git checkout. Provide `gemini.env` with `GEMINI_API_KEY` and `htpasswd` with one crypt SHA-512 or bcrypt hash per teammate. Give the gateway read access to the hash file. Keep the secret directory accessible only to the deployment owner.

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
