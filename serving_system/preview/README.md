# BigHouse team preview

This Compose project runs the chat UI and Gemini API separately from the lakehouse stack. It uses a distinct project and publishes the gateway's local port only on VM loopback. All routes, including the chat API, require individual HTTP Basic credentials. The app does not receive those credentials and has no lakehouse connection.

Set `BIGHOUSE_PREVIEW_SECRETS_DIR` to a private directory outside the Git checkout. Provide `gemini.env` with `GEMINI_API_KEY` and `htpasswd` with one crypt SHA-512 or bcrypt hash per teammate. Give the gateway read access to the hash file. Keep the secret directory accessible only to the deployment owner.

## Fixed VM endpoint with Tailscale

On the VM, start the dedicated Tailscale node and use its sign-in link to join the team's tailnet. This project stores the node identity and routing configuration in a dedicated Docker volume. It uses userspace networking and does not accept tailnet routes or change the VM's DNS settings.

```bash
docker compose -f serving_system/preview/compose.tailscale.yml up -d
docker compose -f serving_system/preview/compose.tailscale.yml logs tailscale
```

Start the BigHouse gateway separately with its private credentials, using `docker compose -f serving_system/preview/compose.yml up -d --build gateway` after setting `BIGHOUSE_PREVIEW_SECRETS_DIR`. Verify the gateway requires a login for both `/` and `/api/chat` on `127.0.0.1:18501` before enabling a public route.

For a browser link that works outside the tailnet, enable Funnel for this node in the team's Tailscale policy and run:

```bash
docker compose -f serving_system/preview/compose.tailscale.yml exec tailscale tailscale funnel --bg 18501
```

Use the HTTPS URL reported by `tailscale funnel status`. Teammates can open the link without Tailscale and sign in with their BigHouse accounts. For access limited to the tailnet, use `tailscale serve --bg 18501` instead. Keep the state volume across restarts and manage the node's key expiry in the Tailscale admin console. Use either Funnel or Serve on port 443 for this node.

## Fixed VM endpoint with ngrok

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
