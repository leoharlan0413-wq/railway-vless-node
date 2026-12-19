# railway-vless-node

Minimal Node web app, deployable on Render (see `render.yaml`) or Railway.

- `GET /` returns `ok`
- `GET /ws` (WebSocket upgrade) speaks VLESS (TCP and UDP commands)
- `GET /sub` returns a base64-encoded subscription with one VLESS link per configured host

Listens on port 8080 (and on `$PORT` too when Railway injects a different one).
The public Railway domain should target port 8080; clients connect on 443 with TLS.

## Environment variables

Set these on every service. Never commit real values to this public repo.

| Variable | Meaning |
| --- | --- |
| `UUID` | VLESS user UUID, identical on both services |
| `US_HOST` | Public domain of the US West (California) service, no scheme |
| `SG_HOST` | Public domain of the Southeast Asia (Singapore) service, no scheme |

Until `US_HOST`/`SG_HOST` are set, `/sub` returns a single link for the host it was
requested through. Once both are set, `/sub` on either service returns both nodes.

Treat the subscription URL as a credential: anyone who has it can use the nodes
and consume the trial credit.
