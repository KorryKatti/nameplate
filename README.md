<table>
  <tr>
    <td><img src="./icon-jspaint.png" alt="Nameplate icon" width="96" /></td>
    <td><h1>Nameplate</h1></td>
  </tr>
</table>

## Guidelines

1. Join the [Fluxer guild](https://fluxer.gg/eZdknfJv).
2. Access the Nameplate API endpoint for your user ID.
3. You’ll see your presence info in the response.

Example:

```bash
curl https://nameplate.2652589.xyz/v1/users/<your_user_id>
```

Live example: [https://nameplate.2652589.xyz/v1/users/1557438173179551744](https://nameplate.2652589.xyz/v1/users/1557438173179551744)

---

## API

- `GET /health` — health check
- `GET /v1/users/{user_id}` — presence for one user
- `GET /v1/users` — presence for all tracked users
- `GET /v1/stats` — service stats (JSON)
- `GET /metrics` — Prometheus metrics (for Grafana)

Responses use a simple JSON envelope:

```json
{ "success": true, "data": { ... } }
```

```json
{ "success": false, "error": "user not found" }
```

## Notes / limitations

- **404 (`user not found`)** usually means the user is not in the configured Fluxer guild, or Nameplate hasn’t seen them yet.
- Presence is tracked for the configured guild only.
- Updates are near real-time, but can be briefly stale (small cache/refresh delay).
- This is a small single-instance service with in-memory state (state resets on restart).

## Config

Environment variables:

| Variable | Required | Description |
|---|---|---|
| `FLUXER_TOKEN` | yes | Fluxer bot token |
| `GUILD_ID` | yes | Guild to monitor |
| `PORT` | no | HTTP port (default `8080`) |
| `CACHE_REFRESH_SECONDS` | no | Optional periodic presence re-sync interval |

For local dev, copy `.env.example` to `.env`.

```bash
cp .env.example .env
```

## Run

```bash
go run .
```

## Status

Live (v1).
