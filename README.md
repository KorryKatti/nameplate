<table>
  <tr>
    <td><img src="./icon-jspaint.png" alt="Nameplate icon" width="96" /></td>
    <td>
      <h1>Nameplate</h1>
      <p>Expose your Fluxer presence through a simple REST API.</p>
    </td>
  </tr>
</table>

Live: [nameplate.2652589.xyz](https://nameplate.2652589.xyz)

## Get started in < 10 seconds

1. Join the [Fluxer guild](https://fluxer.gg/eZdknfJv).
2. Look up your user ID:
   ```bash
   curl https://nameplate.2652589.xyz/v1/users/<your_user_id>
   ```
3. Use the JSON in your site, app, or profile widget.

Live example: [`/v1/users/1557438173179551744`](https://nameplate.2652589.xyz/v1/users/1557438173179551744)

## API

Nameplate is a small, read-only REST API (no WebSocket). Responses use a simple JSON envelope.

| Endpoint | Description |
|---|---|
| `GET /v1/users/{user_id}` | Presence for one user |
| `GET /v1/users` | Presence for all tracked users |
| `GET /v1/stats` | Service stats (JSON) |
| `GET /metrics` | Prometheus metrics |
| `GET /health` | Health check |

### Example response

`GET /v1/users/1557438173179551744`

```json
{
  "success": true,
  "data": {
    "user_id": "1557438173179551744",
    "guild_id": "1580628572886802432",
    "username": "Folkert#7044",
    "display_name": ".Folkert",
    "status": "dnd",
    "custom_status": {
      "text": "fluxer status as api : nameplate.2652589.xyz",
      "emoji": "👉"
    },
    "updated_at": "2026-12-11T07:58:28.840537689Z"
  }
}
```

Errors use the same envelope:

```json
{
  "success": false,
  "error": "user not found"
}
```

## How it works / notes

- **Fluxer guild presence.** Nameplate tracks presence from a Fluxer guild.
- **Guild-scoped.** Only users in the configured guild are tracked.
- **Near real-time.** Presence updates are pushed by the gateway, but responses can be briefly stale.
- **In-memory state.** State resets on restart (no database).
- **404 means "not found (yet)".** The user is not in the configured guild, or Nameplate hasn't seen them yet.
- **Basic rate limits** apply to `/v1/users` and `/v1/users/{user_id}`.

## Self-host

### Config

| Variable | Required | Description |
|---|---|---|
| `FLUXER_TOKEN` | yes | Fluxer bot token |
| `GUILD_ID` | yes | Guild to monitor |
| `PORT` | no | HTTP port (default `8080`) |
| `CACHE_REFRESH_SECONDS` | no | Optional periodic presence re-sync interval |

For local dev, copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

### Run locally

```bash
go run .
```

### Docker

A `Dockerfile` and `docker-compose.yml` are included:

```bash
docker compose up --build
```

## Status

Live (v1). Small single-instance service.
