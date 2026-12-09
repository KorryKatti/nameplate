# Fluxer Presence Reader Bot

Basic Go bot using [`fluxer-go`](https://github.com/invaliduser231/fluxer-go) that connects to Fluxer, requests guild members/presences, and prints JSON lines.

## Setup

1. Copy env template and fill values:

```bash
cp .env.example .env
# set FLUXER_TOKEN and GUILD_ID in .env
```

2. Run:

```bash
go run .
```

## Output (JSON lines)

- Initial member presence:
  - `{"type":"member_presence","guild_id":"...","user_id":"...","username":"...","display_name":"...","status":"online|idle|dnd|offline/unknown","custom_status":{"text":"...","emoji":"..."}}`
- End of initial dump:
  - `{"type":"initial_dump_complete","guild_id":"...","member_count":N}`
- Live updates (after initial dump):
  - `{"type":"presence_update", ...same presence fields...}`

`custom_status` is omitted when empty.
