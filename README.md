# Fluxer Presence Reader

Small Go tool using [`fluxer-go`](https://github.com/invaliduser231/fluxer-go) that connects to Fluxer and prints the presence of a single guild member.

## Setup

1. Copy env template and fill values:

```bash
cp .env.example .env
# set FLUXER_TOKEN, GUILD_ID, and USER_ID in .env
```

2. Run:

```bash
go run .
```

## Output

Prints one JSON line:

```json
{"user_id":"...","username":"...","status":"online|idle|dnd|offline/unknown"}
```
