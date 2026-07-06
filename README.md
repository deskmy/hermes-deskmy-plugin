# Hermes DeskMy Platform Plugin

A [Hermes Agent](https://github.com/hermes-agent) platform adapter plugin for [DeskMy](https://deskmy.com).

This plugin enables full bidirectional communication between Hermes agents and DeskMy chats — real-time message receiving via WebSocket, proactive message delivery via webhook endpoints, JWT authentication with auto-refresh, and cron job support.

---

## Table of Contents

- [Features](#features)
- [How It Works](#how-it-works)
- [Installation](#installation)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Environment Variables](#environment-variables)
- [Architecture](#architecture)
- [Plugin Structure](#plugin-structure)
- [Self-Hosting](#self-hosting)
- [Troubleshooting](#troubleshooting)
- [DeskMy-Side Setup](#deskmy-side-setup)
- [License](#license)

---

## Features

- **Real-time message receiving** via DeskMy WebSocket (with REST polling fallback)
- **Message sending** via DeskMy's dedicated Hermes webhook endpoints
- **JWT authentication** with automatic token refresh (10-day access tokens, 20-day refresh tokens)
- **Message deduplication** via `agent_message_id` (idempotent delivery — safe to retry)
- **Thread creation** for proactive notifications and alerts (with `error_signature` grouping)
- **Cron delivery** via standalone webhook sender (works without a live gateway)
- **Access control** via allowed user IDs allowlist
- **Attachment context** — files and links are described to the agent as `[Shared file: ...]`
- **Echo loop prevention** — filters out messages sent by the bot itself
- **WebSocket heartbeat** — 15-second ping/pong keeps connection alive
- **Auto-fallback** — if WebSocket fails, automatically switches to REST polling
- **Markdown support** — messages render with markdown in DeskMy's frontend
- **Mentions support** — `@username` mentions are passed through to the agent

---

## How It Works

This plugin operates in **Mode C** (complementary integration):

| Direction | Mechanism | Handled By |
|-----------|-----------|------------|
| **Reactive chat** (user → agent) | DeskMy's `CustomAgent` with `agent_type='hermes'` calls Hermes Gateway API directly | DeskMy backend |
| **Proactive messaging** (agent → user) | Plugin calls `POST /webhook/hermes/` to deliver messages to DeskMy chats | This plugin |
| **Thread creation** (agent → new thread) | Plugin calls `POST /webhook/hermes/create_thread/` to create new chat threads | This plugin |
| **Cron / scheduled delivery** | Plugin's standalone sender calls webhook endpoint without a live gateway | This plugin |
| **Real-time monitoring** (optional) | Plugin connects to DeskMy WebSocket to receive `chat_message` events | This plugin |

This means:
- DeskMy's built-in Hermes integration handles the reactive chat experience (including streaming via LiveKit)
- The plugin adds proactive capabilities that DeskMy can't do on its own: cron jobs, scheduled notifications, alerts, and native Hermes platform registration

---

## Installation

```bash
hermes plugins install your-username/hermes-deskmy-plugin
```

Then configure:

```bash
hermes gateway setup
```

Select **"DeskMy"** and follow the interactive prompts.

Finally, restart the gateway:

```bash
hermes gateway restart
```

---

## Prerequisites

### On the DeskMy side (admin)

1. A DeskMy account with **ADMIN** or **MANAGER** access type
2. A `CustomAgent` configured with `agent_type='hermes'` pointing to your Hermes Gateway URL
3. A Hermes webhook token generated on the DeskMy backend:
   ```bash
   # Inside the DeskMy backend container/venv:
   python generate_hermes_token.py user@example.com
   ```
4. The bot user's DeskMy user ID (integer)

### On the Hermes side

1. Hermes Agent installed and running
2. `aiohttp` Python package (for WebSocket and HTTP client):
   ```bash
   pip install aiohttp
   ```

---

## Configuration

### Interactive Setup (recommended)

```bash
hermes gateway setup
```

Select "DeskMy" and enter:
- DeskMy backend URL (e.g. `https://api.deskmy.com`)
- JWT access token
- Hermes webhook token
- Your user ID

The setup wizard will guide you through all required and optional fields.

### Manual Configuration

Add the following to `~/.hermes/.env`:

```bash
# Required
DESKMY_BACKEND_URL=https://api.deskmy.com
DESKMY_API_TOKEN=eyJhbGci...
DESKMY_USER_ID=1

# Recommended
DESKMY_WEBHOOK_TOKEN=eyJhbGci...
DESKMY_REFRESH_TOKEN=eyJhbGci...

# Optional
DESKMY_WS_URL=wss://api.deskmy.com:9001
DESKMY_COMPANY_ID=456
DESKMY_AGENT_ID=hermes-deskmy
DESKMY_HOME_CHANNEL=123
DESKMY_ALLOWED_USERS=1,2,3
DESKMY_USE_POLLING=false
DESKMY_POLL_INTERVAL=3
```

Then restart:
```bash
hermes gateway restart
```

### Verify

Check the gateway logs:
```bash
hermes gateway logs
```

You should see: `DeskMy: connected to https://api.deskmy.com`

---

## Environment Variables

### Required

| Variable | Description | Example |
|----------|-------------|---------|
| `DESKMY_BACKEND_URL` | DeskMy REST API base URL | `https://api.deskmy.com` |
| `DESKMY_API_TOKEN` | JWT access token for REST API and WebSocket auth | `eyJhbGci...` |
| `DESKMY_USER_ID` | Your DeskMy user ID (integer) for WebSocket connection | `1` |

### Recommended

| Variable | Description | Example |
|----------|-------------|---------|
| `DESKMY_WEBHOOK_TOKEN` | Hermes webhook JWT token (for sending messages via webhook) | `eyJhbGci...` |
| `DESKMY_REFRESH_TOKEN` | JWT refresh token (auto-renews when access token expires after 10 days) | `eyJhbGci...` |

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `DESKMY_WS_URL` | (auto-derived from backend URL) | WebSocket URL (e.g. `wss://api.deskmy.com:9001`) |
| `DESKMY_COMPANY_ID` | — | Company ID for WebSocket connection |
| `DESKMY_AGENT_ID` | `hermes-deskmy` | Agent UUID used as `sent_by_agent` for message attribution |
| `DESKMY_HOME_CHANNEL` | — | Default chat/thread ID for cron/notification delivery |
| `DESKMY_ALLOWED_USERS` | — | Comma-separated user IDs allowed to talk to the bot (empty = all) |
| `DESKMY_USE_POLLING` | `false` | Force REST polling instead of WebSocket (`true`/`1`/`yes`) |
| `DESKMY_POLL_INTERVAL` | `3` | Polling interval in seconds (when using REST polling) |

### Token Reference

| Token Type | How to Obtain | Lifetime | Used For |
|------------|---------------|----------|----------|
| JWT Access Token | `POST /auth/token/` with username + password | 10 days | REST API + WebSocket auth |
| JWT Refresh Token | Returned alongside access token | 20 days | Auto-renew access token |
| Hermes Webhook Token | `python generate_hermes_token.py` on DeskMy backend | No expiration | Webhook endpoints (`/webhook/hermes/`) |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  DeskMy                                                         │
│                                                                 │
│  ┌──────────────┐     ┌──────────────────┐                     │
│  │  Frontend    │◄───►│  WebSocket Server │◄──────┐             │
│  │  (React)     │     │  (uWebSockets.js) │       │             │
│  └──────────────┘     └──────────────────┘       │             │
│         │                      ▲                  │             │
│         │                      │                  │             │
│         ▼                      │                  │             │
│  ┌──────────────┐     ┌────────┴─────────┐       │             │
│  │  DeskMy      │────►│  AMQP (RabbitMQ)  │───────┘             │
│  │  Backend     │     └──────────────────┘                     │
│  │  (Django)    │                                              │
│  │              │     ┌──────────────────┐                     │
│  │  CustomAgent │────►│  Hermes Gateway  │                     │
│  │  (hermes)    │     │  API (SSE)       │                     │
│  └──────────────┘     └────────┬─────────┘                     │
│         │                      │                               │
│         │              ┌───────┴────────┐                      │
│         │              │  Hermes Agent   │                      │
│         │              │  + This Plugin  │                      │
│         │              └───────┬────────┘                      │
│         │                      │                               │
│         │     POST /webhook/hermes/ ◄──────────────────┘       │
│         │     POST /webhook/hermes/create_thread/               │
│         └──────────────────────────────────────────────────────►│
└─────────────────────────────────────────────────────────────────┘

Reactive flow (user → agent):
  User sends message → DeskMy backend → CustomAgent → Hermes Gateway (SSE)
  → Response streamed back → LiveKit data packet → Frontend

Proactive flow (agent → user):
  Hermes agent generates message → Plugin calls POST /webhook/hermes/
  → DeskMy creates ChatMessage → AMQP → WebSocket → Frontend

Cron flow (scheduled delivery):
  Hermes cron job triggers → Standalone sender calls POST /webhook/hermes/
  → DeskMy creates ChatMessage → AMQP → WebSocket → Frontend
```

---

## Plugin Structure

```
hermes-deskmy-plugin/
├── plugin.yaml          # Plugin manifest (metadata, env var declarations)
├── __init__.py          # Entry point — exports register(ctx)
├── adapter.py           # DeskMyAdapter implementation (~600 lines)
├── after-install.md     # Post-install setup guide (shown to user)
├── README.md            # This file
└── .gitignore           # Prevents accidental secret commits
```

### Key Components in `adapter.py`

| Component | Purpose |
|-----------|---------|
| `DeskMyAdapter` | Main adapter class extending `BasePlatformAdapter` |
| `_ws_receive_loop()` | WebSocket message listener with event dispatching |
| `_ws_heartbeat_loop()` | 15-second ping/pong to keep WebSocket alive |
| `_poll_loop()` | REST polling fallback (fetches new messages every N seconds) |
| `_process_incoming_message()` | Parses DeskMy messages, dedup, auth check, forwards to agent |
| `_send_via_webhook()` | Sends messages via `POST /webhook/hermes/` (preferred) |
| `_send_via_rest()` | Sends messages via `POST /chats/messages/` (fallback) |
| `_verify_token()` | Validates JWT access token on connect |
| `_refresh_jwt_token()` | Auto-renews expired access tokens using refresh token |
| `create_thread()` | Creates new DeskMy threads via webhook |
| `_standalone_send()` | Cron delivery without a live gateway adapter |
| `interactive_setup()` | `hermes gateway setup` wizard for DeskMy |
| `register(ctx)` | Plugin entry point — registers platform with Hermes |

---

## Self-Hosting

DeskMy can be self-hosted. All URLs are configurable via environment variables:

- `DESKMY_BACKEND_URL` — point to your DeskMy backend instance
- `DESKMY_WS_URL` — point to your WebSocket server (default port 9001)

If `DESKMY_WS_URL` is not set, the plugin auto-derives it from `DESKMY_BACKEND_URL`:
- `https://api.example.com` → `wss://api.example.com:9001`
- `http://localhost:8000` → `ws://localhost:9001`

---

## Troubleshooting

### "token validation failed"

Your JWT access token has expired (10-day lifetime). Solutions:
- Re-obtain via `POST /auth/token/` with username + password
- Or configure `DESKMY_REFRESH_TOKEN` for automatic renewal

### "WebSocket connection failed"

- Verify `DESKMY_WS_URL` is correct (default port 9001)
- Check that the WebSocket server is running
- The plugin will automatically fall back to REST polling if WebSocket fails
- Set `DESKMY_USE_POLLING=true` to skip WebSocket entirely

### "thread not found"

The chat ID you're sending to doesn't exist or your webhook token's company doesn't match. Verify:
- The `thread_id` / `chat_id` is a valid integer
- The webhook token was generated for the same company as the chat

### No messages received

- Ensure the bot user is a member of the chats you want it to listen to
- DeskMy only delivers WebSocket events for chats the authenticated user is in
- Add the bot user to chats via DeskMy's UI or `PATCH /chats/<id>/` with the bot user in the `users` list

### Echo loops (bot responding to itself)

- The plugin filters messages where `sent_by_agent == DESKMY_AGENT_ID` or `sent_by == DESKMY_USER_ID`
- If you see loops, verify `DESKMY_AGENT_ID` is set to a unique value (default: `hermes-deskmy`)

### "DeskMy standalone send: no chat_id and no home channel"

- Set `DESKMY_HOME_CHANNEL` to a valid chat ID for cron delivery
- Or pass a `chat_id` explicitly when calling the standalone sender

---

## DeskMy-Side Setup

For the plugin to work, the DeskMy admin needs to:

1. **Create a CustomAgent** with `agent_type='hermes'`:
   - Set `custom_endpoint` to the Hermes Gateway URL
   - Set `metadata.api_key` to the Hermes API key
   - Set `description` to the agent's persona (becomes system prompt)

2. **Generate a Hermes webhook token**:
   ```bash
   python generate_hermes_token.py bot-user@example.com
   ```

3. **Add the bot user to relevant chats** where proactive messaging should work

4. **Provide the following to the Hermes user**:
   - Webhook token
   - Bot user ID (integer)
   - Company ID

See `deskmy-implementation-spec.md` for detailed DeskMy-side implementation instructions.

---

## License

MIT
