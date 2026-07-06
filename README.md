# Hermes deskmy Platform Plugin

A [Hermes Agent](https://github.com/hermes-agent) platform adapter plugin for [deskmy](https://deskmy.com).

This plugin enables full bidirectional communication between Hermes agents and deskmy chats — real-time message receiving via WebSocket, proactive message delivery via webhook endpoints, JWT authentication with auto-refresh, and cron job support.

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
- [deskmy-Side Setup](#deskmy-side-setup)
- [License](#license)

---

## Features

- **Real-time message receiving** via deskmy WebSocket (with REST polling fallback)
- **Message sending** via deskmy's dedicated Hermes webhook endpoints
- **JWT authentication** with automatic token refresh via `POST /webhook/hermes/refresh/` (10-day tokens, no manual intervention)
- **Single token** — one JWT used for REST API, WebSocket, and webhook endpoints
- **Message deduplication** via `agent_message_id` (idempotent delivery — safe to retry)
- **Thread creation** for proactive notifications and alerts (with `error_signature` grouping)
- **Cron delivery** via standalone webhook sender (works without a live gateway)
- **Access control** via allowed user IDs allowlist
- **Attachment context** — files and links are described to the agent as `[Shared file: ...]`
- **Echo loop prevention** — filters out messages sent by the bot itself
- **WebSocket heartbeat** — 15-second ping/pong keeps connection alive
- **Auto-fallback** — if WebSocket fails, automatically switches to REST polling
- **Markdown support** — messages render with markdown in deskmy's frontend
- **Mentions support** — `@username` mentions are passed through to the agent

---

## How It Works

This plugin operates in **Mode C** (complementary integration):

| Direction | Mechanism | Handled By |
|-----------|-----------|------------|
| **Reactive chat** (user → agent) | deskmy's `CustomAgent` with `agent_type='hermes'` calls Hermes Gateway API directly | deskmy backend |
| **Proactive messaging** (agent → user) | Plugin calls `POST /webhook/hermes/` to deliver messages to deskmy chats | This plugin |
| **Thread creation** (agent → new thread) | Plugin calls `POST /webhook/hermes/create_thread/` to create new chat threads | This plugin |
| **Cron / scheduled delivery** | Plugin's standalone sender calls webhook endpoint without a live gateway | This plugin |
| **Real-time monitoring** (optional) | Plugin connects to deskmy WebSocket to receive `chat_message` events | This plugin |

This means:
- deskmy's built-in Hermes integration handles the reactive chat experience (including streaming via LiveKit)
- The plugin adds proactive capabilities that deskmy can't do on its own: cron jobs, scheduled notifications, alerts, and native Hermes platform registration

---

## Installation

```bash
hermes plugins install your-username/hermes-deskmy-plugin
```

Then configure:

```bash
hermes gateway setup
```

Select **"deskmy"** and follow the interactive prompts.

Finally, restart the gateway:

```bash
hermes gateway restart
```

---

## Prerequisites

### On the deskmy side (admin)

1. A deskmy account with **ADMIN** or **MANAGER** access type
2. A `CustomAgent` configured with `agent_type='hermes'` pointing to your Hermes Gateway URL
3. After creating the agent, deskmy automatically displays an installation panel with:
   - **API token** (JWT) — used for all endpoints (REST, WebSocket, webhook)
   - **User ID** (integer)
   - **Company ID**
4. Hand these credentials to the Hermes user

> The backend URL (`api.deskmy.com`) and WebSocket URL are hardcoded in the plugin — no need to configure or communicate them.

### On the Hermes side

1. Hermes Agent installed and running
2. No extra dependencies required — `aiohttp` is already bundled with Hermes

---

## Configuration

### Interactive Setup (recommended)

```bash
hermes gateway setup
```

Select "deskmy" and enter:
- API token (JWT, from deskmy agent creation panel)
- Your user ID (integer)

The setup wizard will guide you through all required and optional fields.

### Manual Configuration

Add the following to `~/.hermes/.env`:

```bash
# Required
DESKMY_API_TOKEN=eyJhbGci...
DESKMY_USER_ID=1

# Optional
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

You should see: `deskmy: connected to https://api.deskmy.com`

---

## Environment Variables

### Required

| Variable | Description | Example |
|----------|-------------|---------|
| `DESKMY_API_TOKEN` | JWT token for all endpoints (REST API, WebSocket, webhook) — shown in deskmy after agent creation | `eyJhbGci...` |
| `DESKMY_USER_ID` | Your deskmy user ID (integer) for WebSocket connection | `1` |

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `DESKMY_COMPANY_ID` | — | Company ID for WebSocket connection |
| `DESKMY_AGENT_ID` | `hermes-deskmy` | Agent UUID used as `sent_by_agent` for message attribution |
| `DESKMY_HOME_CHANNEL` | — | Default chat/thread ID for cron/notification delivery |
| `DESKMY_ALLOWED_USERS` | — | Comma-separated user IDs allowed to talk to the bot (empty = all) |
| `DESKMY_USE_POLLING` | `false` | Force REST polling instead of WebSocket (`true`/`1`/`yes`) |
| `DESKMY_POLL_INTERVAL` | `3` | Polling interval in seconds (when using REST polling) |

### Token Reference

| Token Type | How to Obtain | Lifetime | Used For |
|------------|---------------|----------|----------|
| API Token (JWT) | Shown in deskmy UI after creating a Hermes agent | 10 days (auto-refresh) | REST API + WebSocket + webhook endpoints |

> **Note**: There is only one token. The same JWT handles all authentication — REST API, WebSocket, and webhook endpoints. When it expires (10-day lifetime), the plugin automatically calls `POST /webhook/hermes/refresh/` with the old token to get a fresh one — no manual intervention needed, no separate refresh token stored.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  deskmy                                                         │
│                                                                 │
│  ┌──────────────┐     ┌──────────────────┐                     │
│  │  Frontend    │◄───►│  WebSocket Server │◄──────┐             │
│  │  (React)     │     │  (uWebSockets.js) │       │             │
│  └──────────────┘     └──────────────────┘       │             │
│         │                      ▲                  │             │
│         │                      │                  │             │
│         ▼                      │                  │             │
│  ┌──────────────┐     ┌────────┴─────────┐       │             │
│  │  deskmy      │────►│  AMQP (RabbitMQ)  │───────┘             │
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
  User sends message → deskmy backend → CustomAgent → Hermes Gateway (SSE)
  → Response streamed back → LiveKit data packet → Frontend

Proactive flow (agent → user):
  Hermes agent generates message → Plugin calls POST /webhook/hermes/
  → deskmy creates ChatMessage → AMQP → WebSocket → Frontend

Cron flow (scheduled delivery):
  Hermes cron job triggers → Standalone sender calls POST /webhook/hermes/
  → deskmy creates ChatMessage → AMQP → WebSocket → Frontend
```

---

## Plugin Structure

```
hermes-deskmy-plugin/
├── plugin.yaml          # Plugin manifest (metadata, env var declarations)
├── __init__.py          # Entry point — exports register(ctx)
├── adapter.py           # deskmyAdapter implementation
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
| `_process_incoming_message()` | Parses deskmy messages, dedup, auth check, forwards to agent |
| `_send_via_webhook()` | Sends messages via `POST /webhook/hermes/` |
| `_verify_token()` | Validates JWT token on connect |
| `_refresh_jwt_token()` | Auto-renews expired JWT token via `POST /webhook/hermes/refresh/` |
| `create_thread()` | Creates new deskmy threads via webhook |
| `_standalone_send()` | Cron delivery without a live gateway adapter |
| `interactive_setup()` | `hermes gateway setup` wizard for deskmy |
| `register(ctx)` | Plugin entry point — registers platform with Hermes |

---

## Self-Hosting

deskmy can be self-hosted. The backend URL and WebSocket URL can be overridden via environment variables if your instance uses a different domain:

- `DESKMY_BACKEND_URL` — point to your deskmy backend instance (default: `https://api.deskmy.com`)
- `DESKMY_WS_URL` — point to your WebSocket server (default: auto-derived from backend URL, port 9001)

If `DESKMY_WS_URL` is not set, the plugin auto-derives it from `DESKMY_BACKEND_URL`:
- `https://api.example.com` → `wss://api.example.com:9001`
- `http://localhost:8000` → `ws://localhost:9001`

---

## Troubleshooting

### "token validation failed"

Your JWT token has expired (10-day lifetime). The token is generated once when the agent is created in deskmy. The plugin handles this automatically:

1. Plugin makes a request to the REST API or WebSocket with the token
2. Gets a 401 (token expired)
3. Calls `POST /webhook/hermes/refresh/` with the old token as a Bearer header
4. Receives a fresh access token back
5. Continues using the new token — no manual intervention needed

If the refresh endpoint also fails, create a new Hermes agent in deskmy to get a new token.

### "WebSocket connection failed"

- The plugin will automatically fall back to REST polling if WebSocket fails
- Set `DESKMY_USE_POLLING=true` to skip WebSocket entirely

### "thread not found"

The chat ID you're sending to doesn't exist or your token's company doesn't match. Verify:
- The `thread_id` / `chat_id` is a valid integer
- The token was generated for the same company as the chat

### No messages received

- Ensure the bot user is a member of the chats you want it to listen to
- deskmy only delivers WebSocket events for chats the authenticated user is in
- Add the bot user to chats via deskmy's UI or `PATCH /chats/<id>/` with the bot user in the `users` list

### Echo loops (bot responding to itself)

- The plugin filters messages where `sent_by_agent == DESKMY_AGENT_ID` or `sent_by == DESKMY_USER_ID`
- If you see loops, verify `DESKMY_AGENT_ID` is set to a unique value (default: `hermes-deskmy`)

### "deskmy standalone send: no chat_id and no home channel"

- Set `DESKMY_HOME_CHANNEL` to a valid chat ID for cron delivery
- Or pass a `chat_id` explicitly when calling the standalone sender

---

## deskmy-Side Setup

For the plugin to work, the deskmy admin needs to:

1. **Create a CustomAgent** with `agent_type='hermes'`:
   - Set `custom_endpoint` to the Hermes Gateway URL
   - Set `metadata.api_key` to the Hermes API key
   - Set `description` to the agent's persona (becomes system prompt)

2. **After creating the agent**, deskmy automatically displays an installation panel showing:
   - API token (JWT)
   - User ID (integer)
   - Company ID

3. **Add the bot user to relevant chats** where proactive messaging should work

4. **Hand the credentials to the Hermes user** — they just need the token, user ID, and company ID

See `deskmy-implementation-spec.md` for detailed deskmy-side implementation instructions.

---

## License

MIT
