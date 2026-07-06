## DeskMy Plugin Installed!

### Prerequisites

You need the following from your DeskMy admin:

1. **API Token (JWT)** — shown automatically in the DeskMy UI after creating a CustomAgent with `agent_type='hermes'`. The same token is used for REST API, WebSocket, and webhook endpoints.

2. **Your User ID** — an integer, shown alongside the token in the DeskMy agent creation panel.

> **Note**: The backend URL (`api.deskmy.com`) and WebSocket URL are hardcoded in the plugin — no need to configure them.

### Configuration

Run the interactive setup:

```bash
hermes gateway setup
```

Select **DeskMy** and enter your credentials when prompted.

Or set them manually in `~/.hermes/.env`:

```bash
DESKMY_API_TOKEN=eyJhbGci...
DESKMY_USER_ID=1
DESKMY_COMPANY_ID=456
DESKMY_AGENT_ID=hermes-deskmy
DESKMY_HOME_CHANNEL=123
```

### Start the Gateway

```bash
hermes gateway restart
```

### Verify

Check the gateway logs to confirm DeskMy connected:

```bash
hermes gateway logs
```

You should see: `DeskMy: connected to https://api.deskmy.com`

### How It Works

- **Receiving messages**: The plugin connects to DeskMy's WebSocket server and listens for `chat_message` events on your user channel. When a user sends a message in a chat your bot user is part of, it's forwarded to the Hermes agent.
- **Sending messages**: The agent's responses are sent via DeskMy's dedicated Hermes webhook endpoint (`POST /webhook/hermes/`), which supports message deduplication via `agent_message_id`.
- **Cron / notifications**: Scheduled messages are delivered via the webhook endpoint to your configured home channel.
- **Token refresh**: When the JWT token expires (10-day lifetime), the plugin automatically calls `POST /webhook/hermes/refresh/` with the old token to get a fresh one — no manual intervention needed.

### Troubleshooting

- **"token validation failed"**: Your JWT token has expired (10-day lifetime). The plugin automatically refreshes it by calling `POST /webhook/hermes/refresh/` with the old token — no manual intervention needed. If refresh also fails, create a new Hermes agent in deskmy to get a new token.
- **"WebSocket connection failed"**: The plugin will fall back to REST polling if WebSocket fails. Set `DESKMY_USE_POLLING=true` to skip WebSocket entirely.
- **"thread not found"**: The chat ID you're sending to doesn't exist or your token's company doesn't match.
- **No messages received**: Ensure your bot user is a member of the chats you want it to listen to. DeskMy only delivers messages for chats the user is in.
- **Echo loops**: The plugin filters out messages sent by its own agent ID. If you see loops, verify `DESKMY_AGENT_ID` is set correctly.
