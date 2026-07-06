## DeskMy Plugin Installed!

### Prerequisites

You need the following from your DeskMy instance:

1. **JWT Access Token** — obtained via:
   ```bash
   curl -X POST https://api.deskmy.com/auth/token/ \
     -H "Content-Type: application/json" \
     -d '{"username": "user@example.com", "password": "your-password"}'
   ```
   Copy the `access` value from the response.

2. **JWT Refresh Token** (optional, recommended) — from the same response above, copy the `refresh` value. This enables auto-renewal when the access token expires (10 days).

3. **Hermes Webhook Token** — generated on the DeskMy backend:
   ```bash
   # Inside the DeskMy backend container/venv:
   python generate_hermes_token.py user@example.com
   ```
   Copy the `DESKMY_WEBHOOK_TOKEN=eyJ...` value (just the token part).

4. **Your User ID** — an integer. Find it via:
   ```bash
   curl https://api.deskmy.com/users/ \
     -H "Authorization: Bearer <your-access-token>"
   ```
   Or check your profile in DeskMy's UI.

### Configuration

Run the interactive setup:

```bash
hermes gateway setup
```

Select **DeskMy** and enter your credentials when prompted.

Or set them manually in `~/.hermes/.env`:

```bash
DESKMY_BACKEND_URL=https://api.deskmy.com
DESKMY_API_TOKEN=eyJhbGci...
DESKMY_REFRESH_TOKEN=eyJhbGci...
DESKMY_WEBHOOK_TOKEN=eyJhbGci...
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
- **Token refresh**: The plugin automatically refreshes the JWT access token using the refresh token when it expires (10-day lifetime).

### Troubleshooting

- **"token validation failed"**: Your JWT access token has expired. Re-obtain via `POST /auth/token/` or configure a refresh token.
- **"WebSocket connection failed"**: Check that `DESKMY_WS_URL` is correct (default port 9001). The plugin will fall back to REST polling if WebSocket fails.
- **"thread not found"**: The chat ID you're sending to doesn't exist or your webhook token's company doesn't match.
- **No messages received**: Ensure your bot user is a member of the chats you want it to listen to. DeskMy only delivers messages for chats the user is in.
- **Echo loops**: The plugin filters out messages sent by its own agent ID. If you see loops, verify `DESKMY_AGENT_ID` is set correctly.
