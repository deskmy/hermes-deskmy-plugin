"""
DeskMy Platform Adapter for Hermes Agent.

A plugin-based gateway adapter that connects to a DeskMy instance and
relays messages bidirectionally between DeskMy chats and the Hermes agent.

Architecture:
  - Receiving: WebSocket (preferred) or REST polling (fallback)
  - Sending:   DeskMy Hermes webhook endpoints (POST /webhook/hermes/)
  - Auth:      JWT access tokens (10-day expiry, auto-refresh) + webhook JWT
  - Cron:      Standalone webhook sender for out-of-process delivery

Configuration in config.yaml::

    gateway:
      platforms:
        deskmy:
          enabled: true
          extra:
            backend_url: https://api.deskmy.com
            ws_url: wss://api.deskmy.com:9001
            webhook_token: <hermes_webhook_jwt>
            api_token: <jwt_access_token>
            refresh_token: <jwt_refresh_token>
            user_id: 1
            company_id: 456
            agent_id: hermes-deskmy
            home_channel: "123"

Or via environment variables:
    DESKMY_BACKEND_URL, DESKMY_WS_URL, DESKMY_WEBHOOK_TOKEN,
    DESKMY_API_TOKEN, DESKMY_REFRESH_TOKEN, DESKMY_USER_ID,
    DESKMY_COMPANY_ID, DESKMY_AGENT_ID, DESKMY_HOME_CHANNEL
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

logger = logging.getLogger(__name__)

from gateway.platforms.base import (
    BasePlatformAdapter,
    SendResult,
    MessageEvent,
    MessageType,
)
from gateway.config import Platform


# ---------------------------------------------------------------------------
# JWT token refresh helper
# ---------------------------------------------------------------------------

async def _refresh_jwt_token(
    backend_url: str,
    refresh_token: str,
    http_session=None,
) -> Optional[str]:
    """Refresh a DeskMy JWT access token using the refresh token.

    Returns the new access token string, or None on failure.
    """
    import aiohttp

    url = f"{backend_url.rstrip('/')}/auth/token/refresh/"
    payload = {"refresh": refresh_token}
    try:
        if http_session:
            async with http_session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    new_token = data.get("access")
                    if new_token:
                        logger.info("DeskMy: successfully refreshed JWT access token")
                        return new_token
                logger.warning("DeskMy: token refresh failed (HTTP %s)", resp.status)
                return None
        else:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        new_token = data.get("access")
                        if new_token:
                            logger.info("DeskMy: successfully refreshed JWT access token")
                            return new_token
                    logger.warning("DeskMy: token refresh failed (HTTP %s)", resp.status)
                    return None
    except Exception as e:
        logger.error("DeskMy: token refresh error: %s", e)
        return None


# ---------------------------------------------------------------------------
# DeskMy Adapter
# ---------------------------------------------------------------------------

class DeskMyAdapter(BasePlatformAdapter):
    """DeskMy adapter implementing the BasePlatformAdapter interface.

    Receives messages via WebSocket (or REST polling fallback) and sends
    messages via DeskMy's dedicated Hermes webhook endpoints.
    """

    def __init__(self, config, **kwargs):
        platform = Platform("deskmy")
        super().__init__(config=config, platform=platform)

        extra = getattr(config, "extra", {}) or {}

        # REST API base URL (no /api/v1 prefix — endpoints at root)
        self.backend_url = (
            os.getenv("DESKMY_BACKEND_URL")
            or extra.get("backend_url", "")
        ).rstrip("/")

        # WebSocket URL (independently configurable)
        ws_url = os.getenv("DESKMY_WS_URL") or extra.get("ws_url", "")
        if not ws_url and self.backend_url:
            # Derive from backend URL: https://host -> wss://host:9001
            host = self.backend_url.replace("https://", "").replace("http://", "")
            use_ssl = self.backend_url.startswith("https://")
            scheme = "wss" if use_ssl else "ws"
            ws_url = f"{scheme}://{host}:9001"
        self.ws_url = ws_url

        # Auth tokens
        self.api_token = os.getenv("DESKMY_API_TOKEN") or extra.get("api_token", "")
        self.refresh_token = os.getenv("DESKMY_REFRESH_TOKEN") or extra.get("refresh_token", "")
        self.webhook_token = os.getenv("DESKMY_WEBHOOK_TOKEN") or extra.get("webhook_token", "")

        # User / company IDs for WebSocket
        self.user_id = str(
            os.getenv("DESKMY_USER_ID")
            or extra.get("user_id", "")
        )
        self.company_id = str(
            os.getenv("DESKMY_COMPANY_ID")
            or extra.get("company_id", "")
        )

        # Agent UUID for message attribution via webhook
        self.agent_id = (
            os.getenv("DESKMY_AGENT_ID")
            or extra.get("agent_id", "hermes-deskmy")
        )

        # Home channel for cron delivery
        self.home_channel = (
            os.getenv("DESKMY_HOME_CHANNEL")
            or extra.get("home_channel", "")
        )

        # Auth
        self.allowed_users: list = extra.get("allowed_users", [])
        self._allowed_users_set: set = {str(u) for u in self.allowed_users if u}

        # Polling fallback
        self.use_polling = (
            os.getenv("DESKMY_USE_POLLING", "").lower() in {"1", "true", "yes"}
            or extra.get("use_polling", False)
        )
        self.poll_interval = float(
            os.getenv("DESKMY_POLL_INTERVAL")
            or extra.get("poll_interval", 3)
        )

        # Runtime state
        self._ws = None
        self._http_session = None
        self._recv_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._connected = False
        self._last_message_ids: Dict[str, int] = {}  # chat_id -> last seen message ID
        self._seen_message_ids: set = set()  # dedup for WebSocket events
        self._seen_message_ids_max = 5000  # cap dedup set size

        # Track which chats to poll (populated as messages arrive or from config)
        self._polled_chats: set = set()
        if self.home_channel:
            self._polled_chats.add(str(self.home_channel))

    @property
    def name(self) -> str:
        return "DeskMy"

    # ── Connection lifecycle ──────────────────────────────────────────────

    async def connect(self) -> bool:
        """Connect to DeskMy and start receiving messages."""
        if not self.backend_url or not self.api_token:
            logger.error("DeskMy: backend URL and API token must be configured")
            self._set_fatal_error(
                "config_missing",
                "DESKMY_BACKEND_URL and DESKMY_API_TOKEN must be set",
                retryable=False,
            )
            return False

        # Verify the API token is valid
        if not await self._verify_token():
            # Try refreshing if we have a refresh token
            if self.refresh_token:
                new_token = await _refresh_jwt_token(self.backend_url, self.refresh_token)
                if new_token:
                    self.api_token = new_token
                    os.environ["DESKMY_API_TOKEN"] = new_token
                    if not await self._verify_token():
                        self._set_fatal_error(
                            "auth_failed",
                            "DeskMy token validation failed after refresh",
                            retryable=True,
                        )
                        return False
                else:
                    self._set_fatal_error(
                        "auth_failed",
                        "DeskMy token refresh failed",
                        retryable=True,
                    )
                    return False
            else:
                self._set_fatal_error(
                    "auth_failed",
                    "DeskMy token validation failed and no refresh token configured",
                    retryable=True,
                )
                return False

        # Initialize HTTP session
        import aiohttp
        self._http_session = aiohttp.ClientSession()

        if self.use_polling:
            logger.info("DeskMy: using REST polling mode (interval=%ss)", self.poll_interval)
            self._poll_task = asyncio.create_task(self._poll_loop())
        else:
            if not self.ws_url:
                logger.warning("DeskMy: no WebSocket URL configured, falling back to polling")
                self.use_polling = True
                self._poll_task = asyncio.create_task(self._poll_loop())
            else:
                connected = await self._connect_websocket()
                if not connected:
                    logger.warning("DeskMy: WebSocket connection failed, falling back to polling")
                    self.use_polling = True
                    if self._poll_task:
                        self._poll_task.cancel()
                    self._poll_task = asyncio.create_task(self._poll_loop())

        self._mark_connected()
        logger.info("DeskMy: connected to %s", self.backend_url)
        return True

    async def _connect_websocket(self) -> bool:
        """Establish WebSocket connection to DeskMy comm server."""
        import aiohttp

        params = {
            "token": self.api_token,
            "userId": self.user_id,
        }
        if self.company_id:
            params["company"] = self.company_id

        ws_url = f"{self.ws_url}?{urlencode(params)}"

        try:
            self._ws = await self._http_session.ws_connect(
                ws_url,
                heartbeat=None,  # we handle ping/pong ourselves
                timeout=30,
            )
        except Exception as e:
            logger.error("DeskMy: WebSocket connect to %s failed: %s", ws_url, e)
            return False

        self._recv_task = asyncio.create_task(self._ws_receive_loop())
        self._heartbeat_task = asyncio.create_task(self._ws_heartbeat_loop())
        logger.info("DeskMy: WebSocket connected to %s", self.ws_url)
        return True

    async def disconnect(self) -> None:
        """Disconnect from DeskMy."""
        self._mark_disconnected()

        for task in (self._recv_task, self._heartbeat_task, self._poll_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        if self._ws and not self._ws.closed:
            try:
                await self._ws.close()
            except Exception:
                pass
        self._ws = None

        if self._http_session and not self._http_session.closed:
            try:
                await self._http_session.close()
            except Exception:
                pass
        self._http_session = None

        self._recv_task = None
        self._heartbeat_task = None
        self._poll_task = None

    # ── WebSocket receive loop ────────────────────────────────────────────

    async def _ws_receive_loop(self) -> None:
        """Main WebSocket receive loop — reads messages from DeskMy."""
        try:
            async for msg in self._ws:
                if msg.type == 1:  # aiohttp.WSMsgType.TEXT
                    try:
                        data = json.loads(msg.data)
                        await self._handle_ws_event(data)
                    except json.JSONDecodeError:
                        logger.debug("DeskMy: non-JSON WebSocket message: %s", msg.data[:200])
                    except Exception as e:
                        logger.warning("DeskMy: error handling WebSocket event: %s", e)
                elif msg.type == 2:  # aiohttp.WSMsgType.BINARY
                    pass
                elif msg.type in (257, 258):  # CLOSE, CLOSING
                    logger.info("DeskMy: WebSocket closing")
                    break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("DeskMy: WebSocket receive loop error: %s", e)
        finally:
            if self.is_connected and not self.use_polling:
                logger.warning("DeskMy: WebSocket connection lost")
                self._set_fatal_error(
                    "connection_lost",
                    "DeskMy WebSocket closed unexpectedly",
                    retryable=True,
                )
                await self._notify_fatal_error()

    async def _ws_heartbeat_loop(self) -> None:
        """Send periodic ping to keep WebSocket alive (every 15 seconds)."""
        try:
            while True:
                await asyncio.sleep(15)
                if self._ws and not self._ws.closed:
                    await self._ws.send_json({"type": "ping"})
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.debug("DeskMy: heartbeat loop ended: %s", e)

    async def _handle_ws_event(self, data: dict) -> None:
        """Dispatch a WebSocket event from DeskMy."""
        event_type = data.get("type", "")

        # Handle ping/pong
        if event_type == "ping":
            if self._ws and not self._ws.closed:
                await self._ws.send_json({"type": "pong"})
            return
        if event_type == "pong":
            return

        # Chat message from a user
        if event_type == "chat_message":
            await self._handle_chat_message(data.get("data", {}))
            return

        # Webhook-delivered message (from external integrations)
        if event_type == "chat_webhook":
            await self._handle_chat_webhook(data.get("data", {}))
            return

        # Message deletion
        if event_type == "delete_message":
            # We don't need to do anything special for deletions
            return

        # Thread updated (users added/removed)
        if event_type == "thread_updated":
            logger.debug("DeskMy: thread updated: %s", data.get("data"))
            return

        # Agent message (from DeskMy's built-in agent system)
        if event_type == "agent_message":
            # Skip — this is from DeskMy's own agent, not from our Hermes
            return

        # Other event types — log at debug level
        logger.debug("DeskMy: unhandled event type '%s'", event_type)

    async def _handle_chat_message(self, event_data: dict) -> None:
        """Handle a chat_message WebSocket event."""
        msg = event_data.get("message", event_data)
        await self._process_incoming_message(msg)

    async def _handle_chat_webhook(self, event_data: dict) -> None:
        """Handle a chat_webhook WebSocket event.

        These are messages delivered via DeskMy's webhook system.
        We only care about messages in chats the Hermes agent is part of.
        """
        chat_id = str(event_data.get("chat", ""))
        text = event_data.get("message", "")

        # Build a synthetic message object
        msg = {
            "id": event_data.get("id"),
            "chat": int(chat_id) if chat_id.isdigit() else chat_id,
            "text": text,
            "sent_by": None,
            "sent_by_agent": event_data.get("webhook_sender", {}).get("sender_name", "webhook"),
            "created_date": datetime.now(timezone.utc).isoformat(),
            "sent_by_data": None,
        }
        await self._process_incoming_message(msg, is_webhook=True)

    async def _process_incoming_message(self, msg: dict, is_webhook: bool = False) -> None:
        """Parse a DeskMy message and hand it to the Hermes agent."""
        if not self._message_handler:
            return

        msg_id = msg.get("id")
        if msg_id is None:
            return

        # Dedup: skip messages we've already seen
        msg_id_str = str(msg_id)
        if msg_id_str in self._seen_message_ids:
            return
        self._seen_message_ids.add(msg_id_str)
        if len(self._seen_message_ids) > self._seen_message_ids_max:
            # Trim: remove oldest half
            to_remove = len(self._seen_message_ids) - self._seen_message_ids_max // 2
            for _ in range(to_remove):
                self._seen_message_ids.pop()

        # Skip deleted messages
        if msg.get("deleted_at"):
            return

        # Skip messages sent by our own agent (prevent echo loops)
        sent_by = msg.get("sent_by")
        sent_by_agent = msg.get("sent_by_agent")
        if sent_by_agent and sent_by_agent == self.agent_id:
            return
        if sent_by is not None and str(sent_by) == self.user_id:
            return

        # Auth check
        if self._allowed_users_set and sent_by is not None:
            if str(sent_by) not in self._allowed_users_set:
                logger.debug("DeskMy: ignoring unauthorized user %s", sent_by)
                return

        chat_id = str(msg.get("chat", ""))
        text = msg.get("text", "")

        if not text or not text.strip():
            return

        # Track this chat for polling fallback
        self._polled_chats.add(chat_id)
        self._last_message_ids[chat_id] = max(
            self._last_message_ids.get(chat_id, 0),
            int(msg_id) if isinstance(msg_id, int) else 0,
        )

        # Build sender info
        sent_by_data = msg.get("sent_by_data") or {}
        user_name = " ".join(filter(None, [
            sent_by_data.get("first_name", ""),
            sent_by_data.get("last_name", ""),
        ])).strip() or f"User {sent_by}" or "Webhook"

        # Determine chat type
        chat_type = "dm"  # default
        # We could fetch chat info, but for now default to dm

        # Build attachment context
        attachment_context = self._build_attachment_context(msg)
        if attachment_context:
            text = f"{text}\n{attachment_context}" if text else attachment_context

        source = self.build_source(
            chat_id=chat_id,
            chat_name=chat_id,
            chat_type=chat_type,
            user_id=str(sent_by) if sent_by else "webhook",
            user_name=user_name,
        )

        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=source,
            message_id=msg_id_str,
            timestamp=datetime.now(timezone.utc),
        )

        await self.handle_message(event)

    @staticmethod
    def _build_attachment_context(msg: dict) -> str:
        """Build a text description of attachments for the agent."""
        parts = []
        if msg.get("has_image_attachment") and msg.get("attachment_url"):
            parts.append(f"[Shared image: {msg.get('attachment_name', 'image')} ({msg.get('attachment_url')})]")
        elif msg.get("attachment_url") and msg.get("attachment_name"):
            parts.append(f"[Shared file: {msg['attachment_name']} ({msg['attachment_url']})]")
        if msg.get("has_link_attachment") and msg.get("attachment_url"):
            parts.append(f"[Shared link: {msg.get('attachment_url')} — {msg.get('attachment_name', '')}]")
        return "\n".join(parts)

    # ── REST polling fallback ─────────────────────────────────────────────

    async def _poll_loop(self) -> None:
        """Poll DeskMy REST API for new messages in known chats."""
        try:
            while True:
                for chat_id in list(self._polled_chats):
                    try:
                        await self._poll_chat_messages(chat_id)
                    except Exception as e:
                        logger.debug("DeskMy: poll error for chat %s: %s", chat_id, e)
                await asyncio.sleep(self.poll_interval)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("DeskMy: poll loop error: %s", e)
            if self.is_connected:
                self._set_fatal_error(
                    "connection_lost",
                    "DeskMy polling loop crashed",
                    retryable=True,
                )
                await self._notify_fatal_error()

    async def _poll_chat_messages(self, chat_id: str) -> None:
        """Fetch new messages for a specific chat via REST API."""
        if not self._http_session:
            return

        url = f"{self.backend_url}/chats/messages/"
        params = {"chat": chat_id, "page_size": 50}
        headers = self._auth_headers()

        try:
            async with self._http_session.get(url, params=params, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 401:
                    # Token expired — try refresh
                    if self.refresh_token:
                        new_token = await _refresh_jwt_token(
                            self.backend_url, self.refresh_token, self._http_session
                        )
                        if new_token:
                            self.api_token = new_token
                            os.environ["DESKMY_API_TOKEN"] = new_token
                            return  # Will retry on next poll cycle
                    return
                if resp.status != 200:
                    return

                data = await resp.json()
                results = data.get("results", [])
                last_seen = self._last_message_ids.get(chat_id, 0)

                new_messages = []
                for msg in results:
                    msg_id = msg.get("id", 0)
                    if isinstance(msg_id, int) and msg_id > last_seen:
                        new_messages.append(msg)

                # Sort by ID ascending (oldest first)
                new_messages.sort(key=lambda m: m.get("id", 0))

                for msg in new_messages:
                    await self._process_incoming_message(msg)

        except Exception as e:
            logger.debug("DeskMy: poll request failed for chat %s: %s", chat_id, e)

    # ── Sending ───────────────────────────────────────────────────────────

    def _auth_headers(self) -> dict:
        """Return authorization headers for REST API calls."""
        return {
            "Authorization": f"Bearer {self.api_token}",
            "Content-Type": "application/json",
        }

    def _webhook_headers(self) -> dict:
        """Return authorization headers for webhook endpoints."""
        return {
            "Authorization": f"Bearer {self.webhook_token}",
            "Content-Type": "application/json",
        }

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a message from Hermes to DeskMy.

        Uses the dedicated Hermes webhook endpoint (POST /webhook/hermes/)
        which supports message deduplication via agent_message_id.
        """
        if not self.webhook_token:
            # Fallback to REST API if no webhook token
            return await self._send_via_rest(chat_id, content, reply_to, metadata)

        return await self._send_via_webhook(chat_id, content, reply_to, metadata)

    async def _send_via_webhook(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send via DeskMy's Hermes webhook endpoint."""
        import aiohttp

        url = f"{self.backend_url}/webhook/hermes/"

        # Generate a unique message ID for deduplication
        msg_uuid = f"hermes-{int(time.time() * 1000)}-{chat_id}"

        payload = {
            "message": content,
            "thread_id": int(chat_id) if chat_id.isdigit() else chat_id,
            "agent_id": self.agent_id,
            "message_id": msg_uuid,
        }

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url,
                    json=payload,
                    headers=self._webhook_headers(),
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        # Check for duplicate
                        if "Duplicate" in data.get("message", ""):
                            logger.debug("DeskMy: duplicate message ignored by server")
                        return SendResult(
                            success=True,
                            message_id=str(data.get("message_id", msg_uuid)),
                        )
                    elif resp.status == 401:
                        return SendResult(success=False, error="DeskMy webhook token invalid")
                    elif resp.status == 404:
                        return SendResult(success=False, error=f"DeskMy thread {chat_id} not found")
                    else:
                        error_text = await resp.text()
                        return SendResult(success=False, error=f"HTTP {resp.status}: {error_text}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def _send_via_rest(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send via DeskMy REST API (fallback when no webhook token)."""
        if not self._http_session:
            import aiohttp
            self._http_session = aiohttp.ClientSession()

        url = f"{self.backend_url}/chats/messages/"
        payload = {
            "chat": int(chat_id) if chat_id.isdigit() else chat_id,
            "text": content,
            "sent_by_agent": self.agent_id,
            "mentions": [],
            "is_copilot": False,
            "copilot_role": None,
            "copilot_metadata": None,
            "attachment_name": None,
            "attachment_url": None,
            "has_image_attachment": False,
            "has_link_attachment": False,
            "attachment_type": None,
        }

        try:
            async with self._http_session.post(
                url,
                json=payload,
                headers=self._auth_headers(),
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 201:
                    data = await resp.json()
                    return SendResult(success=True, message_id=str(data.get("id", "")))
                elif resp.status == 401:
                    # Try token refresh
                    if self.refresh_token:
                        new_token = await _refresh_jwt_token(
                            self.backend_url, self.refresh_token, self._http_session
                        )
                        if new_token:
                            self.api_token = new_token
                            os.environ["DESKMY_API_TOKEN"] = new_token
                            # Retry once
                            async with self._http_session.post(
                                url,
                                json=payload,
                                headers=self._auth_headers(),
                                timeout=aiohttp.ClientTimeout(total=15),
                            ) as resp2:
                                if resp2.status == 201:
                                    data = await resp2.json()
                                    return SendResult(success=True, message_id=str(data.get("id", "")))
                    return SendResult(success=False, error="Authentication failed")
                else:
                    error_text = await resp.text()
                    return SendResult(success=False, error=f"HTTP {resp.status}: {error_text}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return SendResult(success=False, error=str(e))

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """DeskMy has no typing indicator API — no-op."""
        pass

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """Return chat metadata by fetching from DeskMy REST API."""
        if not self._http_session:
            return {"name": chat_id, "type": "dm"}

        url = f"{self.backend_url}/chats/inbox/"
        try:
            async with self._http_session.get(
                url,
                headers=self._auth_headers(),
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status == 200:
                    chats = await resp.json()
                    for entry in chats:
                        chat = entry.get("chat", {})
                        if str(chat.get("id")) == str(chat_id):
                            chat_type_raw = chat.get("chat_type", "PRIVATE")
                            chat_type = "group" if chat_type_raw in ("GROUP", "COMPANY", "WEBHOOK") else "dm"
                            return {
                                "name": chat.get("name", chat_id),
                                "type": chat_type,
                                "member_count": len(chat.get("users", [])),
                            }
        except Exception:
            pass
        return {"name": chat_id, "type": "dm"}

    # ── Token validation ──────────────────────────────────────────────────

    async def _verify_token(self) -> bool:
        """Verify the JWT access token is valid."""
        import aiohttp

        url = f"{self.backend_url}/auth/token_is_valid/"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url,
                    json={"access": self.api_token},
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    return resp.status == 200
        except Exception as e:
            logger.error("DeskMy: token validation error: %s", e)
            return False

    # ── Thread creation ───────────────────────────────────────────────────

    async def create_thread(
        self,
        message: str,
        title: str = "Hermes Notification",
        error_signature: Optional[str] = None,
        extra_users: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Create a new thread in DeskMy via the Hermes webhook endpoint.

        Returns dict with thread_id, message_id, and is_new_thread.
        """
        import aiohttp

        url = f"{self.backend_url}/webhook/hermes/create_thread/"
        payload: dict = {
            "message": message,
            "title": title,
        }
        if error_signature:
            payload["error_signature"] = error_signature
        if extra_users:
            payload["extraUsers"] = extra_users

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url,
                    json=payload,
                    headers=self._webhook_headers(),
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        error_text = await resp.text()
                        return {"error": f"HTTP {resp.status}: {error_text}"}
        except Exception as e:
            return {"error": str(e)}


# ---------------------------------------------------------------------------
# Plugin registration helpers
# ---------------------------------------------------------------------------

def check_requirements() -> bool:
    """Check if DeskMy is minimally configured."""
    return bool(
        os.getenv("DESKMY_BACKEND_URL")
        and os.getenv("DESKMY_API_TOKEN")
        and os.getenv("DESKMY_USER_ID")
    )


def validate_config(config) -> bool:
    """Validate that the platform config has enough info to connect."""
    extra = getattr(config, "extra", {}) or {}
    url = os.getenv("DESKMY_BACKEND_URL") or extra.get("backend_url", "")
    token = os.getenv("DESKMY_API_TOKEN") or extra.get("api_token", "")
    user_id = os.getenv("DESKMY_USER_ID") or extra.get("user_id", "")
    return bool(url and token and user_id)


def is_connected(config) -> bool:
    """Check whether DeskMy is configured."""
    return validate_config(config)


def interactive_setup() -> None:
    """Interactive `hermes gateway setup` flow for DeskMy."""
    from hermes_cli.setup import (
        prompt, prompt_yes_no, save_env_value, get_env_value,
        print_header, print_info, print_success, print_warning,
    )

    print_header("DeskMy")

    existing_url = get_env_value("DESKMY_BACKEND_URL")
    if existing_url:
        print_info(f"DeskMy: already configured (URL: {existing_url})")
        if not prompt_yes_no("Reconfigure DeskMy?", False):
            return

    print_info("Connect Hermes to your DeskMy instance.")
    print_info("   You need:")
    print_info("   1. A JWT access token (POST /auth/token/ with username+password)")
    print_info("   2. A Hermes webhook token (generate via: python generate_hermes_token.py)")
    print_info("   3. Your user ID (integer)")
    print()

    url = prompt("DeskMy backend URL (e.g. https://api.deskmy.com)", default=existing_url or "")
    if not url:
        print_warning("URL is required — skipping DeskMy setup")
        return
    save_env_value("DESKMY_BACKEND_URL", url.strip())

    api_token = prompt("JWT access token", password=True)
    if not api_token:
        print_warning("API token is required — skipping DeskMy setup")
        return
    save_env_value("DESKMY_API_TOKEN", api_token)

    refresh_token = prompt("JWT refresh token (optional, for auto-renewal)", password=True, default="")
    if refresh_token:
        save_env_value("DESKMY_REFRESH_TOKEN", refresh_token)

    user_id = prompt("Your DeskMy user ID (integer)", default=get_env_value("DESKMY_USER_ID") or "")
    if not user_id:
        print_warning("User ID is required — skipping DeskMy setup")
        return
    save_env_value("DESKMY_USER_ID", user_id.strip())

    webhook_token = prompt("Hermes webhook token (for sending messages)", password=True)
    if webhook_token:
        save_env_value("DESKMY_WEBHOOK_TOKEN", webhook_token)
    else:
        print_warning("No webhook token — will use REST API for sending (requires user JWT)")

    print()
    print_info("🔧 Optional configuration")

    ws_url = prompt(
        "WebSocket URL (or empty to auto-derive from backend URL)",
        default=get_env_value("DESKMY_WS_URL") or "",
    )
    if ws_url:
        save_env_value("DESKMY_WS_URL", ws_url.strip())

    company_id = prompt(
        "Company ID (optional, for WebSocket)",
        default=get_env_value("DESKMY_COMPANY_ID") or "",
    )
    if company_id:
        save_env_value("DESKMY_COMPANY_ID", company_id.strip())

    agent_id = prompt(
        "Agent UUID for message attribution (default: hermes-deskmy)",
        default=get_env_value("DESKMY_AGENT_ID") or "hermes-deskmy",
    )
    save_env_value("DESKMY_AGENT_ID", agent_id.strip())

    print()
    print_info("🔒 Access control")
    allow_all = prompt_yes_no("Allow all DeskMy users to talk to the bot?", False)
    if allow_all:
        save_env_value("DESKMY_ALLOWED_USERS", "")
    else:
        allowed = prompt(
            "Allowed user IDs (comma-separated)",
            default=get_env_value("DESKMY_ALLOWED_USERS") or "",
        )
        if allowed:
            save_env_value("DESKMY_ALLOWED_USERS", allowed.replace(" ", ""))

    home_channel = prompt(
        "Home channel ID for notifications (optional)",
        default=get_env_value("DESKMY_HOME_CHANNEL") or "",
    )
    if home_channel:
        save_env_value("DESKMY_HOME_CHANNEL", home_channel.strip())

    print()
    print_success("DeskMy configuration saved to ~/.hermes/.env")
    print_info("Restart the gateway: hermes gateway restart")


def _env_enablement() -> dict | None:
    """Seed PlatformConfig.extra from env vars during gateway config load."""
    url = os.getenv("DESKMY_BACKEND_URL", "").strip()
    token = os.getenv("DESKMY_API_TOKEN", "").strip()
    user_id = os.getenv("DESKMY_USER_ID", "").strip()
    if not (url and token and user_id):
        return None

    seed: dict = {
        "backend_url": url,
        "api_token": token,
        "user_id": user_id,
    }

    ws_url = os.getenv("DESKMY_WS_URL", "").strip()
    if ws_url:
        seed["ws_url"] = ws_url

    refresh = os.getenv("DESKMY_REFRESH_TOKEN", "").strip()
    if refresh:
        seed["refresh_token"] = refresh

    webhook_token = os.getenv("DESKMY_WEBHOOK_TOKEN", "").strip()
    if webhook_token:
        seed["webhook_token"] = webhook_token

    company_id = os.getenv("DESKMY_COMPANY_ID", "").strip()
    if company_id:
        seed["company_id"] = company_id

    agent_id = os.getenv("DESKMY_AGENT_ID", "").strip()
    if agent_id:
        seed["agent_id"] = agent_id

    allowed = os.getenv("DESKMY_ALLOWED_USERS", "").strip()
    if allowed:
        seed["allowed_users"] = [u.strip() for u in allowed.split(",") if u.strip()]

    home = os.getenv("DESKMY_HOME_CHANNEL", "").strip()
    if home:
        seed["home_channel"] = home
        seed["home_channel_info"] = {"chat_id": home, "name": home}

    return seed


async def _standalone_send(
    pconfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[List[str]] = None,
    force_document: bool = False,
) -> Dict[str, Any]:
    """Send a message without a live gateway adapter (for cron delivery).

    Uses DeskMy's Hermes webhook endpoint with the webhook JWT token.
    Falls back to REST API if no webhook token is configured.
    """
    import aiohttp

    extra = getattr(pconfig, "extra", {}) or {}
    backend_url = (os.getenv("DESKMY_BACKEND_URL") or extra.get("backend_url", "")).rstrip("/")
    webhook_token = os.getenv("DESKMY_WEBHOOK_TOKEN") or extra.get("webhook_token", "")
    agent_id = os.getenv("DESKMY_AGENT_ID") or extra.get("agent_id", "hermes-deskmy")

    target = chat_id or extra.get("home_channel", "")
    if not target:
        return {"error": "DeskMy standalone send: no chat_id and no home channel configured"}

    if not backend_url:
        return {"error": "DeskMy standalone send: DESKMY_BACKEND_URL required"}

    msg_uuid = f"hermes-cron-{int(time.time() * 1000)}-{target}"

    if webhook_token:
        # Use Hermes webhook endpoint
        url = f"{backend_url}/webhook/hermes/"
        payload = {
            "message": message,
            "thread_id": int(target) if target.isdigit() else target,
            "agent_id": agent_id,
            "message_id": msg_uuid,
        }
        headers = {
            "Authorization": f"Bearer {webhook_token}",
            "Content-Type": "application/json",
        }
    else:
        # Fallback to REST API
        api_token = os.getenv("DESKMY_API_TOKEN") or extra.get("api_token", "")
        if not api_token:
            return {"error": "DeskMy standalone send: no webhook token and no API token"}
        url = f"{backend_url}/chats/messages/"
        payload = {
            "chat": int(target) if target.isdigit() else target,
            "text": message,
            "sent_by_agent": agent_id,
            "mentions": [],
            "is_copilot": False,
            "copilot_role": None,
            "copilot_metadata": None,
            "attachment_name": None,
            "attachment_url": None,
            "has_image_attachment": False,
            "has_link_attachment": False,
            "attachment_type": None,
        }
        headers = {
            "Authorization": f"Bearer {api_token}",
            "Content-Type": "application/json",
        }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                url,
                json=payload,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status in (200, 201):
                    data = await resp.json()
                    return {"success": True, "message_id": str(data.get("message_id", data.get("id", msg_uuid)))}
                error_text = await resp.text()
                return {"error": f"DeskMy standalone send: HTTP {resp.status}: {error_text}"}
    except asyncio.CancelledError:
        raise
    except Exception as e:
        return {"error": f"DeskMy standalone send failed: {e}"}


# ---------------------------------------------------------------------------
# Plugin entry point
# ---------------------------------------------------------------------------

def register(ctx):
    """Plugin entry point: called by the Hermes plugin system."""
    ctx.register_platform(
        name="deskmy",
        label="DeskMy",
        adapter_factory=lambda cfg: DeskMyAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=[
            "DESKMY_BACKEND_URL",
            "DESKMY_API_TOKEN",
            "DESKMY_USER_ID",
        ],
        install_hint="pip install aiohttp  (for WebSocket and HTTP client)",
        setup_fn=interactive_setup,
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="DESKMY_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        allowed_users_env="DESKMY_ALLOWED_USERS",
        max_message_length=0,  # No server-side limit (Django TextField)
        emoji="💬",
        pii_safe=True,
        allow_update_command=True,
        platform_hint=(
            "You are chatting via DeskMy, a messaging and collaboration platform. "
            "You can use markdown formatting (bold, italic, code blocks, links, lists). "
            "There is no message length limit. Messages are flat (no threaded replies) "
            "— each chat is a single conversation thread. Keep responses helpful and "
            "conversational. You can mention users with @username."
        ),
    )
