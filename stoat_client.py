# -*- coding: utf-8 -*-
"""
Lightweight async Stoat (formerly Revolt) REST + Bonfire WebSocket client.
Uses aiohttp directly against Stoat's official API and gateway protocol.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Awaitable, Callable
from urllib.parse import quote, urlencode

import aiohttp

DEFAULT_API_URL = "https://api.stoat.chat"
DEFAULT_WS_URL = "wss://events.stoat.chat"
DEFAULT_AUTUMN_URL = "https://cdn.stoatusercontent.com"

EventCallback = Callable[..., Awaitable[None]]


class StoatHTTPError(Exception):
    """Raised when a Stoat REST API request fails."""

    def __init__(self, status: int, message: str, url: str = ""):
        self.status = status
        self.message = message
        self.url = url
        super().__init__(f"Stoat HTTP {status} ({url}): {message}")


class StoatClient:
    """Minimal async client for Stoat bot accounts."""

    def __init__(
        self,
        token: str,
        api_url: str | None = None,
        ws_url: str | None = None,
        livekit_url: str | None = None,
        livekit_node: str | None = None,
    ) -> None:
        self.token = token
        self.api_url = (api_url or os.getenv("STOAT_API_URL") or DEFAULT_API_URL).rstrip("/")
        self.ws_url = (ws_url or os.getenv("STOAT_WS_URL") or DEFAULT_WS_URL).rstrip("/")
        self.livekit_url_override = (livekit_url or os.getenv("STOAT_LIVEKIT_URL") or "").strip() or None
        self.livekit_node_override = (livekit_node or os.getenv("STOAT_LIVEKIT_NODE") or "").strip() or None
        self.autumn_url = (os.getenv("STOAT_AUTUMN_URL") or DEFAULT_AUTUMN_URL).rstrip("/")
        self._media_cache: dict[str, str] = {}  # image_url -> Autumn attachment ID

        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._closing = False
        self._ready = asyncio.Event()
        self._handlers: dict[str, list[EventCallback]] = {}

        # Cached gateway state
        self.me: dict[str, Any] | None = None
        self.channels: dict[str, dict[str, Any]] = {}
        self.servers: dict[str, dict[str, Any]] = {}
        self.users: dict[str, dict[str, Any]] = {}
        self.livekit_nodes: list[dict[str, Any]] = []

        # Voice state tracking: channel_id -> set[user_id]
        self.voice_states: dict[str, set[str]] = {}

    @property
    def user_id(self) -> str | None:
        return self.me.get("_id") if self.me else None

    @property
    def _headers(self) -> dict[str, str]:
        return {
            "X-Bot-Token": self.token,
            "Content-Type": "application/json",
        }

    def on(self, event_name: str, callback: EventCallback) -> EventCallback:
        """Register an async event callback (ready, message, message_react, voice_leave)."""
        self._handlers.setdefault(event_name, []).append(callback)
        return callback

    def event(self, func: EventCallback) -> EventCallback:
        """Decorator registering an async handler using function name without 'on_' prefix."""
        name = func.__name__
        if name.startswith("on_"):
            name = name[3:]
        return self.on(name, func)

    async def _dispatch(self, event_name: str, *args: Any) -> None:
        for cb in list(self._handlers.get(event_name, ())):
            try:
                await cb(*args)
            except Exception as exc:
                print(f"[ERR] Unhandled error in '{event_name}' handler: {exc}")

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=30)
            self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session

    async def wait_until_ready(self) -> None:
        await self._ready.wait()

    async def close(self) -> None:
        self._closing = True
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._session and not self._session.closed:
            await self._session.close()

    # ------------------------------------------------------------------
    # REST API helpers
    # ------------------------------------------------------------------
    async def request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        retries: int = 3,
    ) -> Any:
        session = await self._ensure_session()
        url = f"{self.api_url}{path}"

        for attempt in range(retries + 1):
            async with session.request(
                method,
                url,
                headers=self._headers,
                json=json_body,
                params=params,
            ) as resp:
                if resp.status == 429 and attempt < retries:
                    retry_after = 1.0
                    try:
                        data = await resp.json()
                        retry_after = float(data.get("retry_after", 1000)) / 1000.0
                    except Exception:
                        pass
                    await asyncio.sleep(max(0.25, min(retry_after, 10.0)))
                    continue

                if resp.status == 204:
                    return None

                if resp.status >= 400:
                    text = await resp.text()
                    raise StoatHTTPError(resp.status, text, url)

                content_type = resp.headers.get("Content-Type", "")
                if "application/json" in content_type:
                    return await resp.json()
                return await resp.text()

        raise StoatHTTPError(429, "Rate limit retries exceeded", url)

    async def fetch_node_info(self) -> dict[str, Any]:
        """Fetch instance metadata (GET /) to discover LiveKit voice nodes and Autumn CDN URL."""
        data = await self.request("GET", "/")
        if isinstance(data, dict):
            features = data.get("features", {})
            livekit_cfg = features.get("livekit", {})
            if isinstance(livekit_cfg, dict) and livekit_cfg.get("enabled"):
                nodes = livekit_cfg.get("nodes") or []
                if isinstance(nodes, list):
                    self.livekit_nodes = nodes
            autumn_cfg = features.get("autumn", {})
            if isinstance(autumn_cfg, dict) and autumn_cfg.get("url"):
                if not os.getenv("STOAT_AUTUMN_URL"):
                    self.autumn_url = str(autumn_cfg["url"]).rstrip("/")
        return data if isinstance(data, dict) else {}

    async def upload_file(
        self,
        data: bytes,
        filename: str,
        *,
        content_type: str = "application/octet-stream",
        tag: str = "attachments",
    ) -> str:
        """Upload raw bytes to Stoat's Autumn CDN and return the attachment ID."""
        session = await self._ensure_session()
        url = f"{self.autumn_url}/{tag}"
        form = aiohttp.FormData()
        form.add_field("file", data, filename=filename, content_type=content_type)
        headers = {"X-Bot-Token": self.token}

        async with session.post(url, headers=headers, data=form) as resp:
            if resp.status >= 400:
                text = await resp.text()
                raise StoatHTTPError(resp.status, text, url)
            body = await resp.json()
            if not isinstance(body, dict) or not body.get("id"):
                raise RuntimeError(f"Unexpected Autumn upload response: {body!r}")
            return str(body["id"])

    async def upload_image_from_url(
        self,
        image_url: str,
        *,
        tag: str = "attachments",
    ) -> str | None:
        """Download an external image and upload it to Autumn so it renders in SendableEmbed.media."""
        if not image_url:
            return None
        cached = self._media_cache.get(image_url)
        if cached:
            return cached

        try:
            session = await self._ensure_session()
            async with session.get(image_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return None
                raw = await resp.read()
                if not raw or len(raw) > 8 * 1024 * 1024:  # cap at 8 MB
                    return None
                ctype = resp.headers.get("Content-Type", "image/jpeg").split(";", 1)[0].strip()

            ext = {
                "image/png": "png",
                "image/webp": "webp",
                "image/gif": "gif",
                "image/jpeg": "jpg",
                "image/jpg": "jpg",
            }.get(ctype, "jpg")

            attachment_id = await self.upload_file(
                raw,
                filename=f"cover.{ext}",
                content_type=ctype,
                tag=tag,
            )
            # Keep cache bounded
            if len(self._media_cache) > 100:
                self._media_cache.pop(next(iter(self._media_cache)))
            self._media_cache[image_url] = attachment_id
            return attachment_id
        except Exception as exc:
            print(f"[WARN] Could not upload track artwork to Autumn: {exc}")
            return None

    async def fetch_me(self) -> dict[str, Any]:
        data = await self.request("GET", "/users/@me")
        self.me = data
        return data

    async def edit_status(self, text: str | None = None, presence: str = "Online") -> dict[str, Any]:
        """Update the bot's status text and presence (Online, Idle, Focus, Busy, Invisible)."""
        status: dict[str, Any] = {"presence": presence}
        if text is not None:
            status["text"] = text[:128]
        data = await self.request("PATCH", "/users/@me", json_body={"status": status})
        if isinstance(data, dict):
            self.me = data
        return data

    async def send_message(
        self,
        channel_id: str,
        content: str | None = None,
        *,
        embeds: list[dict[str, Any]] | None = None,
        replies: list[dict[str, Any]] | None = None,
        interactions: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if content is not None:
            payload["content"] = content
        if embeds:
            payload["embeds"] = embeds
        if replies:
            payload["replies"] = replies
        if interactions:
            payload["interactions"] = interactions
        return await self.request("POST", f"/channels/{channel_id}/messages", json_body=payload)

    async def edit_message(
        self,
        channel_id: str,
        message_id: str,
        *,
        content: str | None = None,
        embeds: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if content is not None:
            payload["content"] = content
        if embeds is not None:
            payload["embeds"] = embeds
        return await self.request(
            "PATCH",
            f"/channels/{channel_id}/messages/{message_id}",
            json_body=payload,
        )

    async def fetch_message(self, channel_id: str, message_id: str) -> dict[str, Any]:
        return await self.request("GET", f"/channels/{channel_id}/messages/{message_id}")

    async def fetch_channel(self, channel_id: str) -> dict[str, Any]:
        cached = self.channels.get(channel_id)
        if cached:
            return cached
        data = await self.request("GET", f"/channels/{channel_id}")
        if isinstance(data, dict) and data.get("_id"):
            self.channels[data["_id"]] = data
        return data

    async def add_reaction(self, channel_id: str, message_id: str, emoji: str) -> None:
        encoded = quote(emoji, safe="")
        await self.request("PUT", f"/channels/{channel_id}/messages/{message_id}/reactions/{encoded}")

    async def remove_reaction(
        self,
        channel_id: str,
        message_id: str,
        emoji: str,
        *,
        user_id: str | None = None,
        remove_all: bool = False,
    ) -> None:
        encoded = quote(emoji, safe="")
        params: dict[str, str] = {}
        if user_id:
            params["user_id"] = user_id
        if remove_all:
            params["remove_all"] = "true"
        await self.request(
            "DELETE",
            f"/channels/{channel_id}/messages/{message_id}/reactions/{encoded}",
            params=params or None,
        )

    def _pick_livekit_node(self, preferred_name: str | None = None) -> tuple[str | None, str | None]:
        """Return (node_name, public_url) for a LiveKit node from GET / metadata."""
        target_name = preferred_name or self.livekit_node_override
        if self.livekit_nodes:
            if target_name:
                for node in self.livekit_nodes:
                    if node.get("name") == target_name:
                        return node.get("name"), node.get("public_url") or node.get("url")
            first = self.livekit_nodes[0]
            return first.get("name"), first.get("public_url") or first.get("url")
        return target_name, None

    async def join_call(self, channel_id: str, node: str | None = None) -> tuple[str, str]:
        """
        Request a LiveKit room token from Stoat (POST /channels/{id}/join_call).
        Returns (livekit_ws_url, jwt_token).
        """
        if not self.livekit_nodes and not self.livekit_url_override:
            try:
                await self.fetch_node_info()
            except Exception as exc:
                print(f"[WARN] Could not fetch instance metadata for LiveKit nodes: {exc}")

        node_name, node_url = self._pick_livekit_node(node)
        body: dict[str, Any] = {"forceDisconnect": True}
        if node_name:
            body["node"] = node_name

        data = await self.request("POST", f"/channels/{channel_id}/join_call", json_body=body)
        if not isinstance(data, dict) or "token" not in data:
            raise RuntimeError(f"Unexpected join_call response from Stoat: {data!r}")

        token = str(data["token"])
        ws_url = self.livekit_url_override or data.get("url") or node_url
        if not ws_url:
            raise RuntimeError(
                "Could not determine LiveKit WebSocket URL from Stoat API. "
                "Set STOAT_LIVEKIT_URL in your .env file."
            )
        return str(ws_url), token

    # ------------------------------------------------------------------
    # Voice state helpers
    # ------------------------------------------------------------------
    def _record_voice_join(self, channel_id: str, user_id: str) -> None:
        # Remove user from any previous voice channel first
        for cid, members in list(self.voice_states.items()):
            if cid != channel_id and user_id in members:
                members.discard(user_id)
                if not members:
                    self.voice_states.pop(cid, None)
        self.voice_states.setdefault(channel_id, set()).add(user_id)

    def _record_voice_leave(self, channel_id: str | None, user_id: str) -> str | None:
        removed_from = None
        if channel_id and channel_id in self.voice_states:
            if user_id in self.voice_states[channel_id]:
                self.voice_states[channel_id].discard(user_id)
                removed_from = channel_id
                if not self.voice_states[channel_id]:
                    self.voice_states.pop(channel_id, None)
        else:
            for cid, members in list(self.voice_states.items()):
                if user_id in members:
                    members.discard(user_id)
                    removed_from = cid
                    if not members:
                        self.voice_states.pop(cid, None)
        return removed_from

    def get_user_voice_channel(self, user_id: str, server_id: str | None = None) -> str | None:
        """Return the voice channel ID a user is currently in, optionally scoped to a server."""
        for cid, members in self.voice_states.items():
            if user_id not in members:
                continue
            if server_id is None:
                return cid
            ch = self.channels.get(cid)
            if ch and ch.get("server") == server_id:
                return cid
        return None

    def get_channel_server_id(self, channel_id: str) -> str | None:
        ch = self.channels.get(channel_id)
        if not ch:
            return None
        return ch.get("server")

    def is_voice_channel(self, channel_id: str) -> bool:
        ch = self.channels.get(channel_id)
        return bool(ch and ch.get("channel_type") == "VoiceChannel")

    def is_bot_user(self, user_id: str) -> bool:
        if user_id == self.user_id:
            return True
        user = self.users.get(user_id)
        return bool(user and user.get("bot"))

    # ------------------------------------------------------------------
    # WebSocket gateway (Bonfire)
    # ------------------------------------------------------------------
    def _build_gateway_url(self) -> str:
        params = urlencode(
            [
                ("version", "1"),
                ("format", "json"),
                ("ready", "users"),
                ("ready", "servers"),
                ("ready", "channels"),
                ("ready", "voice_states"),
            ]
        )
        sep = "&" if "?" in self.ws_url else "?"
        return f"{self.ws_url}{sep}{params}"

    async def _heartbeat_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._closing and not ws.closed:
            await asyncio.sleep(20)
            if ws.closed:
                break
            try:
                await ws.send_json({"type": "Ping", "data": 0})
            except Exception:
                break

    def _hydrate_voice_states(self, raw_voice_states: Any) -> None:
        self.voice_states.clear()
        if not isinstance(raw_voice_states, list):
            return
        for entry in raw_voice_states:
            if not isinstance(entry, dict):
                continue
            cid = entry.get("id") or entry.get("channel_id")
            if not cid:
                continue
            participants = entry.get("participants")
            if isinstance(participants, list):
                for p in participants:
                    if isinstance(p, str):
                        self._record_voice_join(cid, p)
                    elif isinstance(p, dict) and p.get("id"):
                        self._record_voice_join(cid, str(p["id"]))
            elif isinstance(participants, dict):
                for uid in participants.keys():
                    self._record_voice_join(cid, str(uid))
            user_id = entry.get("user") or entry.get("user_id")
            if user_id:
                self._record_voice_join(cid, str(user_id))

    async def _handle_event(self, payload: dict[str, Any]) -> None:
        ev_type = payload.get("type")

        if ev_type == "Ready":
            for user in payload.get("users") or []:
                if isinstance(user, dict) and user.get("_id"):
                    self.users[user["_id"]] = user
            for server in payload.get("servers") or []:
                if isinstance(server, dict) and server.get("_id"):
                    self.servers[server["_id"]] = server
            for channel in payload.get("channels") or []:
                if isinstance(channel, dict) and channel.get("_id"):
                    self.channels[channel["_id"]] = channel
            self._hydrate_voice_states(payload.get("voice_states"))
            if not self.me:
                await self.fetch_me()
            self._ready.set()
            await self._dispatch("ready")

        elif ev_type == "Message":
            await self._dispatch("message", payload)

        elif ev_type == "MessageReact":
            await self._dispatch("message_react", payload)

        elif ev_type == "ChannelCreate":
            cid = payload.get("_id")
            if cid:
                self.channels[cid] = payload

        elif ev_type == "ChannelUpdate":
            cid = payload.get("id")
            if cid and cid in self.channels:
                self.channels[cid].update(payload.get("data") or {})

        elif ev_type == "ChannelDelete":
            cid = payload.get("id")
            if cid:
                self.channels.pop(cid, None)
                self.voice_states.pop(cid, None)

        elif ev_type == "ServerCreate":
            sid = payload.get("id")
            if sid and isinstance(payload.get("server"), dict):
                self.servers[sid] = payload["server"]
            for ch in payload.get("channels") or []:
                if isinstance(ch, dict) and ch.get("_id"):
                    self.channels[ch["_id"]] = ch

        elif ev_type == "ServerDelete":
            sid = payload.get("id")
            if sid:
                self.servers.pop(sid, None)

        elif ev_type == "VoiceChannelJoin":
            cid = payload.get("id") or payload.get("channel_id")
            state = payload.get("state")
            uid = (
                payload.get("user")
                or payload.get("user_id")
                or (state.get("id") if isinstance(state, dict) else None)
            )
            if cid and uid:
                self._record_voice_join(str(cid), str(uid))
            if isinstance(payload.get("participants"), list) and cid:
                for p in payload["participants"]:
                    if isinstance(p, str):
                        self._record_voice_join(str(cid), p)
                    elif isinstance(p, dict) and p.get("id"):
                        self._record_voice_join(str(cid), str(p["id"]))

        elif ev_type == "VoiceChannelLeave":
            cid = payload.get("id") or payload.get("channel_id")
            uid = payload.get("user") or payload.get("user_id")
            if uid:
                left_channel = self._record_voice_leave(str(cid) if cid else None, str(uid))
                await self._dispatch("voice_leave", left_channel or cid, str(uid))

        elif ev_type == "VoiceChannelMove":
            from_cid = payload.get("from") or payload.get("old_channel_id")
            to_cid = payload.get("to") or payload.get("channel_id")
            uid = payload.get("user") or payload.get("user_id")
            if uid and to_cid:
                self._record_voice_join(str(to_cid), str(uid))
            elif uid and from_cid:
                self._record_voice_leave(str(from_cid), str(uid))

        elif ev_type == "UserUpdate":
            uid = payload.get("id")
            data = payload.get("data") or {}
            if uid and isinstance(data, dict):
                self.users.setdefault(uid, {"_id": uid}).update(data)
                if uid == self.user_id and self.me:
                    self.me.update(data)

        elif ev_type == "Pong":
            pass

        elif ev_type == "Error":
            print(f"[WARN] Stoat gateway error: {payload}")

    async def start(self) -> None:
        """Connect to Stoat REST + Bonfire WebSocket and reconnect automatically."""
        self._closing = False
        session = await self._ensure_session()

        try:
            await self.fetch_node_info()
        except Exception as exc:
            print(f"[WARN] Could not fetch Stoat node info: {exc}")

        backoff = 2.0
        while not self._closing:
            hb_task: asyncio.Task | None = None
            try:
                gateway_url = self._build_gateway_url()
                async with session.ws_connect(gateway_url, heartbeat=30) as ws:
                    self._ws = ws
                    await ws.send_json({"type": "Authenticate", "token": self.token})
                    hb_task = asyncio.create_task(self._heartbeat_loop(ws))
                    backoff = 2.0

                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                payload = json.loads(msg.data)
                            except json.JSONDecodeError:
                                continue
                            if isinstance(payload, dict):
                                await self._handle_event(payload)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._closing:
                    print(f"[WARN] Stoat WebSocket disconnected: {exc}. Reconnecting in {backoff:.0f}s...")
            finally:
                if hb_task and not hb_task.done():
                    hb_task.cancel()
                self._ws = None

            if not self._closing:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)


async def send_stoat_webhook(
    webhook_url: str,
    *,
    content: str | None = None,
    embeds: list[dict[str, Any]] | None = None,
    masquerade: dict[str, str] | None = None,
) -> None:
    """Send a JSON payload to a Stoat webhook URL."""
    payload: dict[str, Any] = {}
    if content:
        payload["content"] = content
    if embeds:
        payload["embeds"] = embeds
    if masquerade:
        payload["masquerade"] = masquerade

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
        async with session.post(webhook_url, json=payload) as resp:
            if resp.status >= 400:
                text = await resp.text()
                raise StoatHTTPError(resp.status, text, webhook_url)
