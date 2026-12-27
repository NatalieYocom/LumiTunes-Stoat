# -*- coding: utf-8 -*-
"""
LumiTunes - Stoat Music Bot
Streams audio directly into Stoat's LiveKit voice channels using yt-dlp + FFmpeg.
"""

from __future__ import annotations

import asyncio
import mimetypes
import os
import random
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp
from dotenv import load_dotenv

from audio_player import StoatVoicePlayer, Track, search_tracks
from stoat_client import StoatClient, StoatHTTPError

load_dotenv()

def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        print(f"[WARN] Invalid integer for {name}={raw!r}, using default {default}s")
        return default


TOKEN = os.getenv("STOAT_TOKEN")
PREFIX = "!l"
ROOT_DIR = Path(__file__).resolve().parent
STATUS_FILE = ROOT_DIR / "status-lines.txt"
STATUS_UPDATE_INTERVAL = _env_int("STATUS_UPDATE_INTERVAL", 60, minimum=5)
PURR_SOUND_PATH = (os.getenv("PURR_SOUND_PATH") or "").strip()
CAT_API_KEY = (os.getenv("CAT_API_KEY") or "").strip()
FEMBOY_API_URL = (os.getenv("FEMBOY_API_URL") or "https://femboyfinder.firestreaker2.gq").rstrip("/")
FEMBOY_DEFAULT_QUERY = (os.getenv("FEMBOY_DEFAULT_QUERY") or "femboy").strip()
FEMBOYS_DIR_ENV = (os.getenv("FEMBOYS_DIR") or "").strip()
LRCLIB_API_URL = (os.getenv("LRCLIB_API_URL") or "https://lrclib.net").rstrip("/")
LRCLIB_HEADERS = {"User-Agent": "LumiTunes-Stoat (https://github.com/NatalieYocom/LumiTunes-Stoat)"}
IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}

LRC_LINE_RE = re.compile(r"\[(\d+):(\d+(?:\.\d+)?)\]")
TITLE_NOISE_RE = re.compile(
    r"\s*[\(\[](?:official\s*(?:music\s*)?(?:video|audio|visualizer|lyric(?:s)?\s*video)"
    r"|lyrics?|audio|video|hd|4k|hq|mv|remaster(?:ed)?(?:\s*\d{4})?)[\)\]]",
    re.IGNORECASE,
)

CONTROL_REACTIONS = ["⏯️", "⏮️", "⏭️", "🔁", "⏹️"]

REPLY_LINES = [
    "maoww",
    "mrrp",
    "meow",
    "meep",
    "mroww",
    "meeeow",
    "mraw",
    ":>",
    ":D",
    ":3",
]

LOVE_REPLY_LINES = [
    "i love you too! :3",
    "awww i love you toooo~ purrrr",
    "mrrp! i love you too <3",
    "meeeow~ love you too! 🌸",
    "love you too!! :D",
]


# -----------------------------------------
# random status loader :3
# -----------------------------------------
def load_status_lines() -> list[str]:
    if not STATUS_FILE.exists():
        print(f"[WARN] {STATUS_FILE.name} not found, using fallback status lines :c")
        return ["vibing to cat photos 🌸", "spinning tunes on Stoat 🎵"]

    lines = [
        line.strip()
        for line in STATUS_FILE.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    return lines or ["vibing to cat photos 🌸"]


# -----------------------------------------
# bot state
# -----------------------------------------
client = StoatClient(token=TOKEN or "")
last_status: str | None = None
status_task: asyncio.Task | None = None

players: dict[str, StoatVoicePlayer] = {}
controller_messages: dict[str, tuple[str, str]] = {}  # server_id -> (channel_id, message_id)
invoke_channels: dict[str, str] = {}  # server_id -> text channel_id
controller_tasks: dict[str, asyncio.Task] = {}
volumes: dict[str, float] = {}

play_history: dict[str, list[Track]] = {}
history_index: dict[str, int] = {}

lyrics_enabled: dict[str, bool] = {}  # server_id -> toggled on/off
lyrics_cache: dict[str, dict[str, Any]] = {}  # track.identifier -> parsed lyrics payload
lyrics_fetching: set[str] = set()


# -----------------------------------------
# lyrics helpers (LRCLIB)
# -----------------------------------------
def _clean_track_text(text: str) -> str:
    cleaned = TITLE_NOISE_RE.sub("", text or "")
    return " ".join(cleaned.split()).strip()


def _clean_artist(artist: str) -> str:
    cleaned = re.sub(r"\s*-\s*Topic$", "", artist or "", flags=re.IGNORECASE)
    cleaned = re.sub(r"\s*VEVO$", "", cleaned, flags=re.IGNORECASE)
    return " ".join(cleaned.split()).strip()


def _parse_lrc(raw_lrc: str) -> list[tuple[int, str]]:
    entries: list[tuple[int, str]] = []
    for line in (raw_lrc or "").splitlines():
        timestamps = list(LRC_LINE_RE.finditer(line))
        if not timestamps:
            continue
        lyric_text = line[timestamps[-1].end() :].strip()
        if not lyric_text:
            continue
        for match in timestamps:
            minutes = int(match.group(1))
            seconds = float(match.group(2))
            entries.append((int((minutes * 60 + seconds) * 1000), lyric_text))
    entries.sort(key=lambda item: item[0])
    return entries


def _extract_lyrics_payload(data: dict[str, Any]) -> dict[str, Any]:
    synced_raw = data.get("syncedLyrics") or ""
    plain_raw = (data.get("plainLyrics") or "").strip() or None
    return {
        "synced": _parse_lrc(synced_raw) if isinstance(synced_raw, str) else [],
        "plain": plain_raw if isinstance(plain_raw, str) else None,
        "instrumental": bool(data.get("instrumental")),
    }


def _pick_best_lrclib_result(items: list[dict[str, Any]], duration_s: int) -> dict[str, Any] | None:
    usable = [
        item
        for item in items
        if isinstance(item, dict)
        and (item.get("syncedLyrics") or item.get("plainLyrics") or item.get("instrumental"))
    ]
    if not usable:
        return None

    def _sort_key(item: dict[str, Any]) -> tuple[int, float]:
        has_synced = 0 if item.get("syncedLyrics") else 1
        item_dur = item.get("duration")
        if duration_s > 0 and isinstance(item_dur, (int, float)):
            diff = abs(float(item_dur) - duration_s)
        else:
            diff = 0.0
        return (has_synced, diff)

    return min(usable, key=_sort_key)


async def fetch_lyrics(track: Track) -> dict[str, Any]:
    cached = lyrics_cache.get(track.identifier)
    if cached is not None:
        return cached

    clean_title = _clean_track_text(track.title)
    clean_artist = _clean_artist(track.author)
    duration_s = int(track.length_ms / 1000) if track.length_ms > 0 else 0

    candidates: list[tuple[str, str]] = []
    if " - " in clean_title:
        part_artist, part_title = clean_title.split(" - ", 1)
        part_artist = _clean_artist(part_artist)
        part_title = part_title.strip()
        if part_title and part_artist:
            candidates.append((part_title, part_artist))
    if clean_title and clean_artist and (clean_title, clean_artist) not in candidates:
        candidates.append((clean_title, clean_artist))

    search_queries: list[str] = []
    for t_name, a_name in candidates:
        q = f"{t_name} {a_name}".strip()
        if q and q not in search_queries:
            search_queries.append(q)
    if clean_title and clean_title not in search_queries:
        search_queries.append(clean_title)

    empty_payload: dict[str, Any] = {"synced": [], "plain": None, "instrumental": False}
    timeout = aiohttp.ClientTimeout(total=8)
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=LRCLIB_HEADERS) as session:
            for t_name, a_name in candidates:
                params: dict[str, str] = {"track_name": t_name, "artist_name": a_name}
                if duration_s > 0:
                    params["duration"] = str(duration_s)
                async with session.get(f"{LRCLIB_API_URL}/api/get", params=params) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if isinstance(data, dict) and (
                            data.get("syncedLyrics") or data.get("plainLyrics") or data.get("instrumental")
                        ):
                            payload = _extract_lyrics_payload(data)
                            lyrics_cache[track.identifier] = payload
                            return payload

            for query in search_queries:
                async with session.get(f"{LRCLIB_API_URL}/api/search", params={"q": query}) as resp:
                    if resp.status != 200:
                        continue
                    data = await resp.json()
                    if isinstance(data, list):
                        best = _pick_best_lrclib_result(data, duration_s)
                        if best:
                            payload = _extract_lyrics_payload(best)
                            lyrics_cache[track.identifier] = payload
                            return payload
    except Exception as exc:
        print(f"[WARN] Lyrics lookup failed for '{track.title}': {exc}")
        return empty_payload

    lyrics_cache[track.identifier] = empty_payload
    return empty_payload


def _ensure_lyrics_background(player: StoatVoicePlayer, track: Track) -> None:
    if track.identifier in lyrics_cache or track.identifier in lyrics_fetching:
        return
    lyrics_fetching.add(track.identifier)

    async def _task() -> None:
        try:
            await fetch_lyrics(track)
            if (
                player.connected
                and player.current
                and player.current.identifier == track.identifier
                and lyrics_enabled.get(player.server_id)
            ):
                await _update_controller(player)
        finally:
            lyrics_fetching.discard(track.identifier)

    asyncio.create_task(_task())


def format_lyrics_block(track: Track, position_ms: int) -> str:
    entry = lyrics_cache.get(track.identifier)
    if entry is None:
        return "_Loading lyrics..._"

    synced: list[tuple[int, str]] = entry.get("synced") or []
    plain: str | None = entry.get("plain")
    instrumental: bool = bool(entry.get("instrumental"))

    if instrumental and not synced and not plain:
        return "_Instrumental track — no lyrics._"

    if synced:
        idx = -1
        for i, (ts_ms, _text) in enumerate(synced):
            if ts_ms <= position_ms:
                idx = i
            else:
                break

        lines: list[str] = []
        if idx < 0:
            lines.append("_♪ ..._")
            for _ts, text in synced[:2]:
                lines.append(f"_{text}_")
        else:
            if idx > 0:
                lines.append(f"_{synced[idx - 1][1]}_")
            lines.append(f"**{synced[idx][1]}**")
            if idx + 1 < len(synced):
                lines.append(f"_{synced[idx + 1][1]}_")
        return "\n".join(lines)

    if plain:
        snippet_lines = [ln.strip() for ln in plain.splitlines() if ln.strip()][:8]
        snippet = "\n".join(snippet_lines)
        if len(snippet) > 500:
            snippet = snippet[:497].rstrip() + "..."
        return f"_Unsynced lyrics:_\n{snippet}"

    return "_No lyrics found for this track._"


# -----------------------------------------
# formatting & embed helpers
# -----------------------------------------
def fmt_seconds(seconds: int) -> str:
    m, s = divmod(max(0, seconds), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def progress_bar(elapsed: int, total: int, size: int = 16) -> str:
    if total <= 0:
        return "> LIVE"
    ratio = min(max(elapsed / total, 0.0), 1.0)
    filled = int(ratio * size)
    return "#" * filled + "-" * (size - filled)


def parse_timestamp(raw: str, current_sec: int = 0) -> int | None:
    """
    Parse a seek timestamp like '90', '1:30', '1:02:30', '+15', '-10', or '+1:30'.
    Returns target seconds or None if invalid.
    """
    text = raw.strip()
    if not text:
        return None

    sign = 0
    if text[0] == "+":
        sign = 1
        text = text[1:].strip()
    elif text[0] == "-":
        sign = -1
        text = text[1:].strip()

    if not text:
        return None

    parts = text.split(":")
    if len(parts) > 3:
        return None
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None

    if any(n < 0 for n in nums):
        return None

    if len(nums) == 1:
        offset = nums[0]
    elif len(nums) == 2:
        offset = nums[0] * 60 + nums[1]
    else:
        offset = nums[0] * 3600 + nums[1] * 60 + nums[2]

    if sign == 1:
        return max(0, current_sec + offset)
    if sign == -1:
        return max(0, current_sec - offset)
    return offset


async def build_now_playing_announcement(track: Track) -> tuple[str | None, dict[str, Any]]:
    """Build a 'Now playing: ...' announcement embed with the song's cover image attached."""
    dur = fmt_seconds(int(track.length_ms / 1000)) if track.length_ms > 0 else "LIVE"
    embed: dict[str, Any] = {
        "title": f"🎵 Now playing: {track.title}",
        "description": f"**Artist:** {track.author or 'Unknown'} · **Duration:** `{dur}`",
        "colour": "#FFB6C1",
    }
    if track.webpage_url:
        embed["url"] = track.webpage_url

    content: str | None = f"🎵 Now playing: **{track.title}**"
    if track.artwork:
        media_id = await client.upload_image_from_url(track.artwork)
        if media_id:
            embed["media"] = media_id
        else:
            embed["icon_url"] = track.artwork
            content = f"🎵 Now playing: **{track.title}**\n{track.artwork}"

    return content, embed


async def send_now_playing_announcement(player: StoatVoicePlayer, track: Track) -> None:
    channel_id = invoke_channels.get(player.server_id) or player.channel_id
    if not channel_id:
        return
    try:
        content, embed = await build_now_playing_announcement(track)
        await client.send_message(channel_id, content=content, embeds=[embed])
    except StoatHTTPError as exc:
        print(f"[WARN] Could not send Now Playing announcement: {exc}")


def build_embed(player: StoatVoicePlayer) -> dict[str, Any] | None:
    track = player.current
    if not track:
        return None

    pos = int(player.position_ms / 1000)
    dur = int(track.length_ms / 1000)
    vol = volumes.get(player.server_id, player.volume)
    state_icon = "⏸️ Paused" if player.paused else "▶️ Playing"
    loop_label = "🔁 On" if player.loop else "➡️ Off"
    show_lyrics = lyrics_enabled.get(player.server_id, False)
    lyrics_label = "🎤 On" if show_lyrics else "Off"
    troll_suffix = " · **Troll:** 🤡 On" if player.troll else ""

    lines = [
        f"**{track.title}**",
        "",
        f"`{progress_bar(pos, dur)}`  {fmt_seconds(pos)} / {fmt_seconds(dur)}",
        "",
        f"**Artist:** {track.author or 'Unknown'}",
        f"**Duration:** {fmt_seconds(dur)} · **Status:** {state_icon}",
        f"**Loop:** {loop_label} · **Volume:** {vol:.2f} · **Lyrics:** {lyrics_label}{troll_suffix}",
    ]
    if show_lyrics:
        lines.extend(["", "**Lyrics:**", format_lyrics_block(track, player.position_ms)])
    lines.extend(["", "_LumiTunes · powered by LiveKit 🌸_"])
    description = "\n".join(lines)

    embed: dict[str, Any] = {
        "title": "🎵 LumiTunes",
        "description": description,
        "colour": "#FFB6C1",
    }
    if track.webpage_url:
        embed["url"] = track.webpage_url
    if track.artwork:
        embed["icon_url"] = track.artwork
    return embed


def build_controls_interactions() -> dict[str, Any]:
    return {
        "reactions": CONTROL_REACTIONS,
        "restrict_reactions": True,
    }


async def reply_text(channel_id: str, message_id: str | None, content: str) -> None:
    replies = [{"id": message_id, "mention": False}] if message_id else None
    try:
        await client.send_message(channel_id, content, replies=replies)
    except StoatHTTPError as exc:
        print(f"[WARN] Failed to send reply in {channel_id}: {exc}")


async def cleanup_server(server_id: str) -> None:
    task = controller_tasks.pop(server_id, None)
    if task and not task.done():
        task.cancel()

    play_history.pop(server_id, None)
    history_index.pop(server_id, None)
    invoke_channels.pop(server_id, None)
    players.pop(server_id, None)

    controller_ref = controller_messages.pop(server_id, None)
    if controller_ref:
        ch_id, msg_id = controller_ref
        try:
            await client.edit_message(
                ch_id,
                msg_id,
                embeds=[
                    {
                        "title": "🎵 LumiTunes",
                        "description": "⏹️ Playback stopped.",
                        "colour": "#95A5A6",
                    }
                ],
            )
        except StoatHTTPError:
            pass


# -----------------------------------------
# status rotation loop :D
# -----------------------------------------
async def rotate_status_loop() -> None:
    global last_status
    await client.wait_until_ready()
    while True:
        try:
            lines = load_status_lines()
            choices = [line for line in lines if line != last_status] or lines
            chosen = random.choice(choices)
            last_status = chosen
            await client.edit_status(text=chosen, presence="Online")
        except Exception as exc:
            print(f"[WARN] Status update failed: {exc}")
        await asyncio.sleep(STATUS_UPDATE_INTERVAL)


# -----------------------------------------
# controller loop :3
# -----------------------------------------
async def _update_controller(player: StoatVoicePlayer) -> None:
    sid = player.server_id
    channel_id = invoke_channels.get(sid)
    if not channel_id:
        return

    embed = build_embed(player)
    if not embed:
        return

    existing = controller_messages.get(sid)
    if existing:
        existing_ch, existing_msg = existing
        try:
            await client.edit_message(existing_ch, existing_msg, embeds=[embed])
            return
        except StoatHTTPError as exc:
            if exc.status == 404:
                controller_messages.pop(sid, None)
            else:
                return

    try:
        sent = await client.send_message(
            channel_id,
            embeds=[embed],
            interactions=build_controls_interactions(),
        )
        if isinstance(sent, dict) and sent.get("_id"):
            controller_messages[sid] = (channel_id, sent["_id"])
    except StoatHTTPError as exc:
        print(f"[WARN] Could not send controller message: {exc}")


async def start_controller_loop(player: StoatVoicePlayer) -> None:
    sid = player.server_id
    old_task = controller_tasks.get(sid)
    if old_task and not old_task.done():
        old_task.cancel()

    async def _loop() -> None:
        while player.connected and player.current:
            await _update_controller(player)
            await asyncio.sleep(2 if lyrics_enabled.get(sid) else 5)

    controller_tasks[sid] = asyncio.create_task(_loop())


# -----------------------------------------
# player callbacks & voice helpers
# -----------------------------------------
async def on_track_start(player: StoatVoicePlayer, track: Track) -> None:
    sid = player.server_id
    history = play_history.setdefault(sid, [])
    index = history_index.get(sid, -1)

    if 0 <= index < len(history) and history[index].identifier == track.identifier:
        pass
    else:
        if 0 <= index < len(history) - 1:
            del history[index + 1 :]
        if not history or history[-1].identifier != track.identifier:
            history.append(track)
        history_index[sid] = len(history) - 1

    if lyrics_enabled.get(sid):
        _ensure_lyrics_background(player, track)
    await send_now_playing_announcement(player, track)
    await start_controller_loop(player)


async def on_track_error(player: StoatVoicePlayer, track: Track, exc: Exception) -> None:
    channel_id = invoke_channels.get(player.server_id) or player.channel_id
    if not channel_id:
        return
    try:
        await client.send_message(
            channel_id,
            f"Couldn't play **{track.title}** (·•᷄∩•᷅ )\n`{exc}`",
        )
    except StoatHTTPError:
        pass


async def on_track_end(player: StoatVoicePlayer, _track: Track) -> None:
    if not player.current and not player.queue:
        task = controller_tasks.pop(player.server_id, None)
        if task and not task.done():
            task.cancel()


def resolve_user_vc(user_id: str, channel_id: str, server_id: str | None) -> str | None:
    vc_id = client.get_user_voice_channel(user_id, server_id)
    if vc_id:
        return vc_id
    # Fallback: in Stoat, voice channels have their own built-in text chat
    if client.is_voice_channel(channel_id):
        return channel_id
    return None


def check_same_vc(user_id: str, channel_id: str, player: StoatVoicePlayer) -> bool:
    vc_id = client.get_user_voice_channel(user_id, player.server_id)
    if vc_id:
        return vc_id == player.channel_id
    # If voice state wasn't tracked, allow commands sent inside the player's own voice channel chat
    return channel_id == player.channel_id


async def ensure_player(
    user_id: str,
    channel_id: str,
    server_id: str,
    message_id: str | None,
) -> StoatVoicePlayer | None:
    vc_id = resolve_user_vc(user_id, channel_id, server_id)
    if not vc_id:
        await reply_text(
            channel_id,
            message_id,
            "You need to be in a voice channel first (or run `!l play` inside a voice channel's chat).",
        )
        return None

    player = players.get(server_id)
    if player and player.connected:
        if player.channel_id != vc_id:
            await reply_text(channel_id, message_id, "You need to be in the same voice channel as me.")
            return None
        return player

    try:
        livekit_url, lk_token = await client.join_call(vc_id)
        player = StoatVoicePlayer(
            server_id=server_id,
            channel_id=vc_id,
            on_track_start=on_track_start,
            on_track_end=on_track_end,
            on_track_error=on_track_error,
            volume=volumes.get(server_id, 1.0),
        )
        await player.connect(livekit_url, lk_token)
        players[server_id] = player
        return player
    except Exception as exc:
        await reply_text(channel_id, message_id, f"Couldn't join voice channel (·•᷄∩•᷅ )\n`{exc}`")
        return None


# -----------------------------------------
# shared control actions (commands & reactions)
# -----------------------------------------
async def action_toggle_pause(player: StoatVoicePlayer) -> str:
    was_paused = player.paused
    await player.set_paused(not was_paused)
    await _update_controller(player)
    return "▶️ Resumed" if was_paused else "⏸️ Paused"


async def action_back(player: StoatVoicePlayer) -> str:
    sid = player.server_id
    history = play_history.get(sid, [])
    index = history_index.get(sid, 0)

    if index <= 0:
        return "No previous song available."

    index -= 1
    history_index[sid] = index
    previous = history[index]
    previous.stream_url = None  # ensure fresh URL
    await player.play(previous)
    return f"⏮️ Going back to **{previous.title}**"


async def action_skip(player: StoatVoicePlayer) -> str:
    sid = player.server_id
    history = play_history.get(sid, [])
    index = history_index.get(sid, -1)

    if 0 <= index < len(history) - 1:
        index += 1
        history_index[sid] = index
        nxt = history[index]
        nxt.stream_url = None
        await player.play(nxt)
    else:
        await player.skip()
    return "⏭️ Skipped."


async def action_toggle_loop(player: StoatVoicePlayer) -> str:
    player.loop = not player.loop
    await _update_controller(player)
    return f"🔁 Loop: **{'Enabled' if player.loop else 'Disabled'}**"


async def cmd_troll(channel_id: str, message_id: str, user_id: str, server_id: str, args: str) -> None:
    player = players.get(server_id)
    if not player or not player.connected:
        await reply_text(channel_id, message_id, "No active player.")
        return
    if not check_same_vc(user_id, channel_id, player):
        await reply_text(channel_id, message_id, "Join my voice channel first.")
        return

    arg = args.strip().lower()
    if arg in ("on", "enable", "true"):
        new_state = True
    elif arg in ("off", "disable", "false"):
        new_state = False
    elif not arg:
        new_state = not player.troll
    else:
        await reply_text(channel_id, message_id, f"Usage: `{PREFIX} troll [on|off]`")
        return

    await player.set_troll(new_state)
    await _update_controller(player)
    if new_state:
        await reply_text(channel_id, message_id, "🤡 Troll mode: **Enabled** (speed & pitch wobble on!)")
    else:
        await reply_text(channel_id, message_id, "🤡 Troll mode: **Disabled** (back to normal!)")


async def action_stop(player: StoatVoicePlayer) -> str:
    sid = player.server_id
    await player.disconnect()
    await cleanup_server(sid)
    return "⏹️ Disconnected."


# -----------------------------------------
# command handlers (!l <command>)
# -----------------------------------------
async def cmd_play(channel_id: str, message_id: str, user_id: str, server_id: str, query: str) -> None:
    if not query:
        await reply_text(channel_id, message_id, f"Usage: `{PREFIX} play <song name or URL>`")
        return

    player = await ensure_player(user_id, channel_id, server_id, message_id)
    if not player:
        return

    invoke_channels[server_id] = channel_id

    try:
        playlist_name, tracks = await search_tracks(query)
    except Exception as exc:
        await reply_text(channel_id, message_id, f"Couldn't find that song (·•᷄∩•᷅ )\n`{exc}`")
        return

    if not tracks:
        await reply_text(channel_id, message_id, "No results found for that query.")
        return

    if playlist_name:
        player.queue.extend(tracks)
        if not player.current:
            first = player.queue.pop(0)
            await player.play(first)
            await reply_text(
                channel_id,
                message_id,
                f"📋 Queued playlist **{playlist_name}** ({len(tracks)} tracks).",
            )
        else:
            await reply_text(
                channel_id,
                message_id,
                f"📋 Queued playlist **{playlist_name}** - {len(tracks)} tracks.",
            )
    else:
        track = tracks[0]
        if player.current:
            player.queue.append(track)
            await reply_text(channel_id, message_id, f"📋 Added to queue: **{track.title}**")
        else:
            # on_track_start posts the 'Now playing' announcement with cover image
            await player.play(track)


async def cmd_queue(channel_id: str, message_id: str, server_id: str) -> None:
    player = players.get(server_id)
    if not player or not player.queue:
        await reply_text(channel_id, message_id, "The queue is empty.")
        return

    lines: list[str] = []
    for i, track in enumerate(player.queue[:10], start=1):
        dur = fmt_seconds(int(track.length_ms / 1000))
        lines.append(f"**{i}.** {track.title} — _{track.author}_ · `{dur}`")

    remaining = len(player.queue) - 10
    if remaining > 0:
        lines.append(f"\n_...and {remaining} more_")

    await client.send_message(
        channel_id,
        embeds=[
            {
                "title": "📋 Queue",
                "description": "\n".join(lines),
                "colour": "#9B59B6",
            }
        ],
        replies=[{"id": message_id, "mention": False}],
    )


async def cmd_remove(channel_id: str, message_id: str, user_id: str, server_id: str, args: str) -> None:
    player = players.get(server_id)
    if not player or not player.queue:
        await reply_text(channel_id, message_id, "The queue is empty.")
        return
    if not check_same_vc(user_id, channel_id, player):
        await reply_text(channel_id, message_id, "Join my voice channel first.")
        return

    try:
        position = int(args.strip())
    except ValueError:
        await reply_text(channel_id, message_id, f"Usage: `{PREFIX} remove <position>`")
        return

    idx = position - 1
    if idx < 0 or idx >= len(player.queue):
        await reply_text(channel_id, message_id, f"No queued track exists at position {position}.")
        return

    removed = player.queue.pop(idx)
    await reply_text(channel_id, message_id, f"🗑️ Removed **{removed.title}** from queue position {position}.")


async def cmd_volume(channel_id: str, message_id: str, user_id: str, server_id: str, args: str) -> None:
    player = players.get(server_id)
    if not player:
        await reply_text(channel_id, message_id, "No active player.")
        return
    if not check_same_vc(user_id, channel_id, player):
        await reply_text(channel_id, message_id, "Join my voice channel first.")
        return

    try:
        level = float(args.strip())
    except ValueError:
        await reply_text(channel_id, message_id, f"Usage: `{PREFIX} volume <0.0 - 1.0>`")
        return

    if not 0.0 <= level <= 1.0:
        await reply_text(channel_id, message_id, "Volume must be between `0` and `1` (e.g. `0.5`).")
        return

    volumes[server_id] = level
    await player.set_volume(level)
    await _update_controller(player)
    await reply_text(channel_id, message_id, f"🔊 Volume set to **{level:.2f}**.")


async def cmd_seek(channel_id: str, message_id: str, user_id: str, server_id: str, args: str) -> None:
    player = players.get(server_id)
    if not player or not player.current:
        await reply_text(channel_id, message_id, "Nothing is playing right now.")
        return
    if not check_same_vc(user_id, channel_id, player):
        await reply_text(channel_id, message_id, "Join my voice channel first.")
        return

    current_sec = int(player.position_ms / 1000)
    target = parse_timestamp(args, current_sec=current_sec)
    if target is None:
        await reply_text(
            channel_id,
            message_id,
            f"Usage: `{PREFIX} seek <time>` (e.g. `1:30`, `90`, `1:02:30`, `+15`, `-10`)",
        )
        return

    try:
        actual = await player.seek(target)
    except Exception as exc:
        await reply_text(channel_id, message_id, f"Couldn't seek that track (·•᷄∩•᷅ )\n`{exc}`")
        return

    await _update_controller(player)
    dur_str = fmt_seconds(int(player.current.length_ms / 1000)) if player.current.length_ms > 0 else "LIVE"
    await reply_text(channel_id, message_id, f"⏩ Seeked to **{fmt_seconds(int(actual))}** / `{dur_str}`.")


async def cmd_nowplaying(channel_id: str, message_id: str, server_id: str) -> None:
    player = players.get(server_id)
    if not player or not player.current:
        await reply_text(channel_id, message_id, "Nothing is playing right now.")
        return

    embed = build_embed(player)
    if not embed:
        return

    sent = await client.send_message(
        channel_id,
        embeds=[embed],
        replies=[{"id": message_id, "mention": False}],
        interactions=build_controls_interactions(),
    )
    if isinstance(sent, dict) and sent.get("_id"):
        controller_messages[server_id] = (channel_id, sent["_id"])
        invoke_channels[server_id] = channel_id


async def cmd_lyrics(channel_id: str, message_id: str, server_id: str, args: str) -> None:
    arg = args.strip().lower()
    if arg in ("on", "enable", "true"):
        new_state = True
    elif arg in ("off", "disable", "false"):
        new_state = False
    elif not arg:
        new_state = not lyrics_enabled.get(server_id, False)
    else:
        await reply_text(channel_id, message_id, f"Usage: `{PREFIX} lyrics [on|off]`")
        return

    lyrics_enabled[server_id] = new_state
    player = players.get(server_id)
    if player and player.current:
        if new_state:
            data = await fetch_lyrics(player.current)
            await _update_controller(player)
            has_any = bool(data.get("synced") or data.get("plain") or data.get("instrumental"))
            if has_any:
                await reply_text(channel_id, message_id, "🎤 Lyrics: **Enabled**.")
            else:
                await reply_text(
                    channel_id,
                    message_id,
                    "🎤 Lyrics: **Enabled** (no lyrics found for the current track).",
                )
        else:
            await _update_controller(player)
            await reply_text(channel_id, message_id, "🎤 Lyrics: **Disabled**.")
    else:
        status = "**Enabled** (will show when a song plays)." if new_state else "**Disabled**."
        await reply_text(channel_id, message_id, f"🎤 Lyrics: {status}")


async def cmd_pet(channel_id: str, message_id: str, user_id: str, server_id: str) -> None:
    player = players.get(server_id)
    if PURR_SOUND_PATH and Path(PURR_SOUND_PATH).is_file() and player and player.connected:
        if not check_same_vc(user_id, channel_id, player):
            await reply_text(channel_id, message_id, "Join my voice channel first! :3")
            return
        try:
            await player.play_sfx(PURR_SOUND_PATH)
        except Exception as exc:
            await reply_text(channel_id, message_id, f"Couldn't play the purr sound (·•᷄∩•᷅ )\n`{exc}`")
            return

    await reply_text(channel_id, message_id, "purrrrr~ 🐱🌸")


async def cmd_cat(channel_id: str, message_id: str) -> None:
    url = "https://api.thecatapi.com/v1/images/search?mime_types=gif"
    headers = {"x-api-key": CAT_API_KEY} if CAT_API_KEY else {}

    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            async with session.get(url, headers=headers) as resp:
                if resp.status != 200:
                    await reply_text(channel_id, message_id, "The cat delivery truck broke down (·•᷄∩•᷅ )")
                    return
                data = await resp.json()

        if not data or "url" not in data[0]:
            await reply_text(channel_id, message_id, "Couldn't find a cat GIF right now :c")
            return

        gif_url = data[0]["url"]
        await client.send_message(
            channel_id,
            content=f"🐱 {gif_url}",
            embeds=[
                {
                    "title": "🐱",
                    "description": "_LumiTunes · cat photo side of the internet 🌸_",
                    "colour": "#FFB6C1",
                    "url": gif_url,
                }
            ],
            replies=[{"id": message_id, "mention": False}],
        )
    except Exception as exc:
        await reply_text(channel_id, message_id, f"Something went wrong fetching a kitty (·•᷄∩•᷅ )\n`{exc}`")


def list_local_femboy_images() -> list[Path]:
    """Return supported image files from FEMBOYS_DIR, <repo>/femboys, or /femboys."""
    candidates: list[Path] = []
    if FEMBOYS_DIR_ENV:
        candidates.append(Path(FEMBOYS_DIR_ENV))
    else:
        candidates.extend([ROOT_DIR / "femboys", Path("/femboys")])

    for folder in candidates:
        if folder.is_dir():
            files = [p for p in folder.iterdir() if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS]
            if files:
                return files
    return []


async def _send_local_femboy(channel_id: str, message_id: str, local_files: list[Path]) -> bool:
    chosen = random.choice(local_files)
    try:
        raw = await asyncio.to_thread(chosen.read_bytes)
        ctype = mimetypes.guess_type(chosen.name)[0] or "image/jpeg"
        attachment_id = await client.upload_file(raw, filename=chosen.name, content_type=ctype)
        await client.send_message(
            channel_id,
            embeds=[
                {
                    "title": "✨ Femboy",
                    "description": f"_LumiTunes · local `{chosen.name}` 🌸_",
                    "colour": "#FFB6C1",
                    "media": attachment_id,
                }
            ],
            replies=[{"id": message_id, "mention": False}],
        )
        return True
    except Exception as exc:
        print(f"[WARN] Failed to send local femboy image '{chosen}': {exc}")
        return False


async def _send_api_femboy(channel_id: str, message_id: str, query: str) -> bool:
    api_url = f"{FEMBOY_API_URL}/api/{quote(query, safe='')}"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            async with session.get(api_url) as resp:
                if resp.status != 200:
                    return False
                data = await resp.json()

        if not isinstance(data, dict) or data.get("error") or not data.get("url"):
            return False

        img_url = str(data["url"])
        source_url = data.get("source")
        description = f"_Query: `{query}` · FemboyFinder 🌸_"
        if source_url:
            description = f"[Source]({source_url})\n{description}"

        embed: dict[str, Any] = {
            "title": "✨ Femboy",
            "description": description,
            "colour": "#FFB6C1",
            "url": source_url or img_url,
        }
        content: str | None = None
        media_id = await client.upload_image_from_url(img_url)
        if media_id:
            embed["media"] = media_id
        else:
            embed["icon_url"] = img_url
            content = img_url

        await client.send_message(
            channel_id,
            content=content,
            embeds=[embed],
            replies=[{"id": message_id, "mention": False}],
        )
        return True
    except Exception as exc:
        print(f"[WARN] FemboyFinder API request failed ({api_url}): {exc}")
        return False


async def cmd_femboy(channel_id: str, message_id: str, args: str) -> None:
    query = args.strip()
    local_files = list_local_femboy_images()

    # Specific tag queries always hit the API first
    if query:
        if await _send_api_femboy(channel_id, message_id, query):
            return
        await reply_text(channel_id, message_id, f"Couldn't find anything for `{query}` via FemboyFinder (·•᷄∩•᷅ )")
        return

    # No query: randomly choose between local /femboys and FemboyFinder API, falling back to the other
    api_query = FEMBOY_DEFAULT_QUERY or "femboy"
    if local_files:
        if random.random() < 0.5:
            if await _send_local_femboy(channel_id, message_id, local_files):
                return
            if await _send_api_femboy(channel_id, message_id, api_query):
                return
        else:
            if await _send_api_femboy(channel_id, message_id, api_query):
                return
            if await _send_local_femboy(channel_id, message_id, local_files):
                return
    else:
        if await _send_api_femboy(channel_id, message_id, api_query):
            return

    await reply_text(
        channel_id,
        message_id,
        "Couldn't fetch an image from FemboyFinder or the local `femboys` folder (·•᷄∩•᷅ )",
    )


async def cmd_help(channel_id: str, message_id: str) -> None:
    description = "\n".join(
        [
            f"`{PREFIX} play <query or URL>` — Play a song or playlist",
            f"`{PREFIX} queue` — Show the current queue",
            f"`{PREFIX} remove <position>` — Remove a queued track",
            f"`{PREFIX} volume <0.0 - 1.0>` — Set playback volume",
            f"`{PREFIX} seek <time>` — Seek to a timestamp (e.g. `1:30`, `90`, `+15`, `-10`)",
            f"`{PREFIX} nowplaying` — Show the current track & controls",
            f"`{PREFIX} pause` / `{PREFIX} resume` — Pause or resume playback",
            f"`{PREFIX} loop` — Toggle looping the current track",
            f"`{PREFIX} lyrics [on|off]` — Toggle live lyrics on the player",
            f"`{PREFIX} troll [on|off]` — Toggle chaotic speed & pitch wobble",
            f"`{PREFIX} skip` — Skip the current track",
            f"`{PREFIX} back` — Go back to the previous song",
            f"`{PREFIX} stop` — Stop playback and disconnect",
            f"`{PREFIX} pet` — purrr~ :3",
            f"`{PREFIX} cat` — Send a random cat GIF",
            f"`{PREFIX} femboy [query]` — Send a random image from FemboyFinder or local `femboys/`",
        ]
    )
    await client.send_message(
        channel_id,
        embeds=[
            {
                "title": "🎵 LumiTunes Commands",
                "description": description,
                "colour": "#FFB6C1",
            }
        ],
        replies=[{"id": message_id, "mention": False}],
    )


# -----------------------------------------
# gateway event handlers
# -----------------------------------------
@client.event
async def on_ready() -> None:
    global status_task
    username = client.me.get("username", "LumiTunes") if client.me else "LumiTunes"
    print(f"[OK] Logged in to Stoat as {username} (ID: {client.user_id})")

    if status_task is None or status_task.done():
        status_task = asyncio.create_task(rotate_status_loop())


@client.event
async def on_voice_leave(channel_id: str | None, user_id: str) -> None:
    if client.user_id and user_id == client.user_id and channel_id:
        server_id = client.get_channel_server_id(channel_id)
        if server_id and server_id in players:
            player = players[server_id]
            if player.channel_id == channel_id:
                await player.disconnect()
                await cleanup_server(server_id)


@client.event
async def on_message_react(event: dict[str, Any]) -> None:
    user_id = event.get("user_id")
    msg_id = event.get("id")
    channel_id = event.get("channel_id")
    emoji = event.get("emoji_id")

    if not user_id or not msg_id or not channel_id or not emoji:
        return
    if client.is_bot_user(user_id):
        return
    if emoji not in CONTROL_REACTIONS:
        return

    server_id = None
    for sid, ref in controller_messages.items():
        if ref == (channel_id, msg_id):
            server_id = sid
            break

    if not server_id:
        return

    # Attempt to remove user's reaction so the emoji control stays reusable
    try:
        await client.remove_reaction(channel_id, msg_id, emoji, user_id=user_id)
    except StoatHTTPError:
        pass

    player = players.get(server_id)
    if not player or not player.connected:
        await client.send_message(channel_id, "No active player.")
        return

    if not check_same_vc(user_id, channel_id, player):
        await client.send_message(channel_id, "Join my voice channel first.")
        return

    if emoji == "⏯️":
        if not player.current:
            await client.send_message(channel_id, "No active player.")
            return
        feedback = await action_toggle_pause(player)
    elif emoji == "⏮️":
        feedback = await action_back(player)
    elif emoji == "⏭️":
        if not player.current:
            await client.send_message(channel_id, "Nothing to skip.")
            return
        feedback = await action_skip(player)
    elif emoji == "🔁":
        feedback = await action_toggle_loop(player)
    elif emoji == "⏹️":
        feedback = await action_stop(player)
    else:
        return

    await client.send_message(channel_id, feedback)


@client.event
async def on_message(message: dict[str, Any]) -> None:
    author_id = message.get("author")
    channel_id = message.get("channel")
    message_id = message.get("_id")
    content = message.get("content")

    if not author_id or not channel_id or not message_id:
        return
    if client.is_bot_user(author_id):
        return

    # Handle !l prefix commands
    if isinstance(content, str):
        stripped = content.strip()
        lower = stripped.lower()
        if lower == PREFIX or lower.startswith(f"{PREFIX} "):
            rest = stripped[len(PREFIX) :].strip()
            parts = rest.split(maxsplit=1)
            cmd = parts[0].lower() if parts else "help"
            args = parts[1].strip() if len(parts) > 1 else ""

            server_id = client.get_channel_server_id(channel_id)
            if not server_id:
                try:
                    ch_info = await client.fetch_channel(channel_id)
                    server_id = ch_info.get("server")
                except StoatHTTPError:
                    server_id = None

            if cmd == "help":
                await cmd_help(channel_id, message_id)
                return
            if cmd == "cat":
                await cmd_cat(channel_id, message_id)
                return
            if cmd == "femboy":
                await cmd_femboy(channel_id, message_id, args)
                return

            if not server_id:
                await reply_text(channel_id, message_id, "Music commands can only be used inside a server!")
                return

            if cmd == "play":
                await cmd_play(channel_id, message_id, author_id, server_id, args)
            elif cmd == "queue":
                await cmd_queue(channel_id, message_id, server_id)
            elif cmd == "remove":
                await cmd_remove(channel_id, message_id, author_id, server_id, args)
            elif cmd == "volume":
                await cmd_volume(channel_id, message_id, author_id, server_id, args)
            elif cmd == "seek":
                await cmd_seek(channel_id, message_id, author_id, server_id, args)
            elif cmd in ("nowplaying", "np"):
                await cmd_nowplaying(channel_id, message_id, server_id)
            elif cmd == "lyrics":
                await cmd_lyrics(channel_id, message_id, server_id, args)
            elif cmd == "troll":
                await cmd_troll(channel_id, message_id, author_id, server_id, args)
            elif cmd == "pause":
                player = players.get(server_id)
                if not player or not player.current:
                    await reply_text(channel_id, message_id, "Nothing is playing right now.")
                elif not check_same_vc(author_id, channel_id, player):
                    await reply_text(channel_id, message_id, "Join my voice channel first.")
                else:
                    await player.set_paused(True)
                    await _update_controller(player)
                    await reply_text(channel_id, message_id, "⏸️ Paused.")
            elif cmd == "resume":
                player = players.get(server_id)
                if not player or not player.current:
                    await reply_text(channel_id, message_id, "Nothing is playing right now.")
                elif not check_same_vc(author_id, channel_id, player):
                    await reply_text(channel_id, message_id, "Join my voice channel first.")
                else:
                    await player.set_paused(False)
                    await _update_controller(player)
                    await reply_text(channel_id, message_id, "▶️ Resumed.")
            elif cmd == "loop":
                player = players.get(server_id)
                if not player:
                    await reply_text(channel_id, message_id, "No active player.")
                elif not check_same_vc(author_id, channel_id, player):
                    await reply_text(channel_id, message_id, "Join my voice channel first.")
                else:
                    await reply_text(channel_id, message_id, await action_toggle_loop(player))
            elif cmd == "skip":
                player = players.get(server_id)
                if not player or not player.current:
                    await reply_text(channel_id, message_id, "Nothing to skip.")
                elif not check_same_vc(author_id, channel_id, player):
                    await reply_text(channel_id, message_id, "Join my voice channel first.")
                else:
                    await reply_text(channel_id, message_id, await action_skip(player))
            elif cmd == "back":
                player = players.get(server_id)
                if not player:
                    await reply_text(channel_id, message_id, "Nothing is playing.")
                elif not check_same_vc(author_id, channel_id, player):
                    await reply_text(channel_id, message_id, "Join my voice channel first.")
                else:
                    await reply_text(channel_id, message_id, await action_back(player))
            elif cmd == "stop":
                player = players.get(server_id)
                if player:
                    if not check_same_vc(author_id, channel_id, player):
                        await reply_text(channel_id, message_id, "Join my voice channel first.")
                        return
                    await reply_text(channel_id, message_id, await action_stop(player))
                else:
                    await reply_text(channel_id, message_id, "⏹️ Disconnected.")
            elif cmd in ("pet", "meow"):
                await cmd_pet(channel_id, message_id, author_id, server_id)
            else:
                await reply_text(
                    channel_id,
                    message_id,
                    f"Unknown command `{cmd}`. Try `{PREFIX} help` :3",
                )
            return

    # Respond when someone says "I love you LumiTunes" anywhere in a message
    if isinstance(content, str) and "i love you lumitunes" in content.lower():
        await reply_text(channel_id, message_id, random.choice(LOVE_REPLY_LINES))
        return

    # Random cat sound when someone replies to a message sent by LumiTunes
    replies = message.get("replies") or []
    if replies and client.user_id:
        for ref_id in replies:
            try:
                replied_msg = await client.fetch_message(channel_id, ref_id)
            except StoatHTTPError:
                continue
            if isinstance(replied_msg, dict) and replied_msg.get("author") == client.user_id:
                if isinstance(content, str) and "i love you" in content.lower():
                    await reply_text(channel_id, message_id, random.choice(LOVE_REPLY_LINES))
                else:
                    await reply_text(channel_id, message_id, random.choice(REPLY_LINES))
                break


# -----------------------------------------
# entrypoint
# -----------------------------------------
async def main() -> None:
    if not TOKEN:
        raise RuntimeError("STOAT_TOKEN is missing from .env!")
    try:
        await client.start()
    finally:
        for player in list(players.values()):
            await player.disconnect()
        await client.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[INFO] LumiTunes shutting down...")
