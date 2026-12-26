# -*- coding: utf-8 -*-
"""
LumiTunes - Stoat Music Bot
Streams audio directly into Stoat's LiveKit voice channels using yt-dlp + FFmpeg.
"""

from __future__ import annotations

import asyncio
import os
import random
from pathlib import Path
from typing import Any

import aiohttp
from dotenv import load_dotenv

from audio_player import StoatVoicePlayer, Track, search_tracks
from stoat_client import StoatClient, StoatHTTPError

load_dotenv()

TOKEN = os.getenv("STOAT_TOKEN")
PREFIX = "!l"
STATUS_FILE = Path(__file__).resolve().parent / "status-lines.txt"
PURR_SOUND_PATH = (os.getenv("PURR_SOUND_PATH") or "").strip()
CAT_API_KEY = (os.getenv("CAT_API_KEY") or "").strip()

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


def build_embed(player: StoatVoicePlayer) -> dict[str, Any] | None:
    track = player.current
    if not track:
        return None

    pos = int(player.position_ms / 1000)
    dur = int(track.length_ms / 1000)
    vol = volumes.get(player.server_id, player.volume)
    state_icon = "⏸️ Paused" if player.paused else "▶️ Playing"
    loop_label = "🔁 On" if player.loop else "➡️ Off"

    description = "\n".join(
        [
            f"**{track.title}**",
            "",
            f"`{progress_bar(pos, dur)}`  {fmt_seconds(pos)} / {fmt_seconds(dur)}",
            "",
            f"**Artist:** {track.author or 'Unknown'}",
            f"**Duration:** {fmt_seconds(dur)} · **Status:** {state_icon}",
            f"**Loop:** {loop_label} · **Volume:** {vol:.2f}",
            "",
            "_LumiTunes · powered by LiveKit 🌸_",
        ]
    )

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
# 20s status rotation loop :D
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
        await asyncio.sleep(20)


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
            await asyncio.sleep(5)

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

    await start_controller_loop(player)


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
            msg = f"📋 Queued playlist **{playlist_name}** ({len(tracks)} tracks) · Now playing: **{first.title}**"
        else:
            msg = f"📋 Queued playlist **{playlist_name}** - {len(tracks)} tracks."
    else:
        track = tracks[0]
        if player.current:
            player.queue.append(track)
            msg = f"📋 Added to queue: **{track.title}**"
        else:
            await player.play(track)
            msg = f"🎵 Now playing: **{track.title}**"

    await reply_text(channel_id, message_id, msg)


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


async def cmd_help(channel_id: str, message_id: str) -> None:
    description = "\n".join(
        [
            f"`{PREFIX} play <query or URL>` — Play a song or playlist",
            f"`{PREFIX} queue` — Show the current queue",
            f"`{PREFIX} remove <position>` — Remove a queued track",
            f"`{PREFIX} volume <0.0 - 1.0>` — Set playback volume",
            f"`{PREFIX} nowplaying` — Show the current track & controls",
            f"`{PREFIX} pause` / `{PREFIX} resume` — Pause or resume playback",
            f"`{PREFIX} loop` — Toggle looping the current track",
            f"`{PREFIX} skip` — Skip the current track",
            f"`{PREFIX} back` — Go back to the previous song",
            f"`{PREFIX} stop` — Stop playback and disconnect",
            f"`{PREFIX} pet` — purrr~ :3",
            f"`{PREFIX} cat` — Send a random cat GIF",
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
            elif cmd in ("nowplaying", "np"):
                await cmd_nowplaying(channel_id, message_id, server_id)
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

    # Random cat sound when someone replies to a message sent by LumiTunes
    replies = message.get("replies") or []
    if replies and client.user_id:
        for ref_id in replies:
            try:
                replied_msg = await client.fetch_message(channel_id, ref_id)
            except StoatHTTPError:
                continue
            if isinstance(replied_msg, dict) and replied_msg.get("author") == client.user_id:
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
