# -*- coding: utf-8 -*-
"""
LiveKit + yt-dlp + FFmpeg audio player for Stoat voice channels.
Replaces Wavelink/NodeLink (which only speak Discord's voice protocol).
"""

from __future__ import annotations

import array
import asyncio
import math
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable

import yt_dlp
from livekit import rtc

SAMPLE_RATE = 48000
CHANNELS = 2
SAMPLE_WIDTH = 2  # int16 (s16le)
FRAME_MS = 20
SAMPLES_PER_CHANNEL = int(SAMPLE_RATE * FRAME_MS / 1000)  # 960
SAMPLE_FRAME_BYTES = CHANNELS * SAMPLE_WIDTH  # 4
FRAME_BYTES = SAMPLES_PER_CHANNEL * SAMPLE_FRAME_BYTES  # 3840

try:
    import numpy as _np
except ImportError:  # pragma: no cover
    _np = None


@dataclass
class Track:
    """Represents a resolved or lazily-resolvable audio track."""

    identifier: str
    title: str
    author: str
    length_ms: int
    webpage_url: str
    stream_url: str | None = None
    artwork: str | None = None


def _scale_and_mix_pcm(
    base_pcm: bytes,
    volume: float,
    sfx_pcm: bytes | None = None,
    sfx_volume: float = 1.0,
) -> bytes:
    """Scale 16-bit signed LE PCM by volume and optionally mix an SFX frame over it."""
    if not sfx_pcm and abs(volume - 1.0) < 0.005:
        return base_pcm

    if _np is not None:
        base = _np.frombuffer(base_pcm, dtype=_np.int16).astype(_np.float32) * volume
        if sfx_pcm:
            sfx = _np.frombuffer(sfx_pcm, dtype=_np.int16).astype(_np.float32) * sfx_volume
            if len(sfx) < len(base):
                base[: len(sfx)] += sfx
            else:
                base += sfx[: len(base)]
        return _np.clip(base, -32768, 32767).astype(_np.int16).tobytes()

    base_arr = array.array("h")
    base_arr.frombytes(base_pcm)
    if sys.byteorder != "little":
        base_arr.byteswap()

    sfx_arr: array.array | None = None
    if sfx_pcm:
        sfx_arr = array.array("h")
        sfx_arr.frombytes(sfx_pcm)
        if sys.byteorder != "little":
            sfx_arr.byteswap()

    sfx_len = len(sfx_arr) if sfx_arr else 0
    for i in range(len(base_arr)):
        val = base_arr[i] * volume
        if sfx_arr and i < sfx_len:
            val += sfx_arr[i] * sfx_volume
        if val > 32767:
            val = 32767
        elif val < -32768:
            val = -32768
        base_arr[i] = int(val)

    if sys.byteorder != "little":
        base_arr.byteswap()
    return base_arr.tobytes()


def _resample_stereo_pcm(
    buf: bytearray,
    pos: float,
    rate: float,
    out_frames: int = SAMPLES_PER_CHANNEL,
) -> tuple[bytes, float, int]:
    """
    Linearly resample interleaved stereo s16le PCM from `buf` starting at fractional
    stereo-frame offset `pos` with step `rate`.
    Changes both speed and pitch simultaneously.
    Returns (out_pcm_bytes, new_pos, consumed_input_frames).
    """
    available = len(buf) // SAMPLE_FRAME_BYTES
    if available <= 0:
        return b"\x00" * (out_frames * SAMPLE_FRAME_BYTES), 0.0, 0

    rate = max(0.25, min(3.0, rate))
    max_idx = available - 1

    if _np is not None:
        samples = _np.frombuffer(buf, dtype=_np.int16, count=available * CHANNELS).reshape(-1, CHANNELS).astype(_np.float32)
        positions = pos + _np.arange(out_frames, dtype=_np.float32) * rate
        valid_mask = positions <= max_idx
        clamped = _np.clip(positions, 0.0, float(max_idx))
        i0 = _np.floor(clamped).astype(_np.int32)
        frac = (clamped - i0)[:, None]
        i1 = _np.minimum(i0 + 1, max_idx)
        out = samples[i0] * (1.0 - frac) + samples[i1] * frac
        if not _np.all(valid_mask):
            out[~valid_mask] = 0.0
        out_bytes = _np.clip(out, -32768, 32767).astype(_np.int16).tobytes()
    else:
        src = array.array("h")
        src.frombytes(buf[: available * SAMPLE_FRAME_BYTES])
        if sys.byteorder != "little":
            src.byteswap()
        out_arr = array.array("h", [0] * (out_frames * CHANNELS))
        for k in range(out_frames):
            p = pos + k * rate
            if p > max_idx:
                break
            i0 = int(math.floor(p))
            frac = p - i0
            i1 = i0 + 1 if i0 < max_idx else max_idx
            inv = 1.0 - frac
            base0 = i0 * CHANNELS
            base1 = i1 * CHANNELS
            out_base = k * CHANNELS
            for c in range(CHANNELS):
                val = src[base0 + c] * inv + src[base1 + c] * frac
                if val > 32767:
                    val = 32767
                elif val < -32768:
                    val = -32768
                out_arr[out_base + c] = int(val)
        if sys.byteorder != "little":
            out_arr.byteswap()
        out_bytes = out_arr.tobytes()

    next_pos = pos + out_frames * rate
    consume = min(int(math.floor(next_pos)), available)
    new_pos = max(0.0, next_pos - consume)
    return out_bytes, new_pos, consume


def _extract_yt_info(query: str, *, flat_playlist: bool = True) -> dict | None:
    """Run yt-dlp extraction synchronously (called via asyncio.to_thread)."""
    is_url = query.startswith(("http://", "https://"))
    target = query if is_url else f"ytsearch1:{query}"

    opts = {
        "format": "bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "extract_flat": "in_playlist" if flat_playlist else False,
        "skip_download": True,
        "default_search": "ytsearch",
        "source_address": "0.0.0.0",
    }

    with yt_dlp.YoutubeDL(opts) as ydl:
        return ydl.extract_info(target, download=False)


def _entry_to_track(entry: dict) -> Track:
    raw_url = entry.get("url") or ""
    webpage_url = entry.get("webpage_url") or raw_url
    is_direct_stream = raw_url.startswith("http") and ("googlevideo.com" in raw_url or entry.get("acodec"))

    duration_sec = entry.get("duration") or 0
    length_ms = int(float(duration_sec) * 1000) if duration_sec else 0

    thumbnail = entry.get("thumbnail")
    if not thumbnail:
        thumbs = entry.get("thumbnails") or []
        if thumbs and isinstance(thumbs, list):
            thumbnail = thumbs[-1].get("url")

    identifier = str(entry.get("id") or webpage_url or entry.get("title") or "unknown")
    return Track(
        identifier=identifier,
        title=str(entry.get("title") or "Unknown Title"),
        author=str(entry.get("uploader") or entry.get("channel") or entry.get("artist") or "Unknown"),
        length_ms=length_ms,
        webpage_url=webpage_url,
        stream_url=raw_url if is_direct_stream else None,
        artwork=thumbnail,
    )


async def search_tracks(query: str) -> tuple[str | None, list[Track]]:
    """
    Search or resolve a URL via yt-dlp.
    Returns (playlist_name_or_None, list_of_tracks).
    """
    info = await asyncio.to_thread(_extract_yt_info, query, flat_playlist=True)
    if not info:
        return None, []

    if info.get("_type") == "playlist" or "entries" in info:
        entries = [e for e in (info.get("entries") or []) if e]
        if not entries:
            return None, []
        # ytsearch1 wraps a single result in a playlist-shaped dict
        if str(info.get("extractor", "")).endswith("search") or not query.startswith(("http://", "https://")):
            return None, [_entry_to_track(entries[0])]
        playlist_name = info.get("title") or "Playlist"
        tracks = [_entry_to_track(e) for e in entries]
        return playlist_name, tracks

    return None, [_entry_to_track(info)]


async def resolve_stream_url(track: Track) -> Track:
    """Ensure track.stream_url (and metadata) is populated with a playable URL."""
    target = track.webpage_url or track.stream_url
    if not target:
        raise RuntimeError(f"Track '{track.title}' has no playable URL.")

    info = await asyncio.to_thread(_extract_yt_info, target, flat_playlist=False)
    if not info:
        raise RuntimeError(f"Could not resolve audio stream for '{track.title}'.")

    if "entries" in info and info["entries"]:
        info = info["entries"][0]

    stream_url = info.get("url")
    if not stream_url:
        raise RuntimeError(f"yt-dlp did not return a stream URL for '{track.title}'.")

    track.stream_url = stream_url
    if not track.length_ms and info.get("duration"):
        track.length_ms = int(float(info["duration"]) * 1000)
    if track.author == "Unknown":
        track.author = str(info.get("uploader") or info.get("channel") or "Unknown")
    if not track.artwork and info.get("thumbnail"):
        track.artwork = info.get("thumbnail")
    if track.title == "Unknown Title" and info.get("title"):
        track.title = str(info["title"])
    return track


class StoatVoicePlayer:
    """Streams music and optional overlay SFX into a Stoat LiveKit voice room."""

    def __init__(
        self,
        server_id: str,
        channel_id: str,
        *,
        on_track_start: Callable[["StoatVoicePlayer", Track], Awaitable[None]] | None = None,
        on_track_end: Callable[["StoatVoicePlayer", Track], Awaitable[None]] | None = None,
        on_track_error: Callable[["StoatVoicePlayer", Track, Exception], Awaitable[None]] | None = None,
        volume: float = 1.0,
    ) -> None:
        self.server_id = server_id
        self.channel_id = channel_id
        self._on_track_start = on_track_start
        self._on_track_end = on_track_end
        self._on_track_error = on_track_error

        self.room: rtc.Room | None = None
        self.audio_source: rtc.AudioSource | None = None
        self.publication: rtc.LocalTrackPublication | None = None

        self.queue: list[Track] = []
        self.current: Track | None = None
        self.loop: bool = False
        self.troll: bool = False
        self.paused: bool = False
        self.volume: float = max(0.0, min(1.0, volume))
        self.connected: bool = False

        self._play_task: asyncio.Task | None = None
        self._ffmpeg_proc: asyncio.subprocess.Process | None = None
        self._sfx_proc: asyncio.subprocess.Process | None = None
        self._sfx_lock = asyncio.Lock()

        self._troll_buf: bytearray = bytearray()
        self._troll_pos: float = 0.0
        self._troll_phase: float = 0.0
        self._troll_eof: bool = False

        self._started_at: float = 0.0
        self._seek_offset_s: float = 0.0
        self._paused_at: float | None = None
        self._paused_accum: float = 0.0
        self._suppress_auto_advance: bool = False

    @property
    def position_ms(self) -> int:
        if not self.current or self._started_at <= 0:
            return 0
        now = self._paused_at if self.paused and self._paused_at is not None else time.monotonic()
        elapsed = max(0.0, now - self._started_at - self._paused_accum)
        return int((self._seek_offset_s + elapsed) * 1000)

    async def connect(self, livekit_url: str, token: str) -> None:
        room = rtc.Room()
        await room.connect(livekit_url, token)

        source = rtc.AudioSource(SAMPLE_RATE, CHANNELS)
        track = rtc.LocalAudioTrack.create_audio_track("lumitunes-audio", source)
        options = rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE)
        publication = await room.local_participant.publish_track(track, options)

        self.room = room
        self.audio_source = source
        self.publication = publication
        self.connected = True

    async def _terminate_proc(self, proc: asyncio.subprocess.Process | None) -> None:
        if proc and proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=3.0)
            except (asyncio.TimeoutError, ProcessLookupError):
                pass

    async def _stop_current_task(self, *, suppress_advance: bool = True) -> None:
        self._suppress_auto_advance = suppress_advance
        task = self._play_task
        self._play_task = None
        await self._terminate_proc(self._ffmpeg_proc)
        self._ffmpeg_proc = None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._suppress_auto_advance = False

    async def play(
        self,
        track: Track,
        *,
        start_seconds: float = 0.0,
        is_seek: bool = False,
        preserve_pause: bool = False,
    ) -> None:
        """Immediately start playing the given track (optionally starting at start_seconds)."""
        was_paused = self.paused if preserve_pause else False
        await self._stop_current_task(suppress_advance=True)
        self.current = track
        self.paused = was_paused
        self._seek_offset_s = max(0.0, start_seconds)
        now = time.monotonic()
        self._started_at = now
        self._paused_at = now if was_paused else None
        self._paused_accum = 0.0
        self._play_task = asyncio.create_task(
            self._stream_track(track, start_seconds=self._seek_offset_s, is_seek=is_seek)
        )

    async def seek(self, seconds: float) -> float:
        """Seek the current track to the target position in seconds. Returns clamped target."""
        track = self.current
        if not track:
            raise RuntimeError("No active track to seek.")

        target = max(0.0, float(seconds))
        if track.length_ms > 0:
            max_sec = max(0.0, (track.length_ms / 1000.0) - 1.0)
            target = min(target, max_sec)

        await self.play(track, start_seconds=target, is_seek=True, preserve_pause=True)
        return target

    async def set_paused(self, paused: bool) -> None:
        if paused == self.paused:
            return
        if paused:
            self.paused = True
            self._paused_at = time.monotonic()
        else:
            if self._paused_at is not None:
                self._paused_accum += time.monotonic() - self._paused_at
                self._paused_at = None
            self.paused = False

    async def set_volume(self, level: float) -> None:
        self.volume = max(0.0, min(1.0, level))

    def _reset_troll_buffer(self) -> None:
        self._troll_buf.clear()
        self._troll_pos = 0.0
        self._troll_eof = False

    def _next_troll_rate(self) -> float:
        # Two incommensurate waves so speed & pitch wobble unpredictably between ~0.55x and ~1.75x
        rate = 1.15 + 0.42 * math.sin(self._troll_phase) + 0.18 * math.sin(self._troll_phase * 2.3 + 0.7)
        # Wrap at 20*pi so both sin(phase) and sin(2.3*phase) wrap seamlessly
        self._troll_phase = (self._troll_phase + (FRAME_MS / 1000.0) * 1.1) % (2.0 * math.pi * 10.0)
        return max(0.50, min(1.85, rate))

    async def set_troll(self, enabled: bool) -> None:
        self.troll = bool(enabled)
        if not self.troll:
            self._reset_troll_buffer()
        else:
            self._troll_eof = False

    async def _read_music_frame(self) -> tuple[bytes | None, bool]:
        """Read one 20ms music frame from FFmpeg, warping speed/pitch when troll mode is on."""
        proc = self._ffmpeg_proc
        if not proc or not proc.stdout:
            return None, True

        if not self.troll:
            if self._troll_buf:
                self._reset_troll_buffer()
            try:
                raw = await proc.stdout.readexactly(FRAME_BYTES)
                return raw, False
            except asyncio.IncompleteReadError as exc:
                if exc.partial:
                    return exc.partial.ljust(FRAME_BYTES, b"\x00"), True
                return None, True

        rate = self._next_troll_rate()
        needed_frames = int(math.floor(self._troll_pos + SAMPLES_PER_CHANNEL * rate)) + 2
        while (len(self._troll_buf) // SAMPLE_FRAME_BYTES) < needed_frames and not self._troll_eof:
            try:
                chunk = await proc.stdout.readexactly(FRAME_BYTES)
                self._troll_buf.extend(chunk)
            except asyncio.IncompleteReadError as exc:
                if exc.partial:
                    aligned = (len(exc.partial) // SAMPLE_FRAME_BYTES) * SAMPLE_FRAME_BYTES
                    if aligned:
                        self._troll_buf.extend(exc.partial[:aligned])
                self._troll_eof = True
                break

        available = len(self._troll_buf) // SAMPLE_FRAME_BYTES
        if available <= 0:
            self._reset_troll_buffer()
            return None, True

        out_bytes, new_pos, consume = _resample_stereo_pcm(
            self._troll_buf,
            self._troll_pos,
            rate,
            SAMPLES_PER_CHANNEL,
        )
        if consume > 0:
            del self._troll_buf[: consume * SAMPLE_FRAME_BYTES]
        self._troll_pos = new_pos
        finished = self._troll_eof and (len(self._troll_buf) // SAMPLE_FRAME_BYTES) <= 0
        return out_bytes, finished

    async def skip(self) -> Track | None:
        """Skip the current track and immediately start the next queued track if any."""
        await self._stop_current_task(suppress_advance=True)
        if self.queue:
            nxt = self.queue.pop(0)
            await self.play(nxt)
            return nxt
        self.current = None
        return None

    async def play_sfx(self, file_path: str | Path) -> None:
        """Overlay a local audio file onto the active LiveKit stream."""
        path = str(file_path)
        if not os.path.exists(path):
            raise FileNotFoundError(f"Sound file not found: {path}")

        async with self._sfx_lock:
            await self._terminate_proc(self._sfx_proc)
            cmd = [
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-i", path,
                "-f", "s16le",
                "-acodec", "pcm_s16le",
                "-ac", str(CHANNELS),
                "-ar", str(SAMPLE_RATE),
                "pipe:1",
            ]
            self._sfx_proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )

        # If no music track loop is actively draining _sfx_proc, pump it directly
        if not self._play_task or self._play_task.done():
            asyncio.create_task(self._drain_sfx_standalone())

    async def _drain_sfx_standalone(self) -> None:
        source = self.audio_source
        if not source:
            return
        while self.connected and self._sfx_proc and (not self._play_task or self._play_task.done()):
            sfx = await self._read_sfx_frame()
            if not sfx:
                break
            frame = rtc.AudioFrame(
                data=sfx,
                sample_rate=SAMPLE_RATE,
                num_channels=CHANNELS,
                samples_per_channel=SAMPLES_PER_CHANNEL,
            )
            await source.capture_frame(frame)

    async def _read_sfx_frame(self) -> bytes | None:
        proc = self._sfx_proc
        if not proc or not proc.stdout:
            return None
        try:
            data = await proc.stdout.readexactly(FRAME_BYTES)
            return data
        except asyncio.IncompleteReadError as exc:
            await self._terminate_proc(proc)
            if self._sfx_proc is proc:
                self._sfx_proc = None
            if exc.partial:
                return exc.partial.ljust(FRAME_BYTES, b"\x00")
            return None
        except Exception:
            await self._terminate_proc(proc)
            if self._sfx_proc is proc:
                self._sfx_proc = None
            return None

    async def _stream_track(
        self,
        track: Track,
        *,
        start_seconds: float = 0.0,
        is_seek: bool = False,
    ) -> None:
        finished_naturally = False
        try:
            # Always grab a fresh playable stream URL if missing (playlists, expired URLs)
            if not track.stream_url:
                await resolve_stream_url(track)

            if self._on_track_start and not is_seek:
                await self._on_track_start(self, track)

            ffmpeg_cmd = [
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-reconnect", "1",
                "-reconnect_streamed", "1",
                "-reconnect_delay_max", "5",
            ]
            if start_seconds > 0:
                ffmpeg_cmd.extend(["-ss", f"{start_seconds:.2f}"])
            ffmpeg_cmd.extend([
                "-i", track.stream_url,
                "-f", "s16le",
                "-acodec", "pcm_s16le",
                "-ac", str(CHANNELS),
                "-ar", str(SAMPLE_RATE),
                "pipe:1",
            ])

            self._ffmpeg_proc = await asyncio.create_subprocess_exec(
                *ffmpeg_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            now = time.monotonic()
            self._seek_offset_s = max(0.0, start_seconds)
            self._started_at = now
            self._paused_accum = 0.0
            self._paused_at = now if self.paused else None
            self._reset_troll_buffer()

            source = self.audio_source
            if not source or not self._ffmpeg_proc.stdout:
                return

            while self.connected:
                if self.paused:
                    # Allow SFX to still play if triggered while paused, otherwise sleep cleanly
                    sfx = await self._read_sfx_frame()
                    if sfx:
                        mixed = _scale_and_mix_pcm(b"\x00" * FRAME_BYTES, 0.0, sfx, 1.0)
                        frame = rtc.AudioFrame(
                            data=mixed,
                            sample_rate=SAMPLE_RATE,
                            num_channels=CHANNELS,
                            samples_per_channel=SAMPLES_PER_CHANNEL,
                        )
                        await source.capture_frame(frame)
                    else:
                        await asyncio.sleep(0.05)
                    continue

                raw, reached_eof = await self._read_music_frame()
                if raw is None:
                    finished_naturally = True
                    break

                sfx = await self._read_sfx_frame()
                pcm = _scale_and_mix_pcm(raw, self.volume, sfx, 1.0)
                frame = rtc.AudioFrame(
                    data=pcm,
                    sample_rate=SAMPLE_RATE,
                    num_channels=CHANNELS,
                    samples_per_channel=SAMPLES_PER_CHANNEL,
                )
                await source.capture_frame(frame)
                if reached_eof:
                    finished_naturally = True
                    break

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[ERR] Audio playback error for '{track.title}': {exc}")
            if self._on_track_error:
                try:
                    await self._on_track_error(self, track, exc)
                except Exception:
                    pass
            finished_naturally = True
        finally:
            await self._terminate_proc(self._ffmpeg_proc)
            self._ffmpeg_proc = None

        if not finished_naturally or self._suppress_auto_advance or not self.connected:
            return

        if self.loop:
            # Re-resolve fresh stream URL on loop in case the signed URL expired
            track.stream_url = None
            await self.play(track)
            return

        if self.queue:
            nxt = self.queue.pop(0)
            await self.play(nxt)
            return

        self.current = None
        if self._on_track_end:
            await self._on_track_end(self, track)

    async def disconnect(self) -> None:
        self.connected = False
        await self._stop_current_task(suppress_advance=True)
        await self._terminate_proc(self._sfx_proc)
        self._sfx_proc = None
        self.current = None
        self.queue.clear()

        if self.audio_source:
            try:
                await self.audio_source.aclose()
            except Exception:
                pass
            self.audio_source = None

        if self.room:
            try:
                await self.room.disconnect()
            except Exception:
                pass
            self.room = None
        self.publication = None
