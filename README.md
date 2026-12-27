# LumiTunes
A simple Stoat music bot for playing music in voice channels via LiveKit (`yt-dlp` + FFmpeg).

### Features
- Play music with the `!l` prefix:
  - `!l play <song name or URL>` — play a song or queue a playlist
  - `!l queue` — show the current queue
  - `!l remove <position>` — remove a track from the queue
  - `!l volume <0.0 - 1.0>` — adjust playback volume
  - `!l seek <time>` — seek to a timestamp (`1:30`, `90`, `1:02:30`, `+15`, `-10`)
  - `!l nowplaying` (`!l np`) — show the current track and reaction controls
  - `!l pause` / `!l resume` — pause or resume playback
  - `!l loop` — toggle looping the current track
  - `!l lyrics [on|off]` — toggle live lyrics on the player embed (via LRCLIB)
  - `!l troll [on|off]` — toggle chaotic speed & pitch wobble
  - `!l skip` / `!l back` / `!l stop` — skip, go back, or disconnect
- Reaction controls on the player embed (`⏯️`, `⏮️`, `⏭️`, `🔁`, `⏹️`)
- `!l pet` (`!l meow`) — purr! Plays `PURR_SOUND_PATH` over the active stream if configured
- `!l cat` — fetch a random cat GIF
- `!l femboy [query]` — randomly pick from local `femboys/` (or `/femboys`) or the FemboyFinder API
- Replies with cute cat sounds when you reply to LumiTunes

### Setup
1. Create a bot in Stoat (**Settings → My Bots**) and copy its token.
2. Copy `.env.example` values into your `.env` and set `STOAT_TOKEN`.
3. Install dependencies and run (or use `docker compose up --build`):
   ```bash
   pip install -r requirements.txt
   python bot.py
   ```
   *(Make sure `ffmpeg` is installed on your system if running outside Docker.)*

Feel free to copy this and use it in your projects, but dont copy it and use it with the same name.
