# -*- coding: utf-8 -*-
"""
LumiTunes Auto-Updater & Supervisor :3
Watches for updates, prioritizes setting a maintenance status on Stoat first,
restarts bot.py automatically, and reports lifecycle & update events to a Stoat webhook!
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

from stoat_client import StoatClient, send_stoat_webhook

load_dotenv()

TOKEN = os.getenv("STOAT_TOKEN")
WEBHOOK_URL = os.getenv("WEBHOOK", "").strip()  # optional Stoat webhook URL :3
ROOT_DIR = Path(__file__).resolve().parent
BOT_SCRIPT = ROOT_DIR / "bot.py"
REQ_FILE = ROOT_DIR / "requirements.txt"

# How often (in seconds) to check for updates :3
CHECK_INTERVAL = int(os.getenv("UPDATE_CHECK_INTERVAL", "30"))

# Set USE_GIT=true in .env if you pull updates from GitHub/GitLab,
# or false if you upload/edit bot.py directly on the server :P
USE_GIT = os.getenv("USE_GIT", "true").lower() == "true"

MAINTENANCE_STATUS = "Bot is updating..."


def get_local_mtime() -> float:
    return BOT_SCRIPT.stat().st_mtime if BOT_SCRIPT.exists() else 0.0


def get_git_head() -> str | None:
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT_DIR).decode().strip()
    except Exception:
        return None


def check_git_has_updates() -> bool:
    """Checks if origin has new commits without pulling yet :3"""
    try:
        subprocess.run(
            ["git", "fetch"],
            cwd=ROOT_DIR,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        local = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT_DIR).strip()
        remote = subprocess.check_output(["git", "rev-parse", "@{u}"], cwd=ROOT_DIR).strip()
        return local != remote
    except Exception as exc:
        print(f"[WARN] Git check failed: {exc}")
        return False


def apply_update() -> tuple[bool, str]:
    """
    Pulls latest changes, updates dependencies if requirements.txt changed,
    and returns (success, summary_of_changes) for the webhook :P
    """
    old_req_mtime = REQ_FILE.stat().st_mtime if REQ_FILE.exists() else 0.0
    changes: list[str] = []

    try:
        if USE_GIT:
            old_head = get_git_head()
            print("[UPDATER] Pulling latest changes from git...")
            subprocess.run(["git", "pull", "--ff-only"], cwd=ROOT_DIR, check=True)
            new_head = get_git_head()

            if old_head and new_head and old_head != new_head:
                log_out = subprocess.check_output(
                    ["git", "log", "--oneline", f"{old_head}..{new_head}"],
                    cwd=ROOT_DIR,
                ).decode().strip()
                stat_out = subprocess.check_output(
                    ["git", "diff", "--stat", f"{old_head}..{new_head}"],
                    cwd=ROOT_DIR,
                ).decode().strip()

                if log_out:
                    changes.append(f"**Commits:**\n```\n{log_out}\n```")
                if stat_out:
                    changes.append(f"**Files Changed:**\n```\n{stat_out}\n```")
            else:
                changes.append("• Local `bot.py` file modified.")
        else:
            changes.append("• Local `bot.py` file updated (`USE_GIT=false`).")

        new_req_mtime = REQ_FILE.stat().st_mtime if REQ_FILE.exists() else 0.0
        if new_req_mtime != old_req_mtime:
            print("[UPDATER] requirements.txt changed, installing packages...")
            subprocess.run([sys.executable, "-m", "pip", "install", "-r", str(REQ_FILE)], check=True)
            changes.append("• Reinstalled updated Python dependencies from `requirements.txt`.")

        summary = "\n".join(changes) if changes else "• Routine restart triggered."
        return True, summary

    except Exception as exc:
        return False, f"Update failed with error:\n```\n{exc}\n```"


async def send_status_webhook(
    title: str,
    description: str,
    *,
    colour: str = "#FFB6C1",
    footer: str = "LumiTunes Auto-Updater 🌸",
) -> None:
    """Send a lifecycle/status embed to the configured Stoat webhook."""
    if not WEBHOOK_URL:
        return

    if len(description) > 1900:
        description = description[:1900] + "\n... (truncated)"

    embed = {
        "title": title,
        "description": f"{description}\n\n_{footer}_",
        "colour": colour,
    }

    try:
        await send_stoat_webhook(
            WEBHOOK_URL,
            embeds=[embed],
            masquerade={"name": "LumiTunes Updater"},
        )
        print(f"[OK] Sent webhook notification: {title}")
    except Exception as exc:
        print(f"[WARN] Failed to send webhook notification ({title}): {exc}")


async def send_webhook_report(success: bool, summary: str) -> None:
    """Sends an update report embed to WEBHOOK if configured in .env :3"""
    await send_status_webhook(
        "✨ LumiTunes Updated!" if success else "⚠️ LumiTunes Update Failed",
        summary,
        colour="#FFB6C1" if success else "#E74C3C",
        footer="LumiTunes Auto-Updater · restarting bot now 🌸" if success else "LumiTunes Auto-Updater :c",
    )


def start_bot_process() -> subprocess.Popen:
    print("[UPDATER] Starting LumiTunes (bot.py)...")
    return subprocess.Popen([sys.executable, str(BOT_SCRIPT)], cwd=ROOT_DIR)


def stop_bot_process(proc: subprocess.Popen | None) -> None:
    if not proc or proc.poll() is not None:
        return
    print("[UPDATER] Stopping bot.py...")
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


async def run_maintenance_update(bot_proc: subprocess.Popen | None, reason: str) -> tuple[bool, str]:
    """
    1. Notifies webhook and switches bot presence on Stoat to maintenance status FIRST :3
    2. Stops the old bot.py process cleanly
    3. Applies git/pip updates and lets bot.py take over status again!
    """
    await send_status_webhook(
        "🛠️ LumiTunes Updating...",
        f"{reason}\nSetting maintenance status and stopping `bot.py`.",
        colour="#F1C40F",
    )

    maintenance_client = StoatClient(token=TOKEN or "")
    try:
        print("[UPDATER] Setting maintenance status on Stoat FIRST...")
        await maintenance_client.edit_status(text=MAINTENANCE_STATUS, presence="Busy")
    except Exception as exc:
        print(f"[WARN] Could not set maintenance status: {exc}")
    finally:
        await maintenance_client.close()

    await asyncio.to_thread(stop_bot_process, bot_proc)

    try:
        result = await asyncio.to_thread(apply_update)
        await asyncio.sleep(3)
        return result
    except Exception as exc:
        print(f"[ERR] Update step failed: {exc}")
        return False, f"Unexpected updater exception:\n```\n{exc}\n```"


async def main() -> None:
    if not TOKEN:
        raise RuntimeError("STOAT_TOKEN is missing from .env!")

    stop_event = asyncio.Event()
    shutdown_reason = "Supervisor shutting down."
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        nonlocal shutdown_reason
        shutdown_reason = f"Received `{sig_name}`."
        print(f"\n[UPDATER] Received {sig_name}, shutting down...")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
        except NotImplementedError:
            # Windows fallback for signal handling
            signal.signal(sig, lambda _s, _f, n=sig.name: loop.call_soon_threadsafe(_request_shutdown, n))

    last_mtime = get_local_mtime()
    mode = "git" if USE_GIT else "local file watch"
    git_head = get_git_head()
    head_info = f"\nCommit: `{git_head[:7]}`" if git_head else ""

    await send_status_webhook(
        "🚀 LumiTunes Starting",
        f"Supervisor is online and starting `bot.py`.\nMode: `{mode}` · Check interval: `{CHECK_INTERVAL}s`{head_info}",
        colour="#2ECC71",
    )

    bot_proc = start_bot_process()
    await send_status_webhook(
        "✅ LumiTunes Started",
        f"`bot.py` launched (PID `{bot_proc.pid}`).",
        colour="#2ECC71",
    )

    try:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=CHECK_INTERVAL)
                break
            except asyncio.TimeoutError:
                pass

            # If bot.py crashed on its own, notify and bring it right back :c
            exit_code = bot_proc.poll()
            if exit_code is not None:
                print(f"[WARN] bot.py exited unexpectedly (code {exit_code}), restarting...")
                await send_status_webhook(
                    "⚠️ LumiTunes Exited Unexpectedly",
                    f"`bot.py` stopped with exit code `{exit_code}`. Restarting automatically...",
                    colour="#E67E22",
                )
                bot_proc = start_bot_process()
                last_mtime = get_local_mtime()
                await send_status_webhook(
                    "✅ LumiTunes Restarted",
                    f"`bot.py` is back up (PID `{bot_proc.pid}`).",
                    colour="#2ECC71",
                )
                continue

            current_mtime = get_local_mtime()
            file_changed = current_mtime != last_mtime
            git_changed = check_git_has_updates() if USE_GIT else False

            if file_changed or git_changed:
                reason = (
                    "New git commits detected on remote."
                    if git_changed and not file_changed
                    else "Local `bot.py` change detected."
                )
                print(f"[UPDATER] Update detected ({reason})! Prioritizing maintenance status :3")
                success, summary = await run_maintenance_update(bot_proc, reason)
                last_mtime = get_local_mtime()
                bot_proc = start_bot_process()
                await send_webhook_report(success, summary)
                await send_status_webhook(
                    "✅ LumiTunes Back Online",
                    f"`bot.py` restarted after update (PID `{bot_proc.pid}`).",
                    colour="#2ECC71" if success else "#E67E22",
                )

    except (KeyboardInterrupt, asyncio.CancelledError):
        shutdown_reason = "Supervisor interrupted and shutting down."
    finally:
        print("\n[UPDATER] Shutting down supervisor...")
        stop_bot_process(bot_proc)
        await send_status_webhook(
            "🛑 LumiTunes Shutting Down",
            f"{shutdown_reason}\nStopped `bot.py` cleanly.",
            colour="#95A5A6",
        )


if __name__ == "__main__":
    asyncio.run(main())
