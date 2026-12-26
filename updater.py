# -*- coding: utf-8 -*-
"""
LumiTunes Auto-Updater & Supervisor :3
Watches for updates, prioritizes setting a maintenance status on Stoat first,
restarts bot.py automatically, and optionally reports changes to a Stoat webhook!
"""

from __future__ import annotations

import asyncio
import os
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


async def send_webhook_report(success: bool, summary: str) -> None:
    """Sends an update report embed to a Stoat webhook if configured in .env :3"""
    if not WEBHOOK_URL:
        return

    # Keep embed description well under Stoat's limits
    if len(summary) > 1900:
        summary = summary[:1900] + "\n... (truncated)"

    footer = (
        "_LumiTunes Auto-Updater · restarting bot now 🌸_"
        if success
        else "_LumiTunes Auto-Updater :c_"
    )
    embed = {
        "title": "✨ LumiTunes Updated!" if success else "⚠️ LumiTunes Update Failed",
        "description": f"{summary}\n\n{footer}",
        "colour": "#FFB6C1" if success else "#E74C3C",
    }

    try:
        await send_stoat_webhook(
            WEBHOOK_URL,
            embeds=[embed],
            masquerade={"name": "LumiTunes Updater"},
        )
        print("[OK] Sent update report to Stoat webhook.")
    except Exception as exc:
        print(f"[WARN] Failed to send webhook notification: {exc}")


def start_bot_process() -> subprocess.Popen:
    print("[UPDATER] Starting LumiTunes (bot.py)...")
    return subprocess.Popen([sys.executable, str(BOT_SCRIPT)], cwd=ROOT_DIR)


def stop_bot_process(proc: subprocess.Popen | None) -> None:
    if not proc or proc.poll() is not None:
        return
    print("[UPDATER] Stopping bot.py for update...")
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


async def run_maintenance_update(bot_proc: subprocess.Popen | None) -> tuple[bool, str]:
    """
    1. Immediately switches bot presence on Stoat to maintenance status FIRST :3
    2. Stops the old bot.py process cleanly
    3. Applies git/pip updates and lets bot.py take over status again!
    """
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

    last_mtime = get_local_mtime()
    bot_proc = start_bot_process()

    try:
        while True:
            await asyncio.sleep(CHECK_INTERVAL)

            # If bot.py crashed on its own, bring it right back :c
            if bot_proc.poll() is not None:
                print("[WARN] bot.py exited unexpectedly, restarting...")
                bot_proc = start_bot_process()
                last_mtime = get_local_mtime()
                continue

            current_mtime = get_local_mtime()
            file_changed = current_mtime != last_mtime
            git_changed = check_git_has_updates() if USE_GIT else False

            if file_changed or git_changed:
                print("[UPDATER] Update detected! Prioritizing maintenance status :3")
                success, summary = await run_maintenance_update(bot_proc)
                last_mtime = get_local_mtime()
                bot_proc = start_bot_process()
                await send_webhook_report(success, summary)

    except (KeyboardInterrupt, asyncio.CancelledError):
        print("\n[UPDATER] Shutting down supervisor...")
        stop_bot_process(bot_proc)


if __name__ == "__main__":
    asyncio.run(main())
