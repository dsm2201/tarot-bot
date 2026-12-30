"""One-shot Xeon backup. No polling, webhook setup, or migrations."""
import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime

from telegram import Bot
import bot


def open_tabs():
    client = bot.service_account_from_dict(json.loads(bot.GS_SERVICE_JSON))
    client.set_timeout((8, 20))
    doc = client.open_by_key(bot.GS_SHEET_ID)
    tabs = {ws.title: ws for ws in doc.worksheets()}
    bot.STATE.settings = tabs["bot_settings"]
    bot.STATE.jobs = tabs["bot_jobs"]
    bot.GS_CARD_OF_DAY_WS = tabs[bot.CARD_OF_DAY_SHEET_NAME]
    bot.GS_ACTIONS_WS = tabs[bot.ACTIONS_SHEET_NAME]
    if bot.STATE.jobs.row_values(1) != ["job", "date_msk", "started", "status"]:
        raise RuntimeError("Unexpected job columns")


def local_alert(day):
    # Shared storage unreachable. Suppress repeated alerts across local runs.
    marker = Path(__file__).with_name("alert.txt")
    if marker.is_file() and marker.read_text() == day:
        return False
    marker.write_text(day)
    return True


async def run(check):
    now = datetime.now(bot.MSK)
    if not check and (not bot.card_window(now) or (now.hour, now.minute) < (7, 7)):
        return "outside"
    config = json.load(sys.stdin)
    bot.ADMIN_IDS = {int(uid) for uid in config["ADMIN_IDS"].split(",") if uid.strip()}
    bot.GS_SERVICE_JSON = config["GS_SERVICE_JSON"]
    bot.GS_SHEET_ID = config["GS_SHEET_ID"]
    bot.CHANNEL_USERNAME = config["CHANNEL_USERNAME"]
    async with Bot(config["BOT_TOKEN"]) as tg:
        if tg.username.lower() != "tatiataro_bot":
            raise ValueError("Wrong bot")
        context = SimpleNamespace(bot=tg, local_alert=local_alert)
        try:
            await bot.sheets(open_tabs)
            if check:
                member = await tg.get_chat_member(bot.CHANNEL_USERNAME, tg.id)
                if not getattr(member, "can_post_messages", False):
                    raise PermissionError()
                card = await bot.sheets(bot.load_card_of_the_day)
                if not card or not bot.photo_source(bot.CARD_OF_DAY_DIR, card["file_name"].strip()):
                    raise ValueError("Card unavailable")
                mode = await bot.sheets(bot.STATE.card_enabled)
                await bot.sheets(bot.STATE.card_status, now.date().isoformat())
                return "read-only OK auto=" + str(mode)
            status = await bot.send_card_of_the_day_to_channel(context)
        except Exception as exc:
            if check:
                raise
            status = type(exc).__name__
        if status not in ("sent", "posted", "outside", "disabled") and (now.hour, now.minute) >= (7, 12):
            await bot.card_alert(context, now)
        return status


if __name__ == "__main__":
    try:
        if sys.argv[1:] not in (["--check"], ["--run"]):
            raise ValueError()
        result = asyncio.run(run(sys.argv[1] == "--check"))
        print(result)
        if result not in ("sent", "posted", "outside", "disabled") and not result.startswith("read-only OK"):
            sys.exit(1)
    except Exception as error:
        print(type(error).__name__)
        sys.exit(1)
