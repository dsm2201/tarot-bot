"""Report the responding Render process and the public GitHub main branch."""
import asyncio
from datetime import datetime
import os
import re
from time import time

import httpx

from storage import MSK


def _sha(value):
    if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9]{40}", value):
        return value.lower()
    return None


STARTED = datetime.now(MSK)
RUNNING_SHA = _sha(os.getenv("RENDER_GIT_COMMIT"))
BRANCH = os.getenv("RENDER_GIT_BRANCH")
REPO = "dsm2201/tarot-bot"


def admin_title():
    version = RUNNING_SHA[:7] if RUNNING_SHA else "версия неизвестна"
    return f"⚙️ Админ-панель · {version}"


async def _github_main():
    url = f"https://api.github.com/repos/{REPO}/git/ref/heads/main"
    headers = {"Accept": "application/vnd.github+json", "Cache-Control": "no-cache",
               "User-Agent": "TatiTaroBot"}
    async with httpx.AsyncClient(timeout=3) as client:
        # A shared cache can serve the previous main for 60 s even with no-cache.
        response = await client.get(url, headers=headers, params={"check": int(time())})
        response.raise_for_status()
        ref = response.json()
    if not isinstance(ref, dict) or ref.get("ref") != "refs/heads/main":
        return None
    obj = ref.get("object")
    if isinstance(obj, dict) and obj.get("type") == "commit":
        return _sha(obj.get("sha"))
    return None


async def report():
    try:
        latest = await asyncio.wait_for(_github_main(), timeout=4)
    except (httpx.HTTPError, OSError, asyncio.TimeoutError, ValueError):
        latest = None

    if not RUNNING_SHA:
        status = "⚪ Render не указал версию бота. Сравнить пока нельзя."
    elif not latest:
        status = "⚪ Не удалось свериться с GitHub. Повторите проверку позже."
    elif RUNNING_SHA == latest:
        status = "✅ Бот работает на последней версии из main."
    else:
        status = ("🟠 Версии различаются. Возможно, обновление ещё идёт. "
                  "Повторите проверку через пару минут.")

    # Keep both versions distinguishable even if their short hashes collide.
    width = 7
    if RUNNING_SHA and latest and RUNNING_SHA != latest and RUNNING_SHA[:7] == latest[:7]:
        width = 40
    running = RUNNING_SHA[:width] if RUNNING_SHA else "неизвестно"
    branch = f" ({BRANCH})" if BRANCH else ""
    target = latest[:width] if latest else "нет данных"
    return (f"{status}\n\n"
            f"Сейчас на Render{branch} · {running}\n"
            f"GitHub (main) · {target}\n\n"
            f"Запуск бота · {STARTED:%d.%m.%Y %H:%M:%S} МСК\n"
            f"Проверка · {datetime.now(MSK):%d.%m.%Y %H:%M:%S} МСК")
