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


def _advertised_main(data):
    """Read the exact branch from a Git smart HTTP v0 ref advertisement."""
    header = b"001e# service=git-upload-pack\n0000"
    if not data.startswith(header):
        return None
    pos = len(header)
    main = None
    while pos < len(data):
        prefix = data[pos:pos + 4]
        if not re.fullmatch(rb"[0-9a-fA-F]{4}", prefix):
            return None
        size = int(prefix, 16)
        if size == 0:
            return main if pos + 4 == len(data) else None
        if size < 5 or pos + size > len(data):
            return None
        # The first ref can carry capabilities after a NUL.
        line = data[pos + 4:pos + size].partition(b"\0")[0].removesuffix(b"\n")
        oid, _, ref = line.partition(b" ")
        if ref == b"refs/heads/main":
            if main or not re.fullmatch(rb"[0-9a-fA-F]{40}", oid):
                return None
            main = oid.decode("ascii").lower()
        pos += size
    return None


async def _git_main(client):
    mime = "application/x-git-upload-pack-advertisement"
    response = await client.get(f"https://github.com/{REPO}.git/info/refs",
                                params={"service": "git-upload-pack"}, headers={"Accept": mime})
    response.raise_for_status()
    if response.headers.get("content-type", "").split(";")[0].strip().lower() == mime:
        return _advertised_main(response.content)
    return None


async def _api_main(client):
    url = f"https://api.github.com/repos/{REPO}/git/ref/heads/main"
    # A shared cache can serve the previous main for 60 s even with no-cache.
    response = await client.get(url, headers={"Accept": "application/vnd.github+json"},
                                params={"check": int(time())})
    response.raise_for_status()
    ref = response.json()
    if not isinstance(ref, dict) or ref.get("ref") != "refs/heads/main":
        return None
    obj = ref.get("object")
    if isinstance(obj, dict) and obj.get("type") == "commit":
        return _sha(obj.get("sha"))
    return None


async def _read_ref(fetch, client):
    """Return a validated SHA or a safe diagnostic without URLs, headers or bodies."""
    try:
        return await asyncio.wait_for(fetch(client), timeout=2.5) or "нет данных"
    except httpx.HTTPStatusError as exc:
        response = exc.response
        code = response.status_code
        if code == 429 or (code == 403 and response.headers.get("x-ratelimit-remaining") == "0"):
            return f"HTTP {code} (лимит)"
        return f"HTTP {code}"
    except (httpx.TimeoutException, asyncio.TimeoutError):
        return "таймаут"
    except (httpx.HTTPError, OSError):
        return "ошибка сети"
    except ValueError:
        return "неверный ответ"


async def lookup(*, probe=False):
    """Use public Git first. Check both routes once on a new Render revision."""
    headers = {"Cache-Control": "no-cache", "User-Agent": "TatiTaroBot"}
    try:
        async with httpx.AsyncClient(timeout=2, headers=headers) as client:
            git = await _read_ref(_git_main, client)
            if _sha(git) and not probe:
                return git, ""
            api = await _read_ref(_api_main, client)
            return _sha(git) or _sha(api), f"Git · {git} / API · {api}"
    except (httpx.HTTPError, OSError, ValueError):
        return None, "Ошибка подключения"


async def report():
    latest, diagnostic = await lookup()

    if not RUNNING_SHA:
        status = "⚪ Render не указал версию бота. Сравнить пока нельзя."
    elif not latest:
        status = f"⚪ Не удалось свериться с GitHub. Повторите проверку позже.\n{diagnostic}"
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
