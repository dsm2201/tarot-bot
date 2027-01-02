import os
import asyncio
import funnel
import version_info
import hashlib
from storage import MSK, State, sheets
import random
import html
import re
import secrets
from urllib.parse import urlparse, parse_qs
import json
from datetime import datetime, UTC, timedelta, time as dt_time
from collections import defaultdict
from telegram.error import TimedOut, RetryAfter, BadRequest, Forbidden

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
)

from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from telegram.constants import ParseMode

# ===== импорты для Google Sheets =====
import gspread
from gspread.auth import service_account_from_dict

BOT_TOKEN = os.getenv("BOT_TOKEN")
PORT = int(os.getenv("PORT", "10000"))
REQUEST_CONTACT_KEY = "request_contact_url"
DEFAULT_REQUEST_CONTACT_URL = "https://t.me/Tatiataro18"


USERS_CACHE = {'data': None, 'timestamp': 0}
ACTIONS_CACHE = {'data': None, 'timestamp': 0}
CACHE_TTL = 300

# ===== Render Environment ===== Админы
ADMIN_IDS = {
    int(id.strip()) for id in os.getenv("ADMIN_IDS", "").split(",")
    if id.strip()
}

#Канал
CHANNEL_USERNAME = os.getenv("CHANNEL_USERNAME")
CHANNEL_LINK = os.getenv("CHANNEL_LINK")


# Локальные файлы, которые ещё используем
STATE = State()
SERIES = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEXTS_DIR = os.path.join(BASE_DIR, "texts")
META_CARDS_DIR = os.path.join(BASE_DIR, "meta_cards")
DICE_DIR = os.path.join(BASE_DIR, "dice")
PACKS_DIR = os.path.join(BASE_DIR, "packs_images")
CARD_OF_DAY_DIR = os.path.join(BASE_DIR, "card_of_day_images")

# Статус карты дня: True = авто, False = ручная
CARD_OF_DAY_ENABLED = True
CARD_OF_DAY_STATUS = {}  # {"enabled": True/False}

# ===== настройки Google Sheets =====
GS_SERVICE_JSON = os.getenv("GS_SERVICE_JSON")
GS_SHEET_ID = os.getenv("GS_SHEET_ID")
USERS_SHEET_NAME = "users"
ACTIONS_SHEET_NAME = "actions"
NURTURE_SHEET_NAME = "nurture"
CARD_OF_DAY_SHEET_NAME = "card_of_day"
AUTO_NURTURE_SHEET_NAME = "auto_nurture" # <-- НОВАЯ СТРОКА

GS_CLIENT = None
GS_SHEET = None
GS_USERS_WS = None
GS_ACTIONS_WS = None
GS_NURTURE_WS = None
GS_CARD_OF_DAY_WS = None
GS_PACKS_WS = None
GS_AUTO_NURTURE_WS = None # <-- НОВАЯ СТРОКА
PACKS_DATA = {}  # словарь: {code: {title, emoji, description, filename}}

def get_admin_keyboard():
    """ЕДИНАЯ клавиатура админки"""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📅 Карта дня →", callback_data="st:card_menu")],
        [InlineKeyboardButton("📢 Рассылка пользователям", callback_data="st:broadcast_menu")],
        [InlineKeyboardButton("🔄 Обновить расклады", callback_data="st:reload_packs")],
        [InlineKeyboardButton("📊 Статистика →", callback_data="st:stats_menu")],
        [InlineKeyboardButton("👥 Список пользователей →", callback_data="st:users_menu")],
        [InlineKeyboardButton("🔄 Обновить попытки", callback_data="st:reset_attempts")],
        [InlineKeyboardButton("🌿 Воронка от Тати", callback_data="st:series")],
        [InlineKeyboardButton("🤝 Ссылка после заявки", callback_data="st:request_contact")],
        [InlineKeyboardButton("📤 Авторассылка →", callback_data="st:auto_nurture_menu")], # <-- НОВАЯ КНОПКА
        [InlineKeyboardButton("🔎 Версия бота", callback_data="st:version")],
    ])

def init_gs_client():
    global GS_CLIENT, GS_SHEET, GS_USERS_WS, GS_ACTIONS_WS, GS_NURTURE_WS, GS_CARD_OF_DAY_WS, GS_PACKS_WS, GS_AUTO_NURTURE_WS # <-- Добавлено GS_AUTO_NURTURE_WS
    if not GS_SERVICE_JSON or not GS_SHEET_ID:
        print(">>> Google Sheets: переменные GS_SERVICE_JSON / GS_SHEET_ID не заданы.")
        return
    try:
        info = json.loads(GS_SERVICE_JSON)
        client = service_account_from_dict(info)
        sheet = client.open_by_key(GS_SHEET_ID)
        users_ws = sheet.worksheet(USERS_SHEET_NAME)
        actions_ws = sheet.worksheet(ACTIONS_SHEET_NAME)

        # Обработка вкладок, которые могут отсутствовать
        try:
            nurture_ws = sheet.worksheet(NURTURE_SHEET_NAME)
        except Exception:
            nurture_ws = None
        try:
            card_of_day_ws = sheet.worksheet(CARD_OF_DAY_SHEET_NAME)
        except Exception:
            card_of_day_ws = None
        try:
            packs_ws = sheet.worksheet("packs")  # <- Старый код
        except Exception:
            packs_ws = None

        # --- НОВЫЙ КОД ДЛЯ auto_nurture ---
        try:
            auto_nurture_ws = sheet.worksheet(AUTO_NURTURE_SHEET_NAME) # <- Получаем объект вкладки auto_nurture
            print(f">>> init_gs_client: вкладка '{AUTO_NURTURE_SHEET_NAME}' успешно подключена.")
        except gspread.exceptions.WorksheetNotFound:
            # Конкретно на случай, если вкладка не найдена
            print(f">>> init_gs_client: вкладка '{AUTO_NURTURE_SHEET_NAME}' не найдена. Она будет создана при первой необходимости.")
            auto_nurture_ws = None
        except Exception as e: # Обрабатываем другие возможные ошибки (редко)
            print(f">>> init_gs_client: ошибка при получении вкладки '{AUTO_NURTURE_SHEET_NAME}': {e}")
            auto_nurture_ws = None
        # --- КОНЕЦ НОВОГО КОДА ---

        # --- ОСНОВНОЕ ПРИСВАИВАНИЕ ПЕРЕМЕННЫХ ---
        # Эти строки выполняются ТОЛЬКО если основной try (до этого места) завершился успешно
        GS_CLIENT = client
        GS_SHEET = sheet
        GS_USERS_WS = users_ws
        GS_ACTIONS_WS = actions_ws
        GS_NURTURE_WS = nurture_ws
        GS_CARD_OF_DAY_WS = card_of_day_ws
        GS_PACKS_WS = packs_ws
        GS_AUTO_NURTURE_WS = auto_nurture_ws # <-- Присваиваем, даже если None
        print(">>> Google Sheets: успешно подключено к tatiataro_log.")
        # --- КОНЕЦ ПРИСВАИВАНИЯ ---

    except Exception as e:
        # Этот except срабатывает, если произошла ошибка ДО присваивания переменных (например, ошибка открытия таблицы)
        print("Google Sheets init error", type(e).__name__)
        GS_CLIENT = None
        GS_SHEET = None
        GS_USERS_WS = None
        GS_ACTIONS_WS = None
        GS_NURTURE_WS = None
        GS_CARD_OF_DAY_WS = None
        GS_PACKS_WS = None
        GS_AUTO_NURTURE_WS = None # <-- Важно: сбросить и новую переменную тоже
    
def load_json(name):
    path = os.path.join(TEXTS_DIR, name)
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)

def load_packs_from_sheets():
    """Загружаем расклады из листа 'packs' в Google Sheets."""
    global PACKS_DATA
    if GS_PACKS_WS is None:
        print(">>> load_packs_from_sheets: лист 'packs' не найден")
        return
    try:
        records = GS_PACKS_WS.get_all_records(numericise_ignore=["all"])
        packs = {}
        for row in records:
            code = row.get("code", "").strip()
            if not code or code == "other" or len(f"pack_select:{code}".encode()) > 64:
                continue
            packs[code] = {
                "emoji": row.get("emoji", "").strip(),
                "title": row.get("title", "").strip(),
                "description": row.get("description", "").strip(),
                "filename": row.get("filename", "").strip(),
            }
        PACKS_DATA = packs
        print(f">>> load_packs_from_sheets: загружено {len(PACKS_DATA)} раскладов")
        return True
    except Exception as e:
        print(f">>> load_packs_from_sheets error: {e}")

CARDS = load_json("cards.json")
NURTURE_UNSUB = load_json("nurture_unsub.json")
NURTURE_SUB = load_json("nurture_sub.json")

CARD_KEYS = list(CARDS.keys())

# ===== утилиты дат и текста =====


def esc_md2(text: str) -> str:
    if text is None:
        return ""
    text = text.replace("\\", "\\\\")
    chars = r'_*[]()~`>#+-=|{}.!'
    for ch in chars:
        text = text.replace(ch, "\\" + ch)
    return text


def parse_iso(dt_str: str) -> datetime | None:
    try:
        dt = datetime.fromisoformat(dt_str)
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except Exception:
        return None


def load_last_report_ts():
    return parse_iso(STATE.data.get("report_ts", "")) or datetime.now(UTC) - timedelta(hours=1)


def save_last_report_ts(ts):
    STATE.put("report_ts", ts.isoformat(timespec="seconds"))


def restore_user(uid, data):
    data["series"] = funnel.active(STATE, uid, datetime.now(MSK))
    data["series_done"] = bool(funnel.enrolled(STATE, uid)) or bool(STATE.data.get(f"lead:{uid}"))
    data["mail"] = STATE.data.get(f"mail:{uid}", "legacy")
    for kind in ("meta", "dice"):
        key = f"{kind}:{uid}"
        if key in STATE.data:
            data[f"{kind}_used"] = int(STATE.data[key] == datetime.now(MSK).date().isoformat())
            data[f"last_{kind}_date"] = datetime.now(MSK).date()


def receives(uid):
    preference = STATE.data.get(f"mail:{uid}")
    if preference is None and SERIES:
        return funnel.active(STATE, uid, datetime.now(MSK))
    return preference != "off"


async def deliver(bot, uid, text, *, guard=None, **options):
    if not receives(uid):
        return False
    await asyncio.sleep(0.06)
    if not receives(uid) or (guard and not guard()):
        return False
    try:
        await bot.send_message(chat_id=uid, text=text, **options)
    except RetryAfter as exc:
        await asyncio.sleep(float(exc.retry_after) + 1)
        if not receives(uid) or (guard and not guard()):
            return False
        await bot.send_message(chat_id=uid, text=text, **options)
    return True


def approval(text, days):
    return hashlib.sha256(json.dumps([text.strip(), str(days).strip()]).encode()).hexdigest()


def log_start_to_sheet(user, card_key: str | None):
    """Лог входа пользователя в лист users."""
    if GS_USERS_WS is None:
        return
    date_iso = datetime.now(UTC).isoformat(timespec="seconds")
    row = [
        str(user.id),
        user.username or "",
        user.first_name or "",
        card_key or "",
        date_iso,
        "unsub",
    ]
    try:
        GS_USERS_WS.append_row(row, value_input_option="RAW")
        USERS_CACHE["timestamp"] = 0
    except Exception as e:
        print(f">>> log_start_to_sheet error: {e}")


def log_action_to_sheet(user, action: str, source: str = "unknown"):
    """Лог действия пользователя в лист actions."""
    if GS_ACTIONS_WS is None:
        return
    ts_iso = datetime.now(UTC).isoformat(timespec="seconds")
    row = [
        str(user.id),
        user.username or "",
        user.first_name or "",
        action,
        source,
        ts_iso,
    ]
    try:
        GS_ACTIONS_WS.append_row(row, value_input_option="RAW")
        ACTIONS_CACHE["timestamp"] = 0
    except Exception as e:
        print(f">>> log_action_to_sheet error: {e}")


def log_nurture_to_sheet(user_id: int, card_key: str, segment: str,
                         day_num: int, status: str, error_msg: str = ""):
    """Лог nurture-сообщения в лист nurture."""
    if GS_NURTURE_WS is None:
        return
    sent_at = datetime.now(UTC).isoformat(timespec="seconds")
    row = [
        str(user_id),
        card_key,
        segment,
        str(day_num),
        sent_at,
        status,
        error_msg,
        "",  # subscribed_after
    ]
    try:
        GS_NURTURE_WS.append_row(row, value_input_option="RAW")
    except Exception as e:
        print(f">>> log_nurture_to_sheet error: {e}")

# ===== чтение из Google Sheets =====

def log_card_of_day_publish(card_name: str, mode: str = "auto"):
    """Логируем публикацию карты дня в Google Sheets."""
    if GS_ACTIONS_WS is None:
        return
    ts_iso = datetime.now(UTC).isoformat(timespec="seconds")
    row = [
        "0",  # system
        "bot",
        "card_of_day",
        f"card_of_day_publish_{card_name}",
        mode,
        ts_iso,
    ]
    try:
        GS_ACTIONS_WS.append_row(row, value_input_option="RAW")
        ACTIONS_CACHE["timestamp"] = 0
    except Exception as e:
        print("Card audit error", type(e).__name__)

def get_card_of_day_stats(days: int = 7) -> str:
    """Статистика по карте дня за последние N дней."""
    rows = load_actions()
    if not rows:
        return esc_md2("Статистика карты дня пока пуста.")
    
    now = datetime.now(UTC)
    since = now - timedelta(days=days)
    
    card_publishes = []
    for r in rows:
        ts_iso = r.get("ts_iso", "").strip()
        action = r.get("action", "").strip()
        
        if "card_of_day" not in action:
            continue
        
        ts = parse_iso(ts_iso)
        if ts is None or ts < since:
            continue
        
        card_publishes.append(r)
    
    if not card_publishes:
        return esc_md2(f"За последние {days} дней карта дня не публиковалась.")
    
    total = len(card_publishes)
    auto_count = sum(1 for r in card_publishes if r.get("source") == "auto")
    manual_count = sum(1 for r in card_publishes if r.get("source") == "manual")
    
    lines = []
    lines.append(esc_md2(f"Статистика карты дня за {days} дней"))
    lines.append("")
    lines.append(esc_md2(f"Всего публикаций: {total}"))
    lines.append(esc_md2(f"Автоматических (🤖): {auto_count}"))
    lines.append(esc_md2(f"Ручных (👋): {manual_count}"))
    
    return "\n".join(lines)

def load_users() -> list[dict]:
    """Читаем всех пользователей из листа users."""
    if GS_USERS_WS is None:
        return []
    try:
        records = GS_USERS_WS.get_all_records(numericise_ignore=["all"])
        # гарантируем строковые user_id
        for r in records:
            r["user_id"] = str(r.get("user_id", "")).strip()
            r["card_key"] = (r.get("card_key") or "").strip()
            r["date_iso"] = (r.get("date_iso") or "").strip()
            r["subscribed"] = (r.get("subscribed") or "").strip()
        return records
    except Exception as e:
        print(f">>> load_users (Sheets) error: {e}")
        return []


def load_actions() -> list[dict]:
    """Читаем лог действий из листа actions."""
    if GS_ACTIONS_WS is None:
        return []
    try:
        records = GS_ACTIONS_WS.get_all_records(numericise_ignore=["all"])
        for r in records:
            r["user_id"] = str(r.get("user_id", "")).strip()
            r["action"] = (r.get("action") or "").strip()
            r["source"] = (r.get("source") or "").strip()
            r["ts_iso"] = (r.get("ts_iso") or "").strip()
            r["username"] = (r.get("username") or "").strip()
            r["first_name"] = (r.get("first_name") or "").strip()
        return records
    except Exception as e:
        print(f">>> load_actions (Sheets) error: {e}")
        return []


def load_nurture_rows() -> list[dict]:
    """Читаем nurture-лог из листа nurture."""
    if GS_NURTURE_WS is None:
        return []
    try:
        records = GS_NURTURE_WS.get_all_records(numericise_ignore=["all"])
        for r in records:
            r["user_id"] = str(r.get("user_id", "")).strip()
            r["card_key"] = (r.get("card_key") or "").strip()
            r["segment"] = (r.get("segment") or "").strip()
            r["day_num"] = str(r.get("day_num", "")).strip()
            r["sent_at"] = (r.get("sent_at") or "").strip()
            r["status"] = (r.get("status") or "").strip()
            r["error_msg"] = (r.get("error_msg") or "").strip()
            r["subscribed_after"] = (r.get("subscribed_after") or "").strip()
        return records
    except Exception as e:
        print(f">>> load_nurture_rows (Sheets) error: {e}")
        return []

# ===== обновление статуса подписки в Sheets =====


def update_subscription_flags(statuses):
    """Одно чтение и одна пакетная запись для всех изменённых строк."""
    if not statuses or GS_USERS_WS is None:
        return
    try:
        rows = GS_USERS_WS.get_all_values()
        id_col = rows[0].index("user_id")
        sub_col = rows[0].index("subscribed")
        cells = []
        for number, row in enumerate(rows[1:], 2):
            if len(row) <= id_col:
                continue
            status = statuses.get(row[id_col].strip())
            if status and (len(row) <= sub_col or row[sub_col] != status):
                cells.append({"range": gspread.utils.rowcol_to_a1(number, sub_col + 1),
                              "values": [[status]]})
        if cells:
            GS_USERS_WS.batch_update(cells, raw=True)
            USERS_CACHE["timestamp"] = 0
    except Exception as exc:
        print("Ошибка обновления подписок:", type(exc).__name__)

# ===== КЭШ RAM =====

def get_cached_users():
    import time as t  # ФИКС конфликта!
    now = t.time()
    if now - USERS_CACHE['timestamp'] > CACHE_TTL:
        print("🔄 Кэш users обновлён")
        USERS_CACHE['data'] = load_users()
        USERS_CACHE['timestamp'] = now
    return USERS_CACHE['data']

def get_cached_actions():
    import time as t  # ФИКС конфликта!
    now = t.time()
    if now - ACTIONS_CACHE['timestamp'] > CACHE_TTL:
        print("🔄 Кэш actions обновлён")
        ACTIONS_CACHE['data'] = load_actions()
        ACTIONS_CACHE['timestamp'] = now
    return ACTIONS_CACHE['data']

# ===== лимиты попыток на день =====

def _normalize_daily_counters(user_data: dict):
    today = datetime.now(MSK).date()

    last_meta_date = user_data.get("last_meta_date")
    last_dice_date = user_data.get("last_dice_date")

    if last_meta_date != today:
        user_data["last_meta_date"] = today
        user_data["meta_used"] = 0
    if last_dice_date != today:
        user_data["last_dice_date"] = today
        user_data["dice_used"] = 0

    user_data.setdefault("meta_used", 0)
    user_data.setdefault("dice_used", 0)


def get_meta_left(user_data: dict) -> int:
    _normalize_daily_counters(user_data)
    used = user_data.get("meta_used", 0)
    return max(0, 1 - used)


def get_dice_left(user_data: dict) -> int:
    _normalize_daily_counters(user_data)
    used = user_data.get("dice_used", 0)
    return max(0, 1 - used)


def build_main_keyboard(user_data: dict) -> InlineKeyboardMarkup:
    meta_left = get_meta_left(user_data)
    dice_left = get_dice_left(user_data)

    meta_text = f"🃏 Метафорическая карта ({meta_left})"
    dice_text = f"🎲 Помощь кубика ({dice_left})"

    mail = user_data.get("mail", "legacy")
    controls = []
    if mail != "on":
        controls.append(InlineKeyboardButton("🔔 Подсказки и серия Тати", callback_data="subscribe"))
    if mail != "off":
        controls.append(InlineKeyboardButton("🔕 Отписаться", callback_data="unsubscribe"))
    keyboard = [
        [InlineKeyboardButton("📢 Перейти в канал", url=CHANNEL_LINK)],
        controls,
        [InlineKeyboardButton(meta_text, callback_data="meta_card_today")],
        [InlineKeyboardButton(dice_text, callback_data="dice_today")],
        [InlineKeyboardButton("📚 Запись на расклад", callback_data="packs_menu")],
    ]
    if SERIES and mail != "off":
        if user_data.get("series"):
            keyboard.append([InlineKeyboardButton("Остановить серию", callback_data="series:stop")])
        elif not user_data.get("series_done") and STATE.data.get("series_version") != "paused":
            keyboard.append([InlineKeyboardButton("🌿 14 дней с Тати", callback_data="series:info")])
    return InlineKeyboardMarkup(keyboard)


def get_pack_description(code: str) -> tuple[str, str, str]:
    """Получаем описание расклада из загруженных данных."""
    if code in PACKS_DATA:
        pack = PACKS_DATA[code]
        return pack["title"], pack["description"], pack["filename"]
    else:
        return "Расклад", "Описание этого расклада появится чуть позже.", ""

# ===== отправка картинок =====


async def send_random_meta_card(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat is None and update.callback_query:
        chat = update.callback_query.message.chat

    if chat is None:
        return

    files = []
    for name in os.listdir(META_CARDS_DIR):
        lower = name.lower()
        if lower.endswith(".jpg") or lower.endswith(".jpeg"):
            files.append(os.path.join(META_CARDS_DIR, name))

    if not files:
        await chat.send_message("Пока нет ни одной карты в папке meta_cards.")
        return

    path = random.choice(files)

    with open(path, "rb") as f:
        try:
            await chat.send_photo(
                photo=f,
                caption="🃏 Ваша метафорическая карта на сегодня",
            )
            return True
        except TimedOut:
            await chat.send_message(
                "Сейчас не получилось отправить карту (таймаут Telegram).\n"
                "Попробуй, пожалуйста, ещё раз чуть позже."
                "Для связи пиши мне в ЛС @Tatiataro18"
            )
        except Exception as e:
            print(f"send_random_meta_card error: {e}")
            await chat.send_message(
                "Произошла ошибка при отправке карты. Попробуй ещё раз позже."
                "Для связи пиши мне в ЛС @Tatiataro18"
            )


async def send_random_dice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat is None and update.callback_query:
        chat = update.callback_query.message.chat

    if chat is None:
        return

    files = []
    for name in os.listdir(DICE_DIR):
        lower = name.lower()
        if lower.endswith(".jpg") or lower.endswith(".jpeg"):
            files.append(os.path.join(DICE_DIR, name))

    if not files:
        await chat.send_message("Кубик пока не положили в папку dice.")
        return

    path = random.choice(files)

    with open(path, "rb") as f:
        try:
            await chat.send_photo(
                photo=f,
                caption="🎲 Ответ кубика:",
            )
            return True
        except TimedOut:
            await chat.send_message(
                "Сейчас не получилось отправить картинку кубика (таймаут Telegram).\n"
                "Попробуй, пожалуйста, ещё раз чуть позже."
                "Для связи пиши мне в ЛС @Tatiataro18"
            )
        except Exception as e:
            print(f"send_random_dice error: {e}")
            await chat.send_message(
                "Произошла ошибка при отправке кубика. Попробуй ещё раз позже."
                "Для связи пиши мне в ЛС @Tatiataro18"
            )

# ===== nurture: подсчёт subscribed_after в Sheets =====

def load_card_of_the_day() -> dict | None:
    """Загружаем случайную карту дня из Google Sheets."""
    global GS_CARD_OF_DAY_WS
    if GS_CARD_OF_DAY_WS is None and GS_SHEET is not None:
        GS_CARD_OF_DAY_WS = GS_SHEET.worksheet(CARD_OF_DAY_SHEET_NAME)
    if GS_CARD_OF_DAY_WS is None:
        return None
    try:
        records = GS_CARD_OF_DAY_WS.get_all_records(numericise_ignore=["all"])
        if not records:
            return None
        
        # Получаем веса
        weights = []
        for record in records:
            weight = record.get("weight", 1)
            try:
                weight = float(weight) if weight else 1
                if weight < 0:
                    weight = 1
            except (ValueError, TypeError):
                weight = 1
            weights.append(weight)
        
        # Выбираем карту
        selected = random.choices(records, weights=weights, k=1)[0]
        return selected
    except Exception as e:
        print("Card read error", type(e).__name__)
        return None

# --- НОВАЯ ФУНКЦИЯ ДЛЯ РАССЫЛКИ ---

async def handle_broadcast_request(update: Update, context: ContextTypes.DEFAULT_TYPE, message_text: str):
    """Обрабатывает запрос на рассылку от администратора."""
    query = update.callback_query
    user = query.from_user


    # Загрузка списка пользователей
    users = await sheets(get_cached_users) # Используем кэшированную функцию, если доступна

    if not users:
        error_msg = "❌ Не удалось получить список пользователей для рассылки."
        await query.edit_message_text(error_msg)
        print(error_msg)
        return

    # Вызов функции рассылки
    report = await broadcast_message_to_users_html(context.bot, users, message_text) # Вызываем новую версию

    # Отправка отчета администратору
    escaped_message_text = html.escape(message_text[:200])
    report_html = f"<b>📤 ЗАПРОС НА РАССЫЛКУ ОТПРАВЛЕН</b>\n\n<b>Сообщение:</b>\n<pre>{escaped_message_text}</pre>\n\n---\n\n{report}"
    try:
        # Попробуем отредактировать сообщение с запросом
        await query.edit_message_text(
            text=report_html,
            parse_mode='HTML'
        )
    except Exception:
        # Если невозможно отредактировать (например, слишком длинное), отправим новое
        await query.message.reply_text(
            text=report_html,
            parse_mode='HTML'
        )

    print(f"📤 Рассылка завершена. Отчет отправлен администратору {user.id}.")

# --- НОВАЯ ВЕРСИЯ broadcast_message_to_users для генерации HTML отчета ---
async def broadcast_message_to_users_html(bot, user_list, message_text):
    """
    Выполняет рассылку сообщения указанному списку пользователей.

    Args:
        bot: Экземпляр бота telegram.ext.Application.
        user_list (list): Список словарей пользователей (например, из load_users).
                           Должен содержать ключ 'user_id'.
        message_text (str): Текст сообщения для рассылки.

    Returns:
        str: Отформатированный HTML отчет о результатах рассылки.
    """
    success_count = 0
    failure_count = 0
    failure_details = []

    unique_user_ids = set()
    for user_data in user_list:
        user_id_str = user_data.get("user_id", "").strip()
        if user_id_str:
            try:
                user_id_int = int(user_id_str)
                if user_id_int > 0 and receives(user_id_int):
                    unique_user_ids.add(user_id_int)
            except ValueError:
                print(f"⚠️ Неверный ID пользователя: '{user_id_str}', пропущен.")

    total_recipients = len(unique_user_ids)

    if total_recipients == 0:
        return "❌ Не найдено корректных ID пользователей для рассылки."

    print(f"📢 Начинаю рассылку (всего {total_recipients} уникальных пользователей)")

    for user_id in unique_user_ids:
        try:
            if not await deliver(bot, user_id, message_text):
                continue
            success_count += 1
            print(f"✅ Сообщение успешно отправлено пользователю {user_id}")
        except Exception as e:
            failure_count += 1
            error_detail = f"user_id: {user_id}, error: {type(e).__name__} - {str(e)}"
            failure_details.append(error_detail)
            print(f"❌ Ошибка при отправке пользователю {user_id}: {e}")

    # Формируем HTML-отчет
    report_parts = []
    report_parts.append("<b>📢 РЕЗУЛЬТАТЫ РАССЫЛКИ</b>")
    report_parts.append(f"Всего пользователей для рассылки: <b>{total_recipients}</b>")
    report_parts.append(f"✅ Успешно доставлено: <b>{success_count}</b>")
    report_parts.append(f"❌ Не доставлено: <b>{failure_count}</b>")
    report_parts.append("---")

    if failure_details:
        report_parts.append("<b>Детали ошибок:</b>")
        for detail in failure_details[:8]:
            # Экранируем детали ошибки для HTML
            escaped_detail = html.escape(detail[:180])
            report_parts.append(f"<pre>{escaped_detail}</pre>")
        report_parts.append("---")

    return "\n".join(report_parts)

# --- ОБНОВЛЁННАЯ ФУНКЦИЯ ДЛЯ АВТОМАТИЧЕСКОЙ РАССЫЛКИ С ИСПОЛЬЗОВАНИЕМ ОТДЕЛЬНОЙ ВКЛАДКИ ---
async def auto_nurture_broadcast(context: ContextTypes.DEFAULT_TYPE):
    """
    Функция автоматической рассылки по воронке.
    Вызывается JobQueue по расписанию.
    Читает настройки из вкладки 'auto_nurture', строка 1.
    Проверяет историю отправок в той же вкладке.
    Использует глобальную переменную GS_AUTO_NURTURE_WS.
    """
    print("🔄 Запуск автоматической воронки из вкладки 'auto_nurture'...")
    bot = context.bot

    # Проверяем, инициализирована ли глобальная переменная GS_AUTO_NURTURE_WS
    if GS_AUTO_NURTURE_WS is None:
        print("❌ Ошибка: GS_AUTO_NURTURE_WS не инициализирована или вкладка не найдена при старте.")
        return

    try:
        worksheet = GS_AUTO_NURTURE_WS # <-- ИСПОЛЬЗУЕМ ГЛОБАЛЬНУЮ ПЕРЕМЕННУЮ
    except Exception as e:
        print(f"❌ Ошибка доступа к вкладке 'auto_nurture': {e}")
        return

    # 1. Чтение настроек из строки 1
    try:
        settings_row = await sheets(worksheet.row_values, 1) # Получаем первую строку
        if len(settings_row) < 8: # Проверяем, достаточно ли колонок (user_id, username, first_name, action, sent_date, status, error_msg, text, period)
            print("❌ Недостаточно данных в строке 1 вкладки 'auto_nurture'. Ожидаемые колонки: user_id, username, first_name, action, sent_date, status, error_msg, text, period")
            return

        # Сопоставляем значения с колонками
        # Предполагаем порядок: A, B, C, D, E, F, G, H, I
        #                       user_id, username, first_name, action, sent_date, status, error_msg, text, period
        # Индексация в Python с 0: 0      1         2            3       4          5       6          7     8
        stored_text = settings_row[7].strip() if len(settings_row) > 7 else "" # Колонка H (индекс 7)
        stored_period_str = settings_row[8].strip() if len(settings_row) > 8 else "" # Колонка I (индекс 8)

        if STATE.data.get("auto_approval") != approval(stored_text, stored_period_str):
            return "paused"
        if not stored_text:
            print("❌ Текст для рассылки не задан (колонка 'text' в строке 1 пуста).")
            return
        try:
            stored_period_days = int(stored_period_str)
            if not 1 <= stored_period_days <= 999999:
                print("❌ Период рассылки должен быть положительным числом.")
                return
        except ValueError:
            print(f"❌ Неверный формат периода: '{stored_period_str}'. Должно быть целое число дней.")
            return

    except Exception as e:
        print(f"❌ Ошибка чтения настроек из строки 1: {e}")
        return

    print(f"📋 Найдены настройки: период = {stored_period_days} дней")

    # 2. Загрузка истории отправок (все строки, кроме первой)
    try:
        all_rows = await sheets(worksheet.get_all_values)
        if len(all_rows) <= 1:
            history_rows = [] # Нет истории, только настройки
        else:
            history_rows = all_rows[1:] # Берём все строки, кроме первой (настройки)
    except Exception as e:
        print(f"❌ Ошибка загрузки истории из вкладки 'auto_nurture': {e}")
        return

    # 3. Формирование словаря last_sent_date_per_user_id
    last_sent_date_per_user_id = {}
    for row in history_rows:
        if len(row) > 4: # Проверяем, что есть user_id и sent_date
            user_id_str = row[0].strip() # Колонка A
            sent_date_str = row[4].strip() # Колонка E (sent_date)
            if user_id_str and sent_date_str:
                try:
                    # Предполагаем формат YYYY-MM-DD
                    sent_date_obj = datetime.strptime(sent_date_str, "%Y-%m-%d").date()
                    # Если для одного user_id есть несколько записей, берём самую последнюю
                    existing_date = last_sent_date_per_user_id.get(user_id_str)
                    if existing_date is None or sent_date_obj > existing_date:
                        last_sent_date_per_user_id[user_id_str] = sent_date_obj
                except ValueError:
                    print(f"⚠️ Неверный формат даты в истории для user_id {user_id_str}: '{sent_date_str}'")

    # 4. Загрузка *всех* пользователей из основной вкладки (предположим, это USERS_SHEET_NAME, к которому у нас есть доступ через GS_USERS_WS, но проще использовать get_cached_users/load_users)
    # Используем вашу существующую функцию для получения пользователей
    users = await sheets(get_cached_users) # или load_users(), если у вас нет кэша

    if not users:
        print("❌ Не удалось получить список пользователей для автоматической воронки из основной вкладки.")
        return

    # 5. Определение даты "N дней назад"
    cutoff_date = (datetime.now(UTC).date()) - timedelta(days=stored_period_days)
    print(f"📅 Пороговая дата (до которой НЕ отправляем): {cutoff_date}")

    # 6. Фильтрация и отправка
    users_to_notify = {}

    for user_data in users:
        user_id_str = user_data.get("user_id", "").strip()
        if not user_id_str.isascii() or not user_id_str.isdigit() or int(user_id_str) <= 0:
            continue

        if funnel.active(STATE, user_id_str, datetime.now(MSK)) or STATE.data.get(f"lead:{user_id_str}"):
            continue
        last_sent_date = last_sent_date_per_user_id.get(user_id_str)
        # Отправляем, если:
        # a) Пользователь никогда не получал это сообщение (last_sent_date is None)
        # b) Последнее получение было раньше cutoff_date (т.е. прошло >= stored_period_days дней)
        if last_sent_date is None or last_sent_date <= cutoff_date:
            users_to_notify[user_id_str] = user_data

    total_to_notify = len(users_to_notify)
    print(f"📢 Найдено {total_to_notify} пользователей для отправки.")

    if total_to_notify == 0:
        return

    success_count = 0
    failure_count = 0
    successful_notifications = []

    for user_id_str in users_to_notify:
        if STATE.data.get("auto_approval") != approval(stored_text, stored_period_str):
            break
        try:
            if not await deliver(bot, int(user_id_str), stored_text):
                continue
            success_count += 1
            print(f"✅ Авто-воронка ({stored_period_days} дней) успешно отправлена пользователю {user_id_str}")
            successful_notifications.append(user_id_str)
        except Exception as e:
            failure_count += 1
            error_type = type(e).__name__
            print(f"❌ Ошибка при отправке авто-воронки пользователю {user_id_str}: {error_type} - {e}")
            # Здесь можно логировать ошибку в отдельную колонку, если нужно

    # 7. Запись результатов в вкладку 'auto_nurture'
    if successful_notifications:
        try:
            current_date_str = datetime.now(UTC).strftime("%Y-%m-%d")
            rows_to_append = []
            for user_id_str in successful_notifications:
                # Попробуем получить username и first_name из основного списка
                user_info = users_to_notify[user_id_str]
                username = user_info.get("username", "")
                first_name = user_info.get("first_name", "")

                new_row = [
                    user_id_str,  # A - user_id
                    username,     # B - username
                    first_name,   # C - first_name
                    "auto_nurture", # D - action (тип рассылки)
                    current_date_str, # E - sent_date
                    "sent",       # F - status
                    "",           # G - error_msg (пусто при успехе)
                    stored_text,  # H - text (для истории, можно сократить)
                    str(stored_period_days) # I - period (для истории)
                ]
                rows_to_append.append(new_row)

            if rows_to_append:
                await sheets(worksheet.append_rows, rows_to_append) # Добавляем строки в конец
                print(f"✅ Записано {len(rows_to_append)} строк об отправке в вкладку 'auto_nurture'.")
        except Exception as write_e:
            print(f"❌ Ошибка записи результата в Google Sheets: {write_e}")

    print(f"🏁 Автоматическая воронка завершена. Успешно: {success_count}, Ошибки: {failure_count}")


    return f"sent={success_count}, failed={failure_count}"


def photo_source(folder, filename):
    """Ссылка для Telegram или локальный файл из каталога изображений."""
    url = urlparse(filename)
    if url.scheme in ("https", "http"):
        if url.hostname == "drive.google.com":
            parts = url.path.split("/")
            file_id = (parts[3] if len(parts) > 3 and parts[1:3] == ["file", "d"]
                       else parse_qs(url.query).get("id", [""])[0])
            if file_id:
                from urllib.parse import urlencode
                return "https://drive.google.com/uc?" + urlencode({"export": "download", "id": file_id})
        return filename
    if not filename or os.path.basename(filename) != filename or "\\" in filename:
        return None
    if not os.path.isdir(folder):
        return None
    for name in os.listdir(folder):
        if name.casefold() == filename.casefold() and name.lower().endswith((".jpg", ".jpeg", ".png")):
            path = os.path.join(folder, name)
            if os.path.isfile(path) and not os.path.islink(path):
                from pathlib import Path
                return Path(path)
    return None


def card_window(now):
    return (7, 5) <= (now.hour, now.minute) < (12, 0)


def card_preflight(day, manual):
    if not manual and not STATE.card_enabled():
        return "disabled"
    return STATE.card_status(day)[1]


async def send_card_of_the_day_to_channel(context, *, manual=False):
    now = datetime.now(MSK)
    date_key = now.date().isoformat()
    if not manual and not card_window(now):
        return "outside"
    status = await sheets(card_preflight, date_key, manual)
    if status:
        return status
    card_data = await sheets(load_card_of_the_day)
    if not card_data:
        return "retry"
    file_name = card_data.get("file_name", "").strip()
    card_title = card_data.get("card_title", "").strip()
    text = card_data.get("text", "").strip()

    # Генерируем заголовок с датой и днём
    if not file_name or not text:
        return "retry"

    months_ru = {
        1: "января", 2: "февраля", 3: "марта", 4: "апреля",
        5: "мая", 6: "июня", 7: "июля", 8: "августа",
        9: "сентября", 10: "октября", 11: "ноября", 12: "декабря"
    }
    
    month = months_ru[now.month]
    days_ru = {
        0: "Понедельник", 1: "Вторник", 2: "Среда", 3: "Четверг",
        4: "Пятница", 5: "Суббота", 6: "Воскресенье"
    }
    weekday = days_ru[now.weekday()]
    
    header = f"{now.day} {month} 🔔 {weekday}\n\n"
    text = header + text
    
    photo = photo_source(CARD_OF_DAY_DIR, file_name)
    if not photo:
        print("Карта дня: изображение не найдено")
        return "retry"
    current = datetime.now(MSK)
    if current.date() != now.date() or (not manual and not card_window(current)):
        return "outside"
    if not manual and not await sheets(STATE.card_enabled):
        return "disabled"
    row = await sheets(STATE.reserve_card, date_key)
    if row is None:
        return "reserved"
    try:
        await context.bot.send_photo(chat_id=CHANNEL_USERNAME, photo=photo,
                                     caption=text, parse_mode=ParseMode.HTML,
                                     read_timeout=35, write_timeout=35)
    except (BadRequest, Forbidden, RetryAfter) as exc:
        # Telegram explicitly rejected this request.
        print("Card rejected", type(exc).__name__, flush=True)
        failure = "retry"
        if isinstance(exc, RetryAfter):
            failure = f"wait:{int(datetime.now(MSK).timestamp()) + exc.retry_after + 1}"
        await sheets(STATE.finish, row, failure)
        return "retry"
    except Exception as exc:
        print("Card delivery uncertain", type(exc).__name__, flush=True)
        await sheets(STATE.finish, row, "uncertain")
        return "uncertain"
    await sheets(STATE.finish, row, "posted")
    await sheets(log_card_of_day_publish, card_title, "manual" if manual else "auto")
    return "sent"


async def card_tick(context):
    now = datetime.now(MSK)
    day = now.date().isoformat()
    if not card_window(now) or context.bot_data.get("confirmed_card") == day:
        return
    try:
        status = await send_card_of_the_day_to_channel(context)
    except Exception as exc:
        status = type(exc).__name__
    if status in ("sent", "posted"):
        context.bot_data["confirmed_card"] = day
        return
    if status in ("disabled", "outside"):
        return
    print("Card check", status, flush=True)
    if (now.hour, now.minute) < (7, 12):
        return
    await card_alert(context, now)


async def card_alert(context, now):
    day = now.date().isoformat()
    if not ADMIN_IDS:
        return
    try:
        if not await sheets(STATE.claim, "card_alert", day):
            return
    except Exception:
        # No shared ledger. Limit emergency alerts to one per running bot.
        if not hasattr(context, "bot_data"):
            if not context.local_alert(day):
                return
        elif context.bot_data.get("card_alert") == day:
            return
        else:
            context.bot_data["card_alert"] = day
    for uid in ADMIN_IDS:
        try:
            await context.bot.send_message(
                chat_id=uid, text="⚠️ Нет подтверждения публикации карты дня. "
                "Проверьте канал и журнал bot_jobs перед ручной отправкой.")
        except Exception as exc:
            print("Card alert error", type(exc).__name__, flush=True)


async def publish_manual_card(message, context):
    try:
        status = await send_card_of_the_day_to_channel(context, manual=True)
    except Exception as exc:
        print("Manual card error", type(exc).__name__, flush=True)
        status = "unknown"
    await message.reply_text({
        "sent": "Карта опубликована в канале.",
        "posted": "Сегодня карта уже опубликована.",
        "reserved": "Уже есть попытка публикации за сегодня. Проверьте канал. Повтор пока заблокирован.",
        "uncertain": "Telegram не подтвердил отправку. Проверьте канал. Повтор заблокирован во избежание дубля.",
        "retry": "Отправка не состоялась. Повторите попытку позже.",
    }.get(status, "Публикация не подтверждена. Проверьте канал и журнал bot_jobs."))

async def test_day_card(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Ручной запуск карты дня только для админа."""
    user = update.effective_user
    if user.id not in ADMIN_IDS:
        await update.message.reply_text("Эта команда только для администратора.")
        return

    await publish_manual_card(update.message, context)

async def reload_packs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return
    if await sheets(load_packs_from_sheets):
        result = f"✅ Загружено раскладов: {len(PACKS_DATA)}"
    else:
        result = "Не удалось обновить расклады. Проверьте лист packs."
    await update.effective_message.reply_text(result)

def update_nurture_subscribed_after(history, statuses, now):
    """Фиксируем первую известную проверку через сутки после успешной доставки."""
    changes = []
    for row in history:
        sent = parse_iso(row.get("sent_at", ""))
        status = statuses.get(row.get("user_id"))
        if (row.get("status") != "ok" or row.get("subscribed_after") or not status
                or not sent or now - sent < timedelta(days=1)):
            continue
        changes.append({"range": row["_cell"], "values": [["yes" if status == "sub" else "no"]]})
    if changes:
        try:
            GS_NURTURE_WS.batch_update(changes, raw=True)
        except Exception as exc:
            print("Ошибка записи статусов в nurture:", type(exc).__name__)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop("mail_editor", None)
    print(">>> /start handler called")

    user = update.effective_user
    restore_user(user.id, context.user_data)
    context.user_data.pop("request", None)
    args = context.args

    # разбираем аргументы /start
    source = "direct"
    card_key = ""
    special_start = ""  # channel / rasklad / другое спец-значение

    if args:
        arg0 = args[0]
        if arg0 == "channel":
            source = "channel"
            special_start = "channel"
        elif arg0 == "rasklad":
            source = "channel"
            special_start = "rasklad"
        elif arg0 == "day_card":  # добавили этот случай
            source = "card_of_day"
            special_start = "day_card"
        elif arg0 in CARDS:
            source = "qr"
            card_key = arg0
        else:
            source = "direct"

    # текстовая логика под разные сценарии
    if card_key and card_key in CARDS:
        # заход по конкретной карте (QR)
        card = CARDS[card_key]
        text = f"{card['title']}\n\n" + card["body"].format(channel=CHANNEL_USERNAME)
        info_text = (
            f"Если откликается эта карта — загляните в {CHANNEL_USERNAME}.\n"
            "Там больше раскладов, разборов и примеров, как такие состояния "
            "проигрываются в реальной жизни."
            "Для связи пиши мне в ЛС @Tatiataro18"
        )

    elif special_start == "rasklad":
        # заход из поста «хочу личный расклад»
        text = (
            "Вижу, что ты пришёл за личным раскладом. 💫\n\n"
            "Напиши, пожалуйста, пару слов про свою ситуацию:\n"
            "– про что хочешь посмотреть (отношения, деньги, выбор, путь и т.п.);\n"
            "– как тебе комфортно получать разбор (голосом, текстом, поэтапно).\n\n"
            "Я посмотрю запрос и предложу несколько форматов по глубине и стоимости."
            "Или сразу пиши мне в ЛС @Tatiataro18"
        )
        info_text = (
            f"Если по ходу переписки захочешь ещё подумать — в {CHANNEL_USERNAME} "
            "много бесплатных раскладов и примеров разборов."
        )

    elif special_start == "day_card":
        text = (
            "Вижу, что ты пришёл из карты дня! 🃏\n\n"
            "Если эта карта откликается — можешь вернуться в основное меню и вытянуть ещё одну, "
            "или сделать индивидуальный расклад для более глубокого разбора."
            "Для связи пиши мне в ЛС @Tatiataro18"
        )
        info_text = (
            f"Подписывайся на {CHANNEL_USERNAME}, чтобы не пропускать карты дня. "
            "Здесь же можешь использовать метафорические карты и кубик выбора."
        )

    elif card_key:
        # неизвестный card_key (на всякий случай)
        text = (
            "Для этой карты пока нет расшифровки, но вы можете заглянуть в канал {channel} "
            "и найти подсказки для своей ситуации там."
        ).format(channel=CHANNEL_USERNAME)
        info_text = (
            f"Загляните в {CHANNEL_USERNAME} — там больше раскладов и разборов, "
            "можно найти подсказки под свою ситуацию."
        )

    else:
        # обычный /start без параметров
        text = (
            "Привет! Это бот с таро‑мини‑раскладами.\n\n"
            "Здесь можно каждый день вытягивать метафорическую карту и бросать кубик выбора, "
            "а ещё оставить запрос на личный расклад.\n"
            "Для связи пиши мне в ЛС @Tatiataro18"
        )
        info_text = (
            f"Подписывайся на {CHANNEL_USERNAME}, чтобы не пропускать расклады и подсказки, "
            "а здесь жми кнопки ниже — начнём с карты и кубика."
        )

    # лог в Google Sheets

    # лог действия (вход)
    action_name = "enter_from_channel" if source == "channel" else "enter_bot"

    if update.message:
        await update.message.reply_text(text)

        reply_markup = build_main_keyboard(context.user_data)
        await update.message.reply_text(info_text, reply_markup=reply_markup)
        if special_start == "rasklad" and update.effective_chat.type == "private":
            await begin_request(update.message, context, "Личный расклад")
        await sheets(log_start_to_sheet, user, card_key)
        await sheets(log_action_to_sheet, user, action_name, source)
    else:
        print(">>> WARNING: update.message is None в /start")

async def button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data
    user = query.from_user
    user_id = user.id
    if not isinstance(data, str):
        await query.answer()
        return
    if data.startswith("st:"):
        if user_id not in ADMIN_IDS or update.effective_chat.type != "private":
            await query.answer("Только для администратора", show_alert=True)
            return
        if data in ("st:version", "st:version:refresh"):
            await query.answer()
            await show_version(query.message, refresh=query if data == "st:version:refresh" else None)
            return
        if not data.startswith("st:broadcast_start"):
            context.user_data.pop("mail_editor", None)
    await query.answer()

    user_data = context.user_data
    _normalize_daily_counters(user_data)

    restore_user(user_id, user_data)
    if data.startswith("st:") or data in ("main_menu", "packs_menu"):
        user_data.pop("request", None)
    if data in ("consent:yes", "consent:no"):
        if SERIES and update.effective_chat.type == "private":
            await funnel.consent(query, STATE, SERIES, data.split(":")[1])
        return
    if data.startswith("series:"):
        if not SERIES or update.effective_chat.type != "private":
            return
        parts = data.split(":")
        if len(parts) == 2 and parts[1] in ("info", "join", "stop"):
            try:
                await funnel.user_action(query, STATE, SERIES, parts[1])
            except Exception as exc:
                print("Series settings:", type(exc).__name__)
                await query.message.reply_text("Не удалось проверить настройки. Попробуйте позже.")
            return
        if len(parts) != 3 or not parts[1].isdigit() or parts[2] not in ("packs", "menu", "request"):
            return
        data = funnel.ACTIONS[parts[2]]
        try:
            await sheets(funnel.log, SERIES[1], user_id, parts[1], "click")
        except Exception as exc:
            print("Series click:", type(exc).__name__)
        await sheets(log_action_to_sheet, user, "series_click", parts[1])
    if data in ("subscribe", "unsubscribe"):
        value = "on" if data == "subscribe" else "off"
        await sheets(STATE.put, f"mail:{user_id}", value)
        if value == "off" and SERIES and funnel.active(STATE, user_id, datetime.now(MSK)):
            await sheets(STATE.put, f"series:{user_id}", "stopped")
            await sheets(funnel.log, SERIES[1], user_id, 0, "stop")
        restore_user(user_id, user_data)
        await query.message.reply_text(
            "Рассылки в личные сообщения включены." if value == "on" else
            "Рассылки отключены. Бот по-прежнему отвечает на команды.",
            reply_markup=build_main_keyboard(user_data))
        if value == "on" and SERIES and not funnel.enrolled(STATE, user_id):
            await funnel.user_action(query, STATE, SERIES, "join")

    elif data.startswith("request:"):
        await confirm_request(update, context, data)

    elif data == "main_menu":
        await query.message.reply_text(
            "Главное меню:",
            reply_markup=build_main_keyboard(context.user_data),
        )

    elif data == "meta_card_today":
        meta_used = user_data.get("meta_used", 0)
        if meta_used >= 1:
            await query.message.reply_text(
            "❌ Только 1 карта в день!\n\n"
            "Приходите за картой завтра",
            reply_markup=build_main_keyboard(user_data)
            )
        elif await send_random_meta_card(update, context):
            user_data["meta_used"] = meta_used + 1
            await sheets(STATE.put, f"meta:{user_id}", datetime.now(MSK).date().isoformat())
            await sheets(log_action_to_sheet, user, "meta_card", "bot")
            await query.edit_message_reply_markup(reply_markup=build_main_keyboard(user_data))

    elif data == "dice_today":
        _normalize_daily_counters(user_data)  # ← КЛЮЧЕВОЙ ФИКС!
        dice_used = user_data.get('dice_used', 0)
        if dice_used >= 1:
            await query.message.reply_text(
            "❌ Только 1 кубик в день!\n\n"
            "Приходите за кубиком завтра 🎲",
            reply_markup=build_main_keyboard(user_data)
            )
        else:
            instr_text = """
    🎲 ПОМОЩЬ КУБИКА
    
    1. Сформулируйте вопрос ДА/НЕТ в голове:
    • Получу ли я повышение?
    • Стоит ли сегодня ехать?
    
    2. Нажмите кнопку для ответа!
            """
            keyboard = [[InlineKeyboardButton("🎲 Получить ответ", callback_data="dice_today_confirm")]]
            await query.edit_message_text(instr_text, reply_markup=InlineKeyboardMarkup(keyboard))
    
    elif data == "dice_today_confirm":
        _normalize_daily_counters(user_data)  # ← ЕЩЁ РАЗ для точности
        dice_used = user_data.get('dice_used', 0)
        if dice_used >= 1:
            await query.message.reply_text(
                "❌ Только 1 кубик в день!\n\n"
                "Приходите завтра 🎲",
                reply_markup=build_main_keyboard(user_data)
            )
        elif await send_random_dice(update, context):
            user_data["dice_used"] = 1
            await sheets(STATE.put, f"dice:{user_id}", datetime.now(MSK).date().isoformat())
            await sheets(log_action_to_sheet, user, "dice", "bot")
            
            await query.edit_message_text(
                "🎲 *Ответ получен!*\n\n"
                "(Смотрите на кубик!)",
                reply_markup=build_main_keyboard(user_data),
                parse_mode=ParseMode.MARKDOWN
            )
        
    elif data == "st:request_contact":
        context.user_data["request_contact_editor"] = {"chat": update.effective_chat.id}
        current = await current_request_contact()
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Отмена", callback_data="st:menu")
        ]])
        await query.message.reply_text(
            f"Сейчас после заявки отправляется {current}.\n"
            "Отправьте новый контакт в формате @username или https://t.me/username.\n"
            "Он сохранится в общих настройках и начнёт использоваться без перезапуска.",
            reply_markup=keyboard)

    elif data == "st:menu":
        context.user_data.pop("request_contact_editor", None)
        await query.message.reply_text(version_info.admin_title(), reply_markup=get_admin_keyboard())

    elif data == "st:reload_packs":
        await reload_packs(update, context)
        return
        
    elif data == "packs_menu":
        await sheets(log_action_to_sheet, user, "pack_open", "bot")
        # подменю с раскладами (генерируем из PACKS_DATA)
        packs_keyboard = [
            [InlineKeyboardButton("📝 Свой запрос", callback_data="pack:other")],
        ]
        # Добавляем кнопки раскладов из Google Sheets
        for code in PACKS_DATA.keys():
            pack = PACKS_DATA[code]
            emoji = pack.get("emoji", "")
            title = pack.get("title", "").split(" — ")[0]  # берём только до " — "
            button_text = f"{emoji} {title}"
            packs_keyboard.append(
                [InlineKeyboardButton(button_text, callback_data=f"pack:{code}")]
            )
        
        await query.message.reply_text(
            "Выбери расклад, который откликается или нажми «Свой вопрос»:",
            reply_markup=InlineKeyboardMarkup(packs_keyboard),
    )
        
    elif data == "pack:other":
        if update.effective_chat.type == "private":
            await begin_request(query.message, context, "Свой запрос")

    elif data.startswith("pack:"):
        # показать описание выбранного расклада и кнопку "выбрать"
        code = data.split(":", 1)[1]
        title, desc, filename = get_pack_description(code)
        if code in PACKS_DATA:
            await sheets(log_action_to_sheet, user, "pack_view", code)
    
        text = f"{title}\n\n{desc}"
    
        select_keyboard = [
            [InlineKeyboardButton("✅ Выбрать этот расклад", callback_data=f"pack_select:{code}")],
            [InlineKeyboardButton("⬅️ Назад к списку", callback_data="packs_menu")],
        ]
    
        markup = InlineKeyboardMarkup(select_keyboard)
        photo = photo_source(PACKS_DIR, filename)
        if photo and len(text) <= 1024:
            try:
                await query.message.reply_photo(photo=photo, caption=text, reply_markup=markup)
                return
            except Exception as exc:
                print("Не удалось отправить фото расклада:", type(exc).__name__)
        while len(text) > 4000:
            await query.message.reply_text(text[:4000])
            text = text[4000:]
        await query.message.reply_text(text, reply_markup=markup)

    elif data.startswith("pack_select:"):
        code = data.split(":", 1)[1]
        if code in PACKS_DATA and update.effective_chat.type == "private":
            title, _, _ = get_pack_description(code)
            await begin_request(query.message, context, f"{title} ({code})")
            await sheets(log_action_to_sheet, user, f"pack_select_{code}", "bot")

    elif data.startswith("st:"):
        await handle_stats_callback(update, context, data)

# --- ОБРАБОТЧИК ЗАЯВОК ---
def normalize_request_contact(value):
    value = (value or "").strip()
    if value.startswith("@"):
        username = value[1:]
    else:
        try:
            parsed = urlparse(value)
        except ValueError:
            return None
        if (parsed.scheme.lower() != "https" or parsed.netloc.lower() not in ("t.me", "telegram.me")
                or parsed.query or parsed.fragment):
            return None
        username = parsed.path.strip("/")
        if parsed.path not in (f"/{username}", f"/{username}/"):
            return None
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", username):
        return None
    return f"https://t.me/{username}"


def _read_request_contact():
    if STATE.settings is None:
        return DEFAULT_REQUEST_CONTACT_URL
    rows = STATE.settings.get_all_values()
    matches = [index for index, row in enumerate(rows, 1)
               if row and row[0] == REQUEST_CONTACT_KEY and len(row) > 1]
    if not matches:
        return DEFAULT_REQUEST_CONTACT_URL
    return normalize_request_contact(rows[matches[-1] - 1][1]) or DEFAULT_REQUEST_CONTACT_URL


def _save_request_contact(value):
    if STATE.settings is None:
        raise RuntimeError("Settings storage unavailable")
    rows = STATE.settings.get_all_values()
    matches = [index for index, row in enumerate(rows, 1)
               if row and row[0] == REQUEST_CONTACT_KEY]
    if matches:
        row_index = matches[-1]
        STATE.settings.update(range_name=f"B{row_index}", values=[[value]], raw=True)
    else:
        result = STATE.settings.append_row([REQUEST_CONTACT_KEY, value], value_input_option="RAW")
        row_index = STATE.appended(result)
    STATE.rows[REQUEST_CONTACT_KEY] = row_index
    STATE.data[REQUEST_CONTACT_KEY] = value


async def current_request_contact():
    try:
        return await sheets(_read_request_contact)
    except Exception as exc:
        print("Request contact read failed", type(exc).__name__)
        return normalize_request_contact(STATE.data.get(REQUEST_CONTACT_KEY)) or DEFAULT_REQUEST_CONTACT_URL


def request_contact_keyboard(url):
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("✉️ Написать тарологу", url=url)
    ]])


async def begin_request(message, context, title):
    context.user_data.pop("mail_editor", None)
    context.user_data["request"] = {"title": title}
    await message.reply_text(
        f"Расклад «{title}». Напишите вопрос одним сообщением. Вы увидите его перед отправкой. "
        "После подтверждения вопрос, ваш Telegram ID и имя пользователя будут сохранены "
        "в таблице и переданы администратору. Отмена — /cancel.")


async def cancel(update, context):
    context.user_data.pop("mail_editor", None)
    context.user_data.pop("request_contact_editor", None)
    context.user_data.pop("request", None)
    await update.message.reply_text("Ввод отменён.")


async def confirm_request(update, context, data):
    q = update.callback_query
    user = update.effective_user
    draft = context.user_data.get("request", {})
    if update.effective_chat.type != "private" or data.split(":")[-1] != draft.get("key"):
        await q.message.reply_text("Черновик устарел. Откройте расклад заново.")
        return
    context.user_data.pop("request")
    if data.startswith("request:cancel:"):
        await q.edit_message_text("Заявка отменена.")
        return
    try:
        row = await sheets(STATE.request, user.id, user.username or "", draft["title"], draft["text"])
    except Exception as exc:
        print("Request save failed", type(exc).__name__)
        contact_url = await current_request_contact()
        await q.message.reply_text(
            "Не удалось сохранить заявку. Напишите тарологу, чтобы договориться напрямую.",
            reply_markup=request_contact_keyboard(contact_url))
        return
    STATE.data[f"lead:{user.id}"] = "new"
    if SERIES and funnel.active(STATE, user.id, datetime.now(MSK)):
        try:
            await sheets(STATE.put, f"series:{user.id}", "stopped")
            await sheets(funnel.log, SERIES[1], user.id, 0, "request")
        except Exception as exc:
            print("Series lead:", type(exc).__name__)
    for admin in ADMIN_IDS:
        try:
            await context.bot.send_message(chat_id=admin, text=(
                f"Заявка №{row} — {draft['title']}\n@{user.username or '—'} · {user.id}\n"
                + draft["text"]), disable_web_page_preview=True)
        except Exception as exc:
            print("Request notification failed", type(exc).__name__)
    contact_url = await current_request_contact()
    await q.edit_message_text(
        f"Заявка №{row} записана. Чтобы обсудить расклад, напишите тарологу.",
        reply_markup=request_contact_keyboard(contact_url))


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # --- ОБЯЗАТЕЛЬНО В НАЧАЛЕ ФУНКЦИИ ---
    if not update.message:
        return
    contact_editor = context.user_data.get("request_contact_editor")
    if (contact_editor and update.effective_chat.type == "private"
            and update.effective_user.id in ADMIN_IDS
            and contact_editor["chat"] == update.effective_chat.id):
        raw = (update.message.text or "").strip()
        contact_url = normalize_request_contact(raw)
        if not contact_url:
            await update.message.reply_text(
                "Не удалось распознать ссылку. Отправьте @username или HTTPS-ссылку вида https://t.me/username.")
            return
        try:
            await sheets(_save_request_contact, contact_url)
        except Exception as exc:
            print("Request contact save failed", type(exc).__name__)
            await update.message.reply_text("Не удалось сохранить ссылку в bot_settings. Попробуйте позже.")
            return
        context.user_data.pop("request_contact_editor", None)
        await update.message.reply_text(
            f"Ссылка сохранена. После заявки клиент получит кнопку «Написать тарологу» → {contact_url}",
            reply_markup=get_admin_keyboard())
        return

    editor = context.user_data.get("mail_editor")
    if editor and update.effective_user.id in ADMIN_IDS and editor["chat"] == update.effective_chat.id:
        text = (update.message.text or "").strip()
        if not text or len(text) > 3500:
            await update.message.reply_text("Введите от 1 до 3500 символов.")
            return
        if editor["mode"] == "manual":
            key = secrets.token_hex(8)
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Отправить получателям", callback_data=f"st:broadcast_start:{key}")],
                [InlineKeyboardButton("Отменить", callback_data="st:menu")],
            ])
            editor.update(text=text, key=key)
            await update.message.reply_text("Предпросмотр рассылки с учётом отписок:\n\n" + text,
                                            reply_markup=keyboard)
            return
        period = editor["mode"] == "period"
        if period and not (text.isascii() and text.isdigit() and len(text) <= 6 and int(text) > 0):
            await update.message.reply_text("Введите положительное целое число дней до 999999.")
            return
        try:
            await sheets(STATE.put, "auto_approval", "")
            await sheets(GS_AUTO_NURTURE_WS.update, range_name="I1" if period else "H1",
                                      values=[[int(text) if period else text]], raw=True)
        except Exception as exc:
            print("Ошибка сохранения авторассылки:", type(exc).__name__)
            await update.message.reply_text("Не удалось сохранить. Проверьте лист auto_nurture.")
            return
        context.user_data.pop("mail_editor", None)
        await update.message.reply_text("Сохранено. Включите рассылку после проверки в меню авторассылки.", reply_markup=get_admin_keyboard())
        return

    text = (update.message.text or "").strip()
    if update.effective_chat.type != "private":
        return
    draft = context.user_data.get("request")
    if draft:
        if not 1 <= len(text) <= 3000:
            await update.message.reply_text("Введите от 1 до 3000 символов.")
            return
        key = secrets.token_hex(8)
        draft.update(text=text, key=key)
        await update.message.reply_text(
            f"{draft['title']}\n\n{text}\n\nСохранить заявку и отправить администратору?",
            disable_web_page_preview=True, reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("Отправить", callback_data=f"request:send:{key}"),
                InlineKeyboardButton("Отменить", callback_data=f"request:cancel:{key}")]]))
    elif "расклад" in text.lower():
        await begin_request(update.message, context, "Личный расклад")


async def admin_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    context.user_data.pop("mail_editor", None)
    context.user_data.pop("request_contact_editor", None)
    user = update.effective_user
    if user.id not in ADMIN_IDS:
        await update.message.reply_text("❌ Только админ!")
        return
    
    context.user_data.pop("request", None)
    await update.message.reply_text(version_info.admin_title(), reply_markup=get_admin_keyboard())


async def version_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private" and update.effective_user.id in ADMIN_IDS:
        await show_version(update.message)


async def show_version(message, refresh=None):
    text = await version_info.report()
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Проверить ещё раз", callback_data="st:version:refresh")],
        [InlineKeyboardButton("История на GitHub", url=f"https://github.com/{version_info.REPO}/commits/main")],
        [InlineKeyboardButton("⬅️ В админку", callback_data="st:menu")],
    ])
    if refresh is None:
        await message.reply_text(text, reply_markup=keyboard)
        return
    try:
        await refresh.edit_message_text(text, reply_markup=keyboard)
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


async def send_report(query, text):
    """Делим отчёт между строками, сохраняя экранирование Markdown."""
    send = query.edit_message_text
    chunk = ""
    for line in text.splitlines(keepends=True):
        if len(chunk) + len(line) > 4000 and chunk.strip():
            await send(chunk, parse_mode=ParseMode.MARKDOWN_V2, disable_web_page_preview=True)
            send = query.message.reply_text
            chunk = ""
        if len(line) > 4000:
            line = line[:3980].rstrip("\\") + "…\n"
        chunk += line
    if chunk.strip():
        await send(chunk, parse_mode=ParseMode.MARKDOWN_V2, disable_web_page_preview=True)


async def handle_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE, data: str):
    # --- ОБЪЯВЛЯЕМ ВСЕ GLOBAL ПЕРЕМЕННЫЕ В НАЧАЛЕ ФУНКЦИИ ---
    # ------------------------------

    query = update.callback_query
    user = query.from_user
    if user.id not in ADMIN_IDS:
        await query.edit_message_text("Эта функция только для администратора.")
        return

    parts = data.split(":")
    action = parts[1]

    # --- НОВОЕ ДЕЙСТВИЕ ДЛЯ АВТОРАССЫЛКИ (исправлено для настроек в строке 1 и HTML) ---
    if action.startswith("series"):
        try:
            await funnel.admin(query, STATE, SERIES, parts)
        except Exception as exc:
            print("Series admin:", type(exc).__name__)
            await query.message.reply_text("Проверьте листы воронки и доступ к Google Таблицам.")
        return

    if action in ("auto_enable", "auto_pause"):
        fingerprint = ""
        if action == "auto_enable":
            row = await sheets(GS_AUTO_NURTURE_WS.row_values, 1)
            if (len(row) < 9 or not row[7].strip() or len(row[7]) > 3500 or not row[8].isdigit()
                    or not 1 <= int(row[8]) <= 999999 or len(parts) != 3
                    or approval(row[7], row[8])[:24] != parts[2]):
                await query.message.reply_text("Настройки изменились или не заполнены. Откройте меню заново.")
                return
            fingerprint = approval(row[7], row[8])
        await sheets(STATE.put, "auto_approval", fingerprint)
        await query.edit_message_text("Авторассылка включена." if fingerprint else "Авторассылка на паузе.",
                                      reply_markup=get_admin_keyboard())
        return

    if action == "auto_nurture_menu":
        # Открываем меню управления авторассылкой
        if GS_AUTO_NURTURE_WS is None:
            print("❌ Ошибка: GS_AUTO_NURTURE_WS не инициализирована или вкладка не найдена для меню.")
            current_text = "Ошибка подключения/Вкладка не найдена"
            current_period = "Ошибка подключения/Вкладка не найдена"
        else:
            try:
                worksheet = GS_AUTO_NURTURE_WS
                settings_row = await sheets(worksheet.row_values, 1) # <-- ПРАВИЛЬНО: строка 1
                current_text = settings_row[7] if len(settings_row) > 7 else "" # <-- ПРАВИЛЬНО: колонка H (индекс 7)
                current_period = settings_row[8] if len(settings_row) > 8 else "" # <-- ПРАВИЛЬНО: колонка I (индекс 8)
            except gspread.exceptions.WorksheetNotFound:
                print("❌ Вкладка 'auto_nurture' не найдена для меню (но переменная была инициализирована как None).")
                current_text = "Вкладка не найдена"
                current_period = "Вкладка не найдена"
            except Exception as e:
                print(f"❌ Ошибка чтения настроек авторассылки в меню: {e}")
                current_text = "Ошибка загрузки"
                current_period = "Ошибка загрузки"

        # Экранируем полученные значения перед вставкой в HTML
        fingerprint = approval(current_text, current_period)
        enabled = STATE.data.get("auto_approval") == fingerprint
        escaped_current_text = html.escape(current_text[:3500]) # <-- Экранируем для HTML
        escaped_current_period = html.escape(str(current_period)) # <-- Экранируем для HTML

        instruction_html = (
            "<b>📤 МЕНЮ АВТОРАССЫЛКИ</b>\n\n"
            f"Статус — {'включена' if enabled else 'на паузе'}. После правок подтвердите настройки.\n\n"
            f"<b>Текущий текст:</b>\n<pre>{escaped_current_text}</pre>\n\n" # <-- Используем HTML
            f"<b>Текущий период (дней):</b> <code>{escaped_current_period}</code>\n\n" # <-- Используем HTML
            "Выберите, что изменить."
        )

        keyboard = [
            [InlineKeyboardButton("Приостановить" if enabled else "Подтвердить и включить в 13:00",
                                  callback_data="st:auto_pause" if enabled else f"st:auto_enable:{fingerprint[:24]}")],
            [InlineKeyboardButton("Изменить текст", callback_data="st:auto_text")],
            [InlineKeyboardButton("Изменить период", callback_data="st:auto_period")],
            [InlineKeyboardButton("❌ Закрыть", callback_data="st:menu")], # Возврат в меню
        ]
        # print(f"DEBUG: Sending HTML: {instruction_html}") # <-- Можно раскомментировать для отладки
        await query.edit_message_text(
            text=instruction_html,
            reply_markup=InlineKeyboardMarkup(keyboard),
            parse_mode='HTML' # <-- Указываем HTML
        )
        return
    
    if action in ("broadcast_menu", "auto_text", "auto_period"):
        modes = {"broadcast_menu": ("manual", "Введите текст рассылки для предпросмотра."),
                 "auto_text": ("text", "Введите новый текст авторассылки. Он сохранится сразу."),
                 "auto_period": ("period", "Введите период авторассылки в днях. Он сохранится сразу.")}
        mode, prompt = modes[action]
        keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("Отменить", callback_data="st:menu")]])
        await query.edit_message_text(prompt, reply_markup=keyboard)
        context.user_data["mail_editor"] = {"mode": mode, "chat": update.effective_chat.id}
        return

    if action == "broadcast_start":
        editor = context.user_data.get("mail_editor", {})
        if (len(parts) != 3 or editor.get("mode") != "manual"
                or editor.get("chat") != update.effective_chat.id or editor.get("key") != parts[2]):
            await query.message.reply_text("Черновик устарел. Откройте рассылку заново.")
            return
        context.user_data.pop("mail_editor")
        await handle_broadcast_request(update, context, editor["text"])
        return

    if action == "cod_status":
        current = CARD_OF_DAY_STATUS.get("enabled", True)
        await sheets(STATE.put, "card_mode", "manual" if current else "auto")
        CARD_OF_DAY_STATUS["enabled"] = not current
        new_status = "🤖 Авто" if CARD_OF_DAY_STATUS["enabled"] else "👋 Ручная"
        
        
        # Возвращаем в подменю карты дня
        keyboard = [
            [InlineKeyboardButton(f"⚙️ Режим: {new_status}", callback_data="st:cod_status")],
            [InlineKeyboardButton("Опубликовать карту в канале", callback_data="st:test_card")],
            [InlineKeyboardButton("⬅️ Назад в админ-меню", callback_data="st:menu")],
        ]
        await query.edit_message_reply_markup(reply_markup=InlineKeyboardMarkup(keyboard))
        return

        # ===== test_card =====
    if action == "test_card":
        await publish_manual_card(query.message, context)
        return
    
    # ===== reload_packs =====
    
    # ===== card_menu =====
    if action == "card_menu":
        cod_status = "🤖 Авто" if CARD_OF_DAY_STATUS.get("enabled", True) else "👋 Ручная"
        keyboard = [
            [InlineKeyboardButton(f"⚙️ Режим: {cod_status}", callback_data="st:cod_status")],
            [InlineKeyboardButton("🧪 Отправить карту дня в канал", callback_data="st:test_card")],
            [InlineKeyboardButton("⬅️ Назад в админ-меню", callback_data="st:menu")],
        ]
        await query.edit_message_text(
            "📅 Управление картой дня:",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return
    
    # ===== stats_menu =====
    if action == "stats_menu":
        keyboard = [
            [InlineKeyboardButton("📊 Сегодня: все карты", callback_data="st:today:all")],
            [InlineKeyboardButton("📊 Сегодня: по карте", callback_data="st:today:cards")],
            [InlineKeyboardButton("📅 Вчера: все карты", callback_data="st:yesterday:all")],
            [InlineKeyboardButton("📈 7 дней: все карты", callback_data="st:7days:all")],
            [InlineKeyboardButton("📬 Воронка: 7 дней", callback_data="st:nurture:7days")],
            [InlineKeyboardButton("🧭 Действия: сегодня", callback_data="st:actions:today")],
            [InlineKeyboardButton("🧭 Действия: вчера", callback_data="st:actions:yesterday")],
            [InlineKeyboardButton("🧭 Действия: 7 дней", callback_data="st:actions:7days")],
            [InlineKeyboardButton("⬅️ Назад в админ-меню", callback_data="st:menu")],
        ]
        await query.edit_message_text(
            "📊 Статистика:",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return
     
    # ===== reset_attempts =====
    if action == "reset_attempts":
        user_data = context.user_data
        await sheets(STATE.put, f"meta:{user.id}", "")
        await sheets(STATE.put, f"dice:{user.id}", "")
        user_data["meta_used"] = 0
        user_data["dice_used"] = 0
        today = datetime.now(MSK).date()
        user_data["last_meta_date"] = today
        user_data["last_dice_date"] = today
        await query.edit_message_reply_markup(
            reply_markup=build_main_keyboard(user_data)
        )
        return

    # ===== nurture =====
    if action == "nurture":
        text = await sheets(build_nurture_stats, days=7)
        await send_report(query, text)
        return

        # ===== users_menu =====
    if action == "users_menu":
        keyboard = [
            [InlineKeyboardButton("🆕 По последнему входу", callback_data="st:users_last")],
            [InlineKeyboardButton("📅 По первому входу", callback_data="st:users_first")],
            [InlineKeyboardButton("⬅️ Назад в админ-меню", callback_data="st:menu")],
        ]
        await query.edit_message_text(
            "👥 Список пользователей:",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return
    
    # ===== users_last =====
    if action == "users_last":
        text = await sheets(build_users_list, sort_by="last")
        await send_report(query, text)
        return
    
    # ===== users_first =====
    if action == "users_first":
        text = await sheets(build_users_list, sort_by="first")
        await send_report(query, text)
        return


    # ===== actions =====
    if action == "actions":
        period = parts[2] if len(parts) > 2 else "today"
        text = await sheets(build_actions_stats, period)
        await send_report(query, text)
        return

    # ===== today + cards =====
    if action == "today" and len(parts) > 2 and parts[2] == "cards":
        keyboard = []
        for key in CARD_KEYS:
            keyboard.append(
                [InlineKeyboardButton(key, callback_data=f"st:today:{key}")]
            )
        await query.edit_message_text(
            "Выберите карту для статистики за сегодня:",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    # ===== период и фильтр =====
    now = datetime.now(UTC)
    if action == "today":
        start_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end_dt = now
    elif action == "yesterday":
        y = now - timedelta(days=1)
        start_dt = y.replace(hour=0, minute=0, second=0, microsecond=0)
        end_dt = y.replace(hour=23, minute=59, second=59, microsecond=0)
    elif action == "7days":
        start_dt = now - timedelta(days=7)
        end_dt = now
    elif action == "alltime":
        start_dt = datetime(2000, 1, 1, tzinfo=UTC)
        end_dt = now
    else:
        await query.edit_message_text("Неизвестное действие.")
        return

    card_filter = parts[2] if len(parts) > 2 else "all"
    text = await build_stats_text(context, start_dt, end_dt, card_filter)
    await send_report(query, text)


def build_actions_stats(period: str) -> str:
    rows = get_cached_actions()  # ← БЫЛО: load_actions()
    if not rows:
        return esc_md2("Лог действий пока пуст.")

    now = datetime.now(UTC)

    if period == "today":
        start_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end_dt = now
        period_str = f"{start_dt.date()}"
    elif period == "yesterday":
        y = now - timedelta(days=1)
        start_dt = y.replace(hour=0, minute=0, second=0, microsecond=0)
        end_dt = y.replace(hour=23, minute=59, second=59, microsecond=0)
        period_str = f"{start_dt.date()}"
    elif period == "7days":
        start_dt = now - timedelta(days=7)
        end_dt = now
        period_str = f"{start_dt.date()} — {end_dt.date()}"
    else:
        start_dt = datetime(2000, 1, 1, tzinfo=UTC)
        end_dt = now
        period_str = "за всё время"

    filtered = []
    for r in rows:
        dt = parse_iso(r["ts_iso"])
        if dt is None:
            continue
        if not (start_dt <= dt <= end_dt):
            continue
        filtered.append(r)

    if not filtered:
        return esc_md2(f"В период {period_str} действий не было.")

    total = len(filtered)
    by_action = defaultdict(int)
    for r in filtered:
        by_action[r["action"]] += 1

    header = esc_md2(f"Действия пользователей за {period_str}")
    lines = [header, ""]
    lines.append(esc_md2(f"Всего действий: {total}"))
    for act, cnt in by_action.items():
        lines.append(esc_md2(f"{act}: {cnt}"))

    lines.append("")
    lines.append(esc_md2("Пользователи и их действия:"))

    filtered_sorted = sorted(filtered, key=lambda r: r["ts_iso"])
    for r in filtered_sorted:
        uid = r["user_id"]
        username = r["username"]
        first_name = r["first_name"]
        act = r["action"]
        src = r["source"]
        ts_iso = r["ts_iso"]

        if username:
            who = f"@{username}"
        elif first_name:
            who = f"{first_name} (id{uid})"
        else:
            who = f"id{uid}"

        line = f"{who} — {act} ({src}) — {ts_iso}"
        lines.append(esc_md2(line))

    return "\n".join(lines)


async def build_stats_text(context: ContextTypes.DEFAULT_TYPE,
                           start_dt: datetime,
                           end_dt: datetime,
                           card_filter: str) -> str:
    bot = context.bot
    users = await sheets(load_users)
    if not users:
        return esc_md2("Пока нет данных по переходам.")

    channel_id = CHANNEL_USERNAME

    filtered = []
    for row in users:
        dt = parse_iso(row["date_iso"])
        if dt is None:
            continue
        if not (start_dt <= dt <= end_dt):
            continue
        if card_filter != "all" and row["card_key"] != card_filter:
            continue
        filtered.append(row)

    if not filtered:
        return esc_md2("В выбранный период переходов не было.")

    total_clicks = len(filtered)
    unique_users = {r["user_id"] for r in filtered}

    real_status = {}
    for uid in unique_users:
        try:
            cm = await bot.get_chat_member(chat_id=channel_id, user_id=int(uid))
            real_status[uid] = "sub" if cm.status in ("creator", "administrator", "member") else "unsub"
        except Exception as exc:
            print("Ошибка проверки подписки:", type(exc).__name__)
    await sheets(update_subscription_flags, real_status)
    sub_users = {uid for uid in unique_users if real_status.get(uid) == "sub"}
    unsub_users = {uid for uid in unique_users if real_status.get(uid) == "unsub"}

    per_card_clicks = defaultdict(int)
    per_card_subs = defaultdict(int)
    for row in filtered:
        ck = row["card_key"] or "-"
        per_card_clicks[ck] += 1
        if real_status.get(row["user_id"]) == "sub":
            per_card_subs[ck] += 1

    period_str = f"{start_dt.date()} — {end_dt.date()}"
    if start_dt.date() == end_dt.date():
        period_str = f"{start_dt.date()}"

    header = esc_md2(f"Статистика за {period_str}")
    if card_filter != "all":
        header += esc_md2(f" по карте {card_filter}")

    lines = []
    lines.append(header)
    lines.append("")
    lines.append(esc_md2(f"Всего переходов: {total_clicks}"))
    lines.append(esc_md2(f"Уникальных людей: {len(unique_users)}"))
    lines.append(esc_md2(f"Подписчиков среди них: {len(sub_users)}"))
    lines.append(esc_md2(f"Не подписаны: {len(unsub_users)}"))
    lines.append(esc_md2(f"Статус неизвестен: {len(unique_users - sub_users - unsub_users)}"))

    if total_clicks > 0:
        conv = round(len(sub_users) / total_clicks * 100, 1)
        lines.append(esc_md2(f"Общая конверсия: {conv}%"))

    lines.append("")
    lines.append(esc_md2("По картам:"))

    for ck in sorted(per_card_clicks.keys()):
        c = per_card_clicks[ck]
        s = per_card_subs.get(ck, 0)
        conv = round(s / c * 100, 1) if c > 0 else 0
        lines.append(esc_md2(f"{ck}: переходов {c}, подписчиков {s}, конверсия {conv}%"))

    lines.append("")
    lines.append(esc_md2("Список пользователей:"))

    filtered_sorted = sorted(filtered, key=lambda r: r["date_iso"])

    for row in filtered_sorted:
        uid = row["user_id"]
        username = row["username"] or ""
        card = row["card_key"] or "-"
        date_iso = row["date_iso"]
        status = real_status.get(uid, "unknown")

        if username:
            name_part = f"@{username}"
        else:
            name_part = f"id{uid}"

        line = f"{name_part} — {card} — {date_iso} — {status}"
        lines.append(esc_md2(line))

    return "\n".join(lines)


def build_nurture_stats(days: int = 7) -> str:
    rows = load_nurture_rows()
    if not rows:
        return esc_md2("Лог автоворонки пока пуст.")

    now = datetime.now(UTC)
    since = now - timedelta(days=days)

    total_sent = 0
    by_segment = defaultdict(int)
    by_segment_conv = defaultdict(int)
    by_day_segment = defaultdict(int)

    for r in rows:
        sent_at = parse_iso(r["sent_at"])
        if sent_at is None or sent_at < since or r["status"] != "ok":
            continue
        total_sent += 1
        seg = r["segment"]
        day_num = r["day_num"]
        by_segment[seg] += 1
        key = f"{seg}_day_{day_num}"
        by_day_segment[key] += 1
        if r.get("subscribed_after") == "yes":
            by_segment_conv[seg] += 1

    if total_sent == 0:
        return esc_md2(f"За последние {days} дней nurture‑сообщений не отправлялось.")

    lines = []
    lines.append(esc_md2(f"Автоворонка за последние {days} дней"))
    lines.append("")
    lines.append(esc_md2(f"Всего отправлено сообщений: {total_sent}"))
    for seg in ("unsub", "sub"):
        if by_segment[seg]:
            conv = round(by_segment_conv[seg] / by_segment[seg] * 100, 1) if by_segment[seg] > 0 else 0
            lines.append(esc_md2(f"{seg}: отправлено {by_segment[seg]}, с отметкой подписки: {by_segment_conv[seg]} ({conv}%)"))

    lines.append("")
    lines.append(esc_md2("По шагам воронки:"))
    for key in sorted(by_day_segment.keys()):
        lines.append(esc_md2(f"{key}: {by_day_segment[key]}"))

    return "\n".join(lines)

def build_users_list(sort_by="last") -> str:
    """Список пользователей с первым и последним входом."""
    users = get_cached_users()
    if not users:
        return esc_md2("Пока нет пользователей в боте.")
    
    # Группируем по user_id, берём первый и последний вход
    by_user = {}
    for row in users:
        uid = row["user_id"].strip()
        if not uid:
            continue
        
        dt = parse_iso(row["date_iso"])
        if dt is None:
            continue
        
        username = row.get("username", "").strip()
        first_name = row.get("first_name", "").strip()
        
        if uid not in by_user:
            by_user[uid] = {
                "username": username,
                "first_name": first_name,
                "first_dt": dt,
                "last_dt": dt,
            }
        else:
            if dt < by_user[uid]["first_dt"]:
                by_user[uid]["first_dt"] = dt
            if dt > by_user[uid]["last_dt"]:
                by_user[uid]["last_dt"] = dt
    
    if not by_user:
        return esc_md2("Нет корректных данных о пользователях.")
    
    lines = []
    lines.append(esc_md2(f"Всего уникальных пользователей: {len(by_user)}"))
    lines.append("")
    
    # Сортировка
    if sort_by == "first":
        lines.append(esc_md2("Сортировка: по первому входу (старые сверху)"))
        sorted_users = sorted(by_user.items(), key=lambda x: x[1]["first_dt"])
    else:
        lines.append(esc_md2("Сортировка: по последнему входу (свежие сверху)"))
        sorted_users = sorted(by_user.items(), key=lambda x: x[1]["last_dt"], reverse=True)
    
    lines.append("")
    lines.append(esc_md2("Первый вход | Последний вход | Пользователь"))
    lines.append("")
    
    for uid, info in sorted_users:
        first = info["first_dt"].strftime("%Y-%m-%d %H:%M")
        last = info["last_dt"].strftime("%Y-%m-%d %H:%M")
        
        username = info["username"]
        first_name = info["first_name"]
        
        if username:
            name_part = f"@{username}"
        elif first_name:
            name_part = f"{first_name} (id{uid})"
        else:
            name_part = f"id{uid}"
        
        line = f"{first} | {last} | {name_part}"
        lines.append(esc_md2(line))
    
    return "\n".join(lines)

# ===== авто‑уведомления для админа =====

async def notify_admins_once(context: ContextTypes.DEFAULT_TYPE, force: bool = False):
    now = datetime.now(UTC)
    last_ts = load_last_report_ts()
    users = await sheets(load_users)
    if not users:
        if force:
            text = "🔔 Проверка автоуведомления.\nНовых переходов и подписчиков нет."
            for admin_id in ADMIN_IDS:
                try:
                    await context.bot.send_message(chat_id=admin_id, text=text)
                except Exception as e:
                    print(f"notify_admins_once send error to {admin_id}: {e}")
        return

    new_rows = []
    for row in users:
        dt = parse_iso(row["date_iso"])
        if dt is None:
            continue
        if dt > last_ts:
            new_rows.append(row)

    if not new_rows and not force:
        await sheets(save_last_report_ts, now)
        return

    new_clicks = len(new_rows)
    per_card_clicks = defaultdict(int)
    for r in new_rows:
        per_card_clicks[r["card_key"] or "-"] += 1

    bot = context.bot
    channel_id = CHANNEL_USERNAME
    unique_ids = {r["user_id"] for r in new_rows}
    new_subs = set()

    for uid in unique_ids:
        if not uid:
            continue
        try:
            cm = await bot.get_chat_member(chat_id=channel_id, user_id=int(uid))
            if cm.status in ("creator", "administrator", "member"):
                new_subs.add(uid)
        except Exception as e:
            print(f"notify get_chat_member error for {uid}: {e}")

    await sheets(update_subscription_flags, {uid: "sub" for uid in new_subs})
    if not new_rows and force:
        text = (
            "🔔 Проверка автоуведомления.\n"
            "За выбранный период новых переходов и подписчиков нет."
        )
    else:
        lines = []
        lines.append("🔔 Новые переходы по QR:")
        lines.append(f"Всего новых переходов: {new_clicks}")
        lines.append(f"Новых подписчиков (по факту в канале): {len(new_subs)}")
        lines.append("")
        lines.append("По картам за период:")
        for ck in sorted(per_card_clicks.keys()):
            lines.append(f"{ck}: {per_card_clicks[ck]}")
        text = "\n".join(lines)

    for admin_id in ADMIN_IDS:
        try:
            await context.bot.send_message(chat_id=admin_id, text=text)
        except Exception as e:
            print(f"notify_admins_once send error to {admin_id}: {e}")

    await sheets(save_last_report_ts, now)


async def notify_admins(context: ContextTypes.DEFAULT_TYPE):
    await notify_admins_once(context, force=False)


async def debug_notify(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if user.id not in ADMIN_IDS:
        await update.message.reply_text("Эта команда только для администратора.")
        return

    await update.message.reply_text("Запускаю тестовое автоуведомление...")
    await notify_admins_once(context, force=True)

# ===== автоворонка nurture (sub / unsub) =====


def qr_cycles(users, now):
    """First scan starts a 14-day cycle. Later scans in it only change the card."""
    visits = defaultdict(list)
    for row in users:
        uid = row.get("user_id", "")
        card = row.get("card_key", "")
        stamp = parse_iso(row.get("date_iso", ""))
        if uid.isascii() and uid.isdigit() and int(uid) > 0 and card in CARDS and stamp and stamp <= now:
            visits[uid].append((stamp.astimezone(MSK), card))

    cycles = {}
    for uid, scans in visits.items():
        scans.sort(key=lambda pair: pair[0])
        start = scans[0][0].date()
        for stamp, _ in scans:
            if (stamp.date() - start).days > 14:
                start = stamp.date()
        cycles[uid] = (start, scans[-1][1])
    return cycles


def qr_allowed(uid):
    if not receives(uid) or STATE.data.get(f"lead:{uid}"):
        return False
    enrollment = funnel.enrolled(STATE, uid)
    if not SERIES:
        # Keep the existing fallback audience if the series failed to load.
        return not enrollment
    # Opting into the limited series alone does not opt into QR follow-ups.
    return enrollment != "stopped" and STATE.data.get(f"mail:{uid}") == "on"


async def qr_membership(context, uid):
    member = await context.bot.get_chat_member(chat_id=CHANNEL_USERNAME, user_id=int(uid))
    subscribed = member.status in ("creator", "administrator", "member") or bool(
        getattr(member, "is_member", False))
    return "sub" if subscribed else "unsub"


async def qr_segment(context, uid, today):
    # All three recovery jobs may start together after a late boot.
    lock = context.bot_data.setdefault("qr_segment_lock", asyncio.Lock())
    async with lock:
        key = f"qr_segment:{uid}"
        date_key, _, segment = STATE.data.get(key, "").partition(":")
        if date_key == today and segment in ("sub", "unsub", "unknown"):
            return segment
        try:
            segment = await qr_membership(context, uid)
        except Exception as exc:
            print("QR membership check:", type(exc).__name__)
            segment = "unknown"
        await sheets(STATE.put, key, f"{today}:{segment}")
        return segment


async def qr_plans(context, cycles, now):
    """Use one membership snapshot for the three morning jobs, including after a restart."""
    plans = {}
    today = now.date().isoformat()
    for uid, (start, card) in cycles.items():
        age = (now.date() - start).days
        step = f"day_{age}"
        if not qr_allowed(uid) or not any(step in templates.get(card, {})
                                          for templates in (NURTURE_SUB, NURTURE_UNSUB)):
            continue
        try:
            segment = await qr_segment(context, uid, today)
        except Exception as exc:
            # No durable decision. Do not select either message for this user.
            print("QR segment storage:", type(exc).__name__)
            plans[uid] = None
            continue
        if segment == "unknown":
            continue
        templates = NURTURE_SUB if segment == "sub" else NURTURE_UNSUB
        template = templates.get(card, {}).get(step)
        if template:
            plans[uid] = (age, card, segment, template)
    return plans


async def nurture_job(context: ContextTypes.DEFAULT_TYPE):
    users = await sheets(load_users)
    if not users or GS_NURTURE_WS is None:
        return
    now = datetime.now(MSK)
    try:
        header, *rows = await sheets(GS_NURTURE_WS.get_all_values)
        fields = {"user_id", "card_key", "segment", "day_num", "sent_at", "status",
                  "error_msg", "subscribed_after"}
        if not fields.issubset(header):
            return
        col = header.index("subscribed_after") + 1
        history = [dict(zip(header, row), _cell=gspread.utils.rowcol_to_a1(i, col))
                   for i, row in enumerate(rows, 2)]
    except Exception as exc:
        print("Ошибка чтения истории nurture:", type(exc).__name__)
        return

    cycles = qr_cycles(users, now)
    routes = await qr_plans(context, cycles, now)
    plans = {uid: plan for uid, plan in routes.items() if plan is not None}
    delivered = set()
    follow_up = set()
    for entry in history:
        uid = entry.get("user_id")
        if entry.get("status") != "ok" or uid not in cycles:
            continue
        sent = parse_iso(entry.get("sent_at", ""))
        if not sent or sent.astimezone(MSK).date() >= cycles[uid][0]:
            delivered.add((uid, entry.get("day_num")))
        if sent and not entry.get("subscribed_after") and now - sent >= timedelta(days=1):
            follow_up.add(uid)

    statuses = {uid: plan[2] for uid, plan in plans.items()}
    for uid in follow_up:
        if not qr_allowed(uid):
            continue
        try:
            statuses[uid] = await qr_membership(context, uid)
        except Exception as exc:
            print("QR follow-up:", type(exc).__name__)

    sent_count = failed = 0
    for uid, (days, card_key, segment, template) in plans.items():
        if (uid, str(days)) in delivered:
            continue
        try:
            if not await deliver(context.bot, int(uid), template.format(channel=CHANNEL_USERNAME),
                                 guard=lambda uid=uid: qr_allowed(uid)):
                continue
        except Exception as exc:
            failed += 1
            await sheets(log_nurture_to_sheet, int(uid), card_key, segment, days, "error", type(exc).__name__)
        else:
            sent_count += 1
            await sheets(log_nurture_to_sheet, int(uid), card_key, segment, days, "ok")

    await sheets(update_subscription_flags, statuses)
    await sheets(update_nurture_subscribed_after, history, statuses, now)
    return f"sent={sent_count}, failed={failed}"


async def daily_reminder_job(context: ContextTypes.DEFAULT_TYPE):
    users = await sheets(load_users)
    if not users:
        return

    bot = context.bot
    unique_ids = {int(uid) for row in users if (uid := row.get("user_id", ""))
                  and uid.isascii() and uid.isdigit() and int(uid) > 0}

    text = (
        "Доброе утро! 🌅\n\n"
        "На сегодня снова доступны:\n"
        "🃏 1 попытка вытянуть метафорическую карту\n"
        "🎲 1 бросок кубика выбора\n\n"
        "Нажми /start, чтобы начать свой день с подсказки и задать вопрос.\n"
        "Если чувствуешь, что ситуация повторяется — можно сделать индивидуальный развернутый расклад, "
        "просто напиши «РАСКЛАД» в ответ на сообщение бота."
    )

    now = datetime.now(MSK)
    plans = await qr_plans(context, qr_cycles(users, now), now)
    sent = failed = 0
    for uid in unique_ids:
        if str(uid) in plans or funnel.active(STATE, uid, now):
            continue
        try:
            sent += int(await deliver(bot, uid, text))
        except Exception:
            failed += 1
    return f"sent={sent}, failed={failed}"

# ===== входная точка =====


async def scheduled(context):
    name, callback = context.job.data
    day = datetime.now(MSK).date().isoformat()
    row = await sheets(STATE.claim, name, day)
    if row is None:
        return
    try:
        result = await callback(context)
    except Exception as exc:
        await sheets(STATE.finish, row, "error:" + type(exc).__name__)
        raise
    await sheets(STATE.finish, row, result or "finished")


async def series_job(context):
    if not SERIES:
        return "unavailable"
    now = datetime.now(MSK)
    users = await sheets(load_users)
    if not users:
        return "users unavailable"
    plans = await qr_plans(context, qr_cycles(users, now), now)
    return await funnel.run(context, STATE, SERIES, GS_ACTIONS_WS, CHANNEL_USERNAME, CHANNEL_LINK,
                            deliver, skip_today=plans.keys())


async def record_render_start(context):
    """Last observed startup only. Admin replies always use this process's SHA."""
    try:
        await sheets(STATE.put, "render_last_started_sha", version_info.RUNNING_SHA)
        _, diagnostic = await version_info.lookup(probe=True)
        await sheets(STATE.put, "render_version_check",
                     f"{datetime.now(MSK):%Y-%m-%d %H:%M:%S} МСК / {version_info.RUNNING_SHA} / {diagnostic}")
    except Exception as exc:
        print("Render start marker unavailable:", type(exc).__name__, flush=True)


def main():
    global SERIES
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN не задан")

    # инициализируем Google Sheets
    init_gs_client()
    if GS_SHEET is not None:
        STATE.connect(GS_SHEET)
        try:
            SERIES = funnel.connect(GS_SHEET)
            funnel.initialize(STATE, SERIES)
            print("Series ready", flush=True)
        except Exception as exc:
            SERIES = None
            print("Series unavailable:", type(exc).__name__, flush=True)
        CARD_OF_DAY_STATUS["enabled"] = STATE.data.get("card_mode") != "manual"
    elif GS_SERVICE_JSON and GS_SHEET_ID:
        raise RuntimeError("Google Sheets unavailable")
    load_packs_from_sheets()

    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", admin_menu))
    app.add_handler(CommandHandler("version", version_command))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(CommandHandler("test_day_card", test_day_card))
    app.add_handler(CommandHandler("debug_notify", debug_notify))
    app.add_handler(CallbackQueryHandler(button))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(CommandHandler("reload_packs", reload_packs))

    print(">>> Starting bot with built‑in webhook server")

    base_url = os.getenv("BASE_URL")
    if not base_url:
        raise RuntimeError("BASE_URL не задан")

    job_queue = app.job_queue
    if (version_info.RUNNING_SHA and STATE.settings is not None
            and STATE.data.get("render_last_started_sha") != version_info.RUNNING_SHA):
        job_queue.run_once(record_render_start, when=20, name="render_start")
    job_queue.run_repeating(
        notify_admins,
        interval=1800,
        first=300,
    )
    job_queue.run_daily(card_tick, time=dt_time(4, 5, tzinfo=UTC), name="card_of_day",
                        job_kwargs={"misfire_grace_time": 120})
    job_queue.run_repeating(card_tick, interval=180, first=5, name="card_recovery")
    print("Card recovery ready", flush=True)
    for name, hour, minute, callback in (
        ("daily_reminder", 7, 6, daily_reminder_job),
        ("nurture", 7, 10, nurture_job),
        ("series", 7, 9, series_job),
        ("auto_nurture_job", 13, 0, auto_nurture_broadcast),
    ):
        job_queue.run_daily(scheduled, time=dt_time(hour - 3, minute, tzinfo=UTC), name=name,
                            data=(name, callback), job_kwargs={"misfire_grace_time": 120})
        now = datetime.now(MSK)
        due = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if due <= now < due + timedelta(minutes=15):
            job_queue.run_once(scheduled, when=5, name=f"recover_{name}", data=(name, callback))

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path="",
        webhook_url=base_url,
        secret_token=os.getenv("WEBHOOK_SECRET") or secrets.token_urlsafe(32),
        allowed_updates=None,
    )


if __name__ == "__main__":
    main()











































































