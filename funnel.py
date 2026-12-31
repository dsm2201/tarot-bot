"""Opt-in Telegram series. Dates and activity use Moscow time."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json

from telegram import InlineKeyboardButton as Button, InlineKeyboardMarkup as Keyboard
from telegram.error import Forbidden
from storage import MSK, sheets, tab

FIELDS = ["day", "condition", "text", "button", "action", "enabled"]
EVENTS = ["time_msk", "user_id", "day", "event"]
DEFAULT = [
    ["1", "outside", "Утренний вопрос от Тати 🌿\n\nЧто сегодня можно сделать чуть проще? Выберите одно небольшое дело и попробуйте убрать из него лишний шаг.\n\nВ канале я делюсь картой дня и вопросами для размышления.", "Открыть канал", "channel", "1"],
    ["3", "all", "Попробуйте посмотреть на карту до того, как искать её значение. Что вы заметили первым? Какая деталь напоминает о вашей ситуации? И что вы можете сделать с этим сегодня?\n\nНачните с одной карты и запишите три коротких ответа.", "Перейти к карте", "menu", "1"],
    ["5", "interest", "Как задать вопрос для личного расклада?\n\nВместо «Получится ли у меня?» попробуйте «Что мне уже помогает, что мешает и какой шаг я могу проверить на этой неделе?»\n\nЕсли вы присмотрели расклад, можно вернуться к нему и посмотреть описание.", "Посмотреть расклады", "packs", "1"],
    ["7", "all", "С каким вопросом вы пришли неделю назад? Может быть, он уже изменился.\n\nЕсли хочется разобрать его вместе, напишите мне пару предложений. Я предложу формат и назову стоимость до записи. Заявку можно проверить и отменить перед отправкой.\n\nТати", "Задать вопрос Тати", "request", "1"],
    ["14", "quiet", "Как вы сейчас? 🌿 Две недели назад мы начали с вопроса к себе. Попробуйте закончить фразу «Сегодня я разрешаю себе…» и выберите одну маленькую вещь, которая поможет это сделать.\n\nЭто последнее сообщение серии. За новой картой можно вернуться в любое время.", "Вернуться к карте", "menu", "1"],
]
INTRO = ("Рада знакомству! Я Тати 🌿\n\nНачните с одного вопроса. Что сейчас занимает больше всего мыслей? "
         "Запишите его для себя, а рядом — одну вещь, которая зависит от вас. Через неделю вернёмся к этому вопросу.")
LABELS = {"all": "все участники", "outside": "вне канала", "interest": "смотрели расклады", "quiet": "7 дней без активности"}
ACTIONS = {"menu": "main_menu", "packs": "packs_menu", "request": "pack:other", "channel": "channel"}


def connect(doc):
    rules = tab(doc, "funnel_steps", FIELDS)
    if len(rules.get_all_values()) == 1:
        rules.update(range_name="A2", values=DEFAULT, raw=True)
    return rules, tab(doc, "funnel_events", EVENTS)


def parse(rows):
    if not rows or rows[0] != FIELDS:
        raise ValueError("Проверьте заголовки funnel_steps.")
    steps = {}
    for number, row in enumerate(rows[1:], 2):
        if not any(row) or (len(row) == 6 and row[5] == "0"):
            continue
        if len(row) != 6:
            raise ValueError(f"Строка {number} заполнена не полностью.")
        day, condition, text, label, action, enabled = [s.strip() for s in row]
        if (not day.isascii() or not day.isdigit() or not 1 <= int(day) <= 14
                or int(day) in steps or condition not in LABELS or action not in ACTIONS
                or not 1 <= len(text) <= 2500 or not 1 <= len(label) <= 48 or enabled != "1"):
            raise ValueError(f"Проверьте строку {number} на листе funnel_steps.")
        steps[int(day)] = (condition, text, label, action)
    if not 1 <= len(steps) <= 5:
        raise ValueError("Нужно от одного до пяти активных шагов.")
    return dict(sorted(steps.items()))


def revision(steps):
    return sha256(json.dumps(steps, sort_keys=True).encode()).hexdigest()[:20]


def stamp():
    return datetime.now(MSK).isoformat(timespec="seconds")


def since(value):
    return datetime.fromisoformat(value).astimezone(MSK)


def enrolled(state, uid):
    return state.data.get(f"series:{uid}", "")


def active(state, uid, now):
    start = enrolled(state, uid)
    return bool(start and start != "stopped" and 0 <= (now.date() - since(start).date()).days <= 14)


def eligible(condition, age, quiet, interested, member):
    return {"all": True, "outside": member is False, "interest": interested,
            "quiet": age >= 7 and quiet >= 7}[condition]


def read_events(ws):
    header, *rows = ws.get_all_values()
    if header != EVENTS or any(len(r) != 4 for r in rows):
        raise ValueError("Проверьте журнал funnel_events.")
    return rows


def leads(state):
    rows = state.requests.get_all_values()
    if not rows or rows[0][1:2] != ["user_id"] or rows[0][-1] != "status":
        raise ValueError("Проверьте заголовки bot_requests.")
    return {r[1]: r[5].strip().lower() if len(r) > 5 else "new" for r in rows[1:] if len(r) >= 2}


def log(ws, uid, day, event):
    ws.append_row([stamp(), str(uid), str(day), event], value_input_option="RAW")


def members(state):
    return {k.split(":")[1]: v for k, v in state.data.items() if k.startswith("series:") and v}


def stats(events, requests):
    counts = Counter(event for _, _, _, event in events)
    sent = {uid for _, uid, _, event in events if event == "sent"}
    clicks = {uid for _, uid, _, event in events if event == "click"}
    joined = {uid for _, uid, _, event in events if event == "join"}
    applied = {uid for _, uid, _, event in events if event == "request"}
    clients = {uid for uid, value in requests.items() if value in ("paid", "client", "оплачено", "клиент")}
    return (f"Приглашений · {counts['invite_sent']}   Согласий · {counts['agreed']}   Отказов · {counts['declined']}\n"
            f"Начали серию · {len(joined)}\nПолучили хотя бы один шаг · {len(sent)}\n"
            f"Нажали кнопку в боте · {len(clicks)}\nПодали заявку в серии · {len(applied)}\n"
            f"Из них стали клиентами · {len(applied & clients)}\n"
            f"Отписок · {counts['stop']}   Ошибок · {counts['error']}\n"
            f"Всего заявителей в базе · {len(requests)}   Клиентов · {len(clients)}")


def keyboard(day, step, channel):
    _, _, label, action = step
    cta = Button(label, url=channel) if action == "channel" else Button(label, callback_data=f"series:{day}:{action}")
    return Keyboard([[cta], [Button("Остановить серию", callback_data="series:stop")]])


async def run(ctx, state, tabs, actions, channel, link, deliver, *, skip_today=()):
    rules, journal = tabs
    steps = parse(await sheets(rules.get_all_values))
    version = revision(steps)
    if state.data.get("series_version") != version:
        return "paused"
    now = datetime.now(MSK)
    candidates = {uid: since(start) for uid, start in members(state).items()
                  if uid not in skip_today and active(state, uid, now) and state.data.get(f"mail:{uid}") != "off"}
    if not candidates:
        return "empty"
    requests = await sheets(leads, state)
    history = await sheets(read_events, journal)
    seen = {(uid, day) for _, uid, day, event in history if event in ("reserved", "sent", "error")}
    last = candidates.copy()
    interested = set()
    for row in await sheets(actions.get_all_records, numericise_ignore=["all"]):
        uid = row["user_id"]
        if uid not in candidates or not row["ts_iso"]:
            continue
        moment = since(row["ts_iso"])
        if moment < candidates[uid]:
            continue
        last[uid] = max(last[uid], moment)
        if row["action"].startswith("pack_"):
            interested.add(uid)
    sent = failed = 0
    for uid, start in candidates.items():
        age = (now.date() - start.date()).days
        if uid in requests or age not in steps or (uid, str(age)) in seen:
            continue
        step = steps[age]
        member = None
        if step[0] == "outside":
            try:
                status = await ctx.bot.get_chat_member(chat_id=channel, user_id=int(uid))
                member = status.status in ("creator", "administrator", "member") or bool(getattr(status, "is_member", False))
            except Exception:
                continue
        if not eligible(step[0], age, (now - last[uid]).days, uid in interested, member):
            continue
        def permitted():
            return (state.data.get("series_version") == version and enrolled(state, uid) == start.isoformat()
                    and state.data.get(f"mail:{uid}") != "off" and not state.data.get(f"lead:{uid}"))
        if not permitted():
            continue
        await sheets(log, journal, uid, age, "reserved")
        try:
            if not await deliver(ctx.bot, int(uid), step[1], reply_markup=keyboard(age, step, link), guard=permitted):
                continue
        except Exception as exc:
            failed += 1
            await sheets(log, journal, uid, age, "error")
            if isinstance(exc, Forbidden):
                await sheets(state.put, f"series:{uid}", "stopped")
        else:
            sent += 1
            await sheets(log, journal, uid, age, "sent")
    return f"sent={sent}, failed={failed}"


async def admin(query, state, tabs, parts):
    rules, journal = tabs
    action = parts[1]
    if action == "series_pause":
        await sheets(state.put, "series_version", "paused")
    try:
        steps = parse(await sheets(rules.get_all_values))
    except ValueError as exc:
        await query.message.reply_text(str(exc))
        return
    version = revision(steps)
    if action == "series_enable":
        if parts[2:] != [version]:
            await query.message.reply_text("Сценарий изменился. Откройте предпросмотр заново.")
            return
        await sheets(state.put, "series_version", version)
    if action == "series_preview":
        day = int(parts[2])
        if day not in steps:
            await query.message.reply_text("Этот шаг выключен.")
            return
        condition, text, label, target = steps[day]
        await query.edit_message_text(
            f"День {day} · {LABELS[condition]}\n\n{text}\n\nКнопка «{label}» → {target}",
            reply_markup=Keyboard([[Button("Назад", callback_data="st:series")]]))
        return
    enabled = state.data.get("series_version") == version
    events = await sheets(read_events, journal)
    applications = await sheets(leads, state)
    counts = Counter(int(day) for _, _, day, event in events if event == "sent")
    rows = [[Button(f"День {day} · {LABELS[step[0]]} · {counts[day]} отправлено",
                    callback_data=f"st:series_preview:{day}")] for day, step in steps.items()]
    rows += [[Button("Приостановить" if enabled else "Подтвердить сценарий и включить",
                     callback_data="st:series_pause" if enabled else f"st:series_enable:{version}")],
             [Button("В админку", callback_data="st:menu")]]
    await query.edit_message_text(
        "🌿 Серия от Тати · " + ("включена" if enabled else "пауза") +
        "\nТолько по кнопке согласия. Заявка завершает серию.\n\n" +
        stats(events, applications) +
        "\n\nНажмите день для просмотра. Тексты меняются в funnel_steps. "
        "После правок подтвердите сценарий здесь. Отметьте оплату в bot_requests → status → paid.",
        reply_markup=Keyboard(rows))


async def user_action(query, state, tabs, command):
    uid = str(query.from_user.id)
    rules, journal = tabs
    if command == "stop":
        await sheets(state.put, f"series:{uid}", "stopped")
        await query.message.reply_text("Серия остановлена. Другие рассылки можно отключить в /start.")
        await sheets(log, journal, uid, 0, "stop")
        return
    if enrolled(state, uid):
        if active(state, uid, datetime.now(MSK)):
            await query.message.reply_text("Серия уже началась.", reply_markup=Keyboard(
                [[Button("Остановить серию", callback_data="series:stop")]]))
        else:
            await query.message.reply_text("Серия завершена. Все карты по-прежнему доступны в /start.")
        return
    if state.data.get(f"mail:{uid}") == "off":
        await query.message.reply_text("Рассылки отключены. Изменить это можно в /start.")
        return
    if uid in await sheets(leads, state):
        await query.message.reply_text("Вы уже оставили заявку. Для связи с Тати — @Tatiataro18.")
        return
    version = revision(parse(await sheets(rules.get_all_values)))
    if state.data.get("series_version") != version:
        await query.message.reply_text("Серия пока на паузе.")
        return
    if command != "join":
        await query.message.reply_text(
            "🌿 Две недели с Тати\n\nДо пяти утренних сообщений с упражнениями, примерами вопросов "
            "и приглашением на личный расклад. На это время серия заменит ежедневные напоминания. "
            "Её можно остановить в любой момент.",
            reply_markup=Keyboard([[Button("Получать серию от Тати", callback_data="series:join")],
                                   [Button("Вернуться в меню", callback_data="main_menu")]]))
        return
    await sheets(state.put, f"series:{uid}", stamp())
    await sheets(log, journal, uid, 0, "join")
    await query.message.reply_text(INTRO, reply_markup=Keyboard([
        [Button("Открыть меню", callback_data="main_menu")],
        [Button("Остановить серию", callback_data="series:stop")]]))



def initialize(state, tabs):
    rules, journal = tabs
    applicants = leads(state)
    for uid in applicants:
        state.data[f"lead:{uid}"] = "new"
    if "series_version" not in state.data:
        version = revision(parse([FIELDS, *DEFAULT]))
        state.put("series_version", version)
    for key, value in list(state.data.items()):
        if not key.startswith("mail:") or value != "on":
            continue
        uid = key.split(":")[1]
        if uid not in applicants and not enrolled(state, uid):
            state.put(f"series:{uid}", stamp())
            log(journal, uid, 0, "join")


CONSENT_TEXT = (
    "Здравствуйте! Это Тати 🌿 Вы раньше запускали моего бота. Хочу уточнить, какие сообщения вам интересны.\n\n"
    "Получать серию «14 дней с Тати»? Это до пяти утренних сообщений с упражнениями и приглашением "
    "на личный расклад. Затем можно получать обычные подсказки и новости бота.\n\n"
    "Без ответа серия не начнётся. Отказ отключит личные рассылки, а карты и кубик останутся доступны по /start."
)


def consent_buttons():
    return Keyboard([[Button("Да, получать", callback_data="consent:yes")],
                     [Button("Нет, спасибо", callback_data="consent:no")]])


def invite_ids(users, state, requests, history):
    seen = {uid for _, uid, _, event in history if event.startswith("invite") or event in ("join", "stop")}
    return sorted({uid for r in users if (uid := str(r.get("user_id", "")).strip())
                   and uid.isascii() and uid.isdigit() and int(uid) > 0
                   and uid not in seen and uid not in requests and not enrolled(state, uid)
                   and state.data.get(f"mail:{uid}", "legacy") == "legacy"}, key=int)


async def consent(query, state, tabs, answer):
    uid = str(query.from_user.id)
    if answer == "no":
        await sheets(state.put, f"mail:{uid}", "off")
        if enrolled(state, uid):
            await sheets(state.put, f"series:{uid}", "stopped")
        await query.edit_message_text("Рассылки отключены. Карты и кубик доступны по /start.")
        await sheets(log, tabs[1], uid, 0, "declined")
    elif answer == "yes":
        if state.data.get(f"mail:{uid}") == "off":
            await query.message.reply_text("Рассылки отключены. Для изменения настроек откройте /start.")
            return
        await sheets(state.put, f"mail:{uid}", "on")
        await query.edit_message_text("Спасибо! Рассылки включены. Отписаться можно через /start.")
        await sheets(log, tabs[1], uid, 0, "agreed")
        await user_action(query, state, tabs, "join")

