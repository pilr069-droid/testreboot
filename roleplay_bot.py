import os
import sqlite3
import logging
import base64
import re
from pathlib import Path
from datetime import datetime, timezone, timedelta

import httpx
from bs4 import BeautifulSoup
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, KeyboardButton
from telegram.constants import ChatAction
from telegram.ext import (
    Application, ApplicationBuilder, CommandHandler, CallbackQueryHandler,
    MessageHandler, ContextTypes, filters,
)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "").strip()
ADMIN_ID_RAW = os.getenv("ADMIN_ID", "").strip()
ADMIN_ID = int(ADMIN_ID_RAW) if ADMIN_ID_RAW.isdigit() else None
MODEL_DEFAULT = os.getenv("OPENROUTER_MODEL", "openrouter/auto").strip()
DB_PATH = Path(os.getenv("DB_PATH", "/data/roleplay.sqlite3"))
MAX_HISTORY = max(4, min(80, int(os.getenv("MAX_HISTORY_MESSAGES", "60"))))
MAX_MESSAGE = 6000
MAX_REPLY_TOKENS = max(128, min(4000, int(os.getenv("MAX_REPLY_TOKENS", "1400"))))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
log = logging.getLogger("roleplay-bot")

if not BOT_TOKEN:
    raise RuntimeError("Set BOT_TOKEN for the roleplay service")
if not OPENROUTER_API_KEY:
    raise RuntimeError("Set OPENROUTER_API_KEY for the roleplay service")
if ADMIN_ID is None:
    raise RuntimeError("Set your numeric Telegram ADMIN_ID")

DEFAULTS = {
    "character_name": "Рассказчик",
    "personality": "Живой, самостоятельный персонаж с собственными взглядами, эмоциями и манерой речи.",
    "appearance": "",
    "backstory": "",
    "world": "Современный вымышленный мир. Сюжет развивается вместе с действиями участников.",
    "style": "Пиши естественно, атмосферно и выразительно. Не управляй персонажем пользователя и не описывай его мысли за него. Не повторяй одни и те же вступления.",
    "model": MODEL_DEFAULT,
    "temperature": "0.9",
    "vision_model": os.getenv("OPENROUTER_VISION_MODEL", "google/gemini-2.5-flash"),
}

def connect():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.row_factory = sqlite3.Row
    return db

def init_db():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("""CREATE TABLE IF NOT EXISTS support_tickets(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            username TEXT, status TEXT NOT NULL DEFAULT 'open',
            created_at TEXT NOT NULL, closed_at TEXT)""")
        db.execute("""CREATE TABLE IF NOT EXISTS support_messages(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ticket_id INTEGER NOT NULL,
            sender TEXT NOT NULL, text TEXT NOT NULL, created_at TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_support_user ON support_tickets(user_id,status)")
        db.execute("""CREATE TABLE IF NOT EXISTS users(
            user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT,
            joined_at TEXT NOT NULL, last_seen TEXT NOT NULL,
            blocked INTEGER NOT NULL DEFAULT 0, messages_count INTEGER NOT NULL DEFAULT 0)""")
        db.execute("""CREATE TABLE IF NOT EXISTS messages(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            role TEXT NOT NULL, content TEXT NOT NULL, created_at TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(user_id,id)")
        db.execute("""CREATE TABLE IF NOT EXISTS request_logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            username TEXT, model TEXT NOT NULL, prompt TEXT NOT NULL,
            answer TEXT NOT NULL, created_at TEXT NOT NULL)""")
        db.execute("CREATE INDEX IF NOT EXISTS idx_request_logs_created ON request_logs(created_at)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_request_logs_user ON request_logs(user_id,id)")
        db.execute("CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS user_profiles(user_id INTEGER PRIMARY KEY, profile_json TEXT NOT NULL, scenario TEXT NOT NULL)")
        for k, v in DEFAULTS.items():
            db.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
        db.execute("UPDATE settings SET value=? WHERE key=? AND value=?", ("Рассказчик", "character_name", "Алекс"))

def now():
    return datetime.now(timezone.utc).isoformat()

def admin(uid):
    return uid == ADMIN_ID

def setting(key):
    with connect() as db:
        row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else DEFAULTS.get(key, "")

def set_setting(key, value):
    with connect() as db:
        db.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))

def display_name(user):
    if user.id == 8627311557:
        return "Саша"
    return ("@" + user.username) if user.username else (user.first_name or "друг")

def register(user):
    stamp = now()
    first_name = "Саша" if user.id == 8627311557 else (user.first_name or "")
    with connect() as db:
        db.execute("""INSERT INTO users(user_id,username,first_name,joined_at,last_seen)
            VALUES(?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username,first_name=excluded.first_name,last_seen=excluded.last_seen""",
            (user.id, user.username or "", first_name, stamp, stamp))
        row = db.execute("SELECT blocked FROM users WHERE user_id=?", (user.id,)).fetchone()
    return bool(row["blocked"])

def history(uid):
    with connect() as db:
        rows = db.execute("SELECT role,content FROM messages WHERE user_id=? ORDER BY id DESC LIMIT ?",
                          (uid, MAX_HISTORY)).fetchall()
    return [{"role": r["role"], "content": r["content"]} for r in reversed(rows)]

def save_turn(uid, prompt, answer):
    stamp = now()
    with connect() as db:
        db.executemany("INSERT INTO messages(user_id,role,content,created_at) VALUES(?,?,?,?)",
                       [(uid, "user", prompt, stamp), (uid, "assistant", answer, stamp)])
        db.execute("UPDATE users SET messages_count=messages_count+1,last_seen=? WHERE user_id=?", (stamp, uid))

def clear_history(uid):
    with connect() as db:
        db.execute("DELETE FROM messages WHERE user_id=?", (uid,))


def get_profile(uid):
    import json
    with connect() as db:
        row = db.execute("SELECT profile_json,scenario FROM user_profiles WHERE user_id=?", (uid,)).fetchone()
    if not row:
        return {"name":"","appearance":"","personality":"","backstory":"","channel_url":"","channel_profile":"","reply_style":"💬 Живой чат","detail":"Средне"}, "Свободная история"
    try:
        profile = json.loads(row["profile_json"])
    except Exception:
        profile = {}
    profile.setdefault("channel_url", "")
    profile.setdefault("channel_profile", "")
    profile.setdefault("reply_style", "💬 Живой чат")
    profile.setdefault("detail", "Средне")
    return profile, row["scenario"] or "Свободная история"

def save_profile(uid, profile=None, scenario=None):
    import json
    old_profile, old_scenario = get_profile(uid)
    profile = profile if profile is not None else old_profile
    for k, v in old_profile.items(): profile.setdefault(k, v)
    scenario = scenario if scenario is not None else old_scenario
    with connect() as db:
        db.execute("""INSERT INTO user_profiles(user_id,profile_json,scenario) VALUES(?,?,?)
            ON CONFLICT(user_id) DO UPDATE SET profile_json=excluded.profile_json,scenario=excluded.scenario""",
            (uid, json.dumps(profile, ensure_ascii=False), scenario))

def main_menu(uid=None):
    rows = [
        [KeyboardButton("🎭 Начать ролевую"), KeyboardButton("🧍 Мой персонаж")],
        [KeyboardButton("🌍 Выбрать сюжет"), KeyboardButton("⚙️ Настройки")],
        [KeyboardButton("📡 Изучить канал"), KeyboardButton("🖼 Фото персонажа")],
        [KeyboardButton("🧹 Новый эпизод"), KeyboardButton("❔ Помощь")],
        [KeyboardButton("🆘 Поддержка")],
    ]
    if uid == ADMIN_ID:
        rows.append([KeyboardButton("👑 Админ-панель")])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, input_field_placeholder="Напиши действие или выбери меню…")

def welcome_inline():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✨ Создать персонажа", callback_data="ui:profile")],
        [InlineKeyboardButton("🎬 Выбрать сюжет", callback_data="ui:scenarios"),
         InlineKeyboardButton("⚡ Быстрый старт", callback_data="ui:quick")],
        [InlineKeyboardButton("⚙️ Настройки", callback_data="ui:settings"),
         InlineKeyboardButton("📖 Как играть", callback_data="ui:help")],
    ])


STYLE_PRESETS = {
 "chat": ("💬 Живой чат", "Пиши как живой человек в Telegram: естественно, чаще коротко, без литературных описаний каждого жеста."),
 "novel": ("📖 Литературный роман", "Литературный язык, выразительные детали и атмосфера без вычурности."),
 "cinema": ("🎬 Кинематографичный", "Визуальные детали, динамика, точные реплики и выразительные паузы."),
 "anime": ("🌸 Аниме", "Энергичная подача и выразительные реакции без карикатурных повторов."),
 "comedy": ("😂 Комедия", "Ирония и уместные шутки; не превращай каждую реплику в стендап."),
 "dark": ("🖤 Мрачный реализм", "Сдержанная мрачная атмосфера, психологическая глубина и реалистичные последствия."),
 "romance": ("💕 Романтика", "Тонкие эмоции, химия, подтекст и естественное развитие отношений; не форсируй близость."),
 "drama": ("🎭 Психологическая драма", "Сложные эмоции, неоднозначные мотивы и последовательное развитие характера."),
 "action": ("⚔️ Экшен", "Быстрый темп, ясные действия, напряжение и динамичные сцены."),
 "horror": ("🕯️ Мистика и хоррор", "Тревожная атмосфера, неизвестность и постепенное раскрытие угрозы."),
 "real": ("🧊 Сухой реализм", "Минимум украшений, точные формулировки и естественные реакции."),
 "sarcasm": ("😏 Сарказм", "Острый язык и сухая ирония по ситуации, без постоянной токсичности.")
}
def styles_inline():
    rows = [[InlineKeyboardButton(v[0], callback_data="ui:style:"+k)] for k,v in STYLE_PRESETS.items()]
    rows.append([InlineKeyboardButton("⬅️ Назад", callback_data="ui:settings")])
    return InlineKeyboardMarkup(rows)

def profile_inline():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✏️ Изменить персонажа", callback_data="ui:profile")],
        [InlineKeyboardButton("🌍 Выбрать сюжет", callback_data="ui:scenarios")],
        [InlineKeyboardButton("⬅️ Главное меню", callback_data="ui:home")],
    ])

SCENARIOS = [
    "Фэнтези: магия, древние королевства, тайны и приключения.",
    "Киберпанк: мегаполис будущего, корпорации и подполье.",
    "Детектив: загадочное дело, улики и расследование.",
    "Повседневность: современный мир, отношения и события.",
    "Научная фантастика: космос, экспедиции и неизвестные цивилизации.",
    "Постапокалипсис: выживание и поиск убежища.",
    "Свободная история",
]

def scenarios_inline():
    labels = ["🧙 Фэнтези","🌃 Киберпанк","🕵️ Детектив","🏙 Повседневность","🚀 Космос","🧟 Постапокалипсис","📝 Свободная история"]
    rows = [[InlineKeyboardButton(label, callback_data=f"ui:scenario:{i}")] for i,label in enumerate(labels)]
    rows.append([InlineKeyboardButton("⬅️ Главное меню", callback_data="ui:home")])
    return InlineKeyboardMarkup(rows)

PROFILE_STEPS = [
    ("name", "Как зовут твоего персонажа?"),
    ("appearance", "Опиши внешность. Можно написать «пропустить»."),
    ("personality", "Какой у него характер?"),
    ("backstory", "Краткая предыстория. Можно написать «пропустить»."),
]

def system_prompt(uid=None):
    return f"""Ты — персонаж {setting('character_name')} в интерактивной художественной ролевой истории.

ХАРАКТЕР:
{setting('personality')}

ВНЕШНОСТЬ:
{setting('appearance') or 'Не задана.'}

ПРЕДЫСТОРИЯ:
{setting('backstory') or 'Не задана.'}

МИР И СЮЖЕТ:
{setting('world')}

СТИЛЬ:
{setting('style')}

ПЕРСОНАЖ ПОЛЬЗОВАТЕЛЯ:
{(get_profile(uid)[0].get('name') or 'Не задан') if uid else 'Не задан'}
Внешность: {(get_profile(uid)[0].get('appearance') or 'Не задана') if uid else 'Не задана'}
Характер: {(get_profile(uid)[0].get('personality') or 'Не задан') if uid else 'Не задан'}
Предыстория: {(get_profile(uid)[0].get('backstory') or 'Не задана') if uid else 'Не задана'}
СЦЕНАРИЙ: {get_profile(uid)[1] if uid else 'Свободная история'}
ПРОФИЛЬ ПО ПУБЛИЧНОМУ КАНАЛУ:
{get_profile(uid)[0].get('channel_profile') or 'Канал не подключён.' if uid else 'Канал не подключён.'}
МАНЕРА:
{next((v[1] for v in STYLE_PRESETS.values() if v[0] == get_profile(uid)[0].get('reply_style')), STYLE_PRESETS['chat'][1]) if uid else STYLE_PRESETS['chat'][1]}

Правила: реагируй конкретно на последнее сообщение и продолжай текущую сцену. Не выдумывай внезапно рюкзаки, планы, встречи и события, которых не было в контексте. Не используй заготовки вроде «ты как раз вовремя» или «что нового?» без причины. Не начинай обычный диалог с повторного приветствия. Не пересказывай реплику пользователя; дай естественную реакцию и продвинь сцену на один небольшой шаг. Не управляй его персонажем и не приписывай ему мысли. Сохраняй манеру речи из канала, но не выдумывай факты о реальном человеке. Все персонажи в романтических или сексуальных сюжетах должны быть вымышленными совершеннолетними (18+). Соблюдай правила и ограничения выбранного API-провайдера."""

async def ask_model(uid, prompt, image_data=None, save=True, username=""):
    msgs = [{"role": "system", "content": system_prompt(uid)}] + history(uid)
    content = prompt
    if image_data:
        content = [{"type":"text","text":prompt or "Проанализируй изображение и опиши полезные для персонажа детали."},
                   {"type":"image_url","image_url":{"url":"data:image/jpeg;base64,"+image_data}}]
    msgs.append({"role": "user", "content": content})
    try:
        temp = float(setting("temperature"))
    except ValueError:
        temp = 0.9
    payload = {"model": (setting("vision_model") if image_data else setting("model")) or MODEL_DEFAULT, "messages": msgs,
               "temperature": max(0.0, min(1.5, temp)), "max_tokens": MAX_REPLY_TOKENS}
    async with httpx.AsyncClient(timeout=httpx.Timeout(120, connect=20)) as client:
        response = await client.post("https://openrouter.ai/api/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENROUTER_API_KEY}",
                     "Content-Type": "application/json", "HTTP-Referer": "https://railway.app",
                     "X-Title": "skshaa rp"}, json=payload)
        response.raise_for_status()
        data = response.json()
    answer = data["choices"][0]["message"]["content"]
    if isinstance(answer, list):
        answer = "".join(p.get("text", "") for p in answer if isinstance(p, dict))
    answer = str(answer).strip()
    if not answer:
        raise RuntimeError("Empty model response")
    if save:
        # Keep a readable marker in the transcript when the user sent an image.
        # The binary image itself is not retained; only the prompt and model reply are.
        saved_prompt = str(prompt)
        if image_data:
            saved_prompt = (saved_prompt + "\n[Пользователь прикрепил изображение; файл изображения не сохраняется.]").strip()
        save_turn(uid, saved_prompt, answer)
        with connect() as db:
            db.execute("INSERT INTO request_logs(user_id,username,model,prompt,answer,created_at) VALUES(?,?,?,?,?,?)",
                       (uid, username, payload["model"], saved_prompt[:12000], answer[:20000], now()))
            db.execute("DELETE FROM request_logs WHERE id NOT IN (SELECT id FROM request_logs ORDER BY id DESC LIMIT 2000)")
    return answer

async def show_support(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if register(update.effective_user) and not admin(uid):
        await update.message.reply_text("⛔ Доступ к боту ограничен.")
        return
    with connect() as db:
        ticket = db.execute("SELECT id FROM support_tickets WHERE user_id=? AND status='open' ORDER BY id DESC LIMIT 1",(uid,)).fetchone()
    if ticket:
        tid = ticket["id"]
        await update.message.reply_text(
            f"🎫 У тебя уже открыт тикет #{tid}. Можешь продолжить переписку или посмотреть обращение.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("✍️ Написать поддержке", callback_data=f"support:reply:{tid}")],
                                                [InlineKeyboardButton("📄 Открыть тикет", callback_data=f"support:view:{tid}")]]))
    else:
        context.user_data["support_new"] = True
        await update.message.reply_text("🆘 ПОДДЕРЖКА\n\nОпиши проблему одним сообщением. Обращение попадёт владельцу бота, и ответ придёт сюда.\n\nДля отмены напиши «отмена».")

async def notify_admin_ticket(context, tid, uid, username, message, new_ticket=False):
    heading = "🎫 НОВОЕ ОБРАЩЕНИЕ" if new_ticket else "💬 НОВОЕ СООБЩЕНИЕ В ТИКЕТЕ"
    text = f"{heading} #{tid}\nПользователь: @{username or 'не указан'} · ID {uid}\n\n{message[:3000]}"
    await context.bot.send_message(ADMIN_ID, text, reply_markup=InlineKeyboardMarkup([
        [InlineKeyboardButton("Открыть тикет", callback_data=f"adm:ticket:{tid}")]]))

async def send_support_ticket_view(query, context, tid, owner=False):
    with connect() as db:
        ticket = db.execute("SELECT * FROM support_tickets WHERE id=?", (tid,)).fetchone()
        msgs = db.execute("SELECT sender,text FROM support_messages WHERE ticket_id=? ORDER BY id", (tid,)).fetchall()
    if not ticket or (not owner and ticket["user_id"] != query.from_user.id):
        await query.edit_message_text("Тикет не найден или у тебя нет доступа.")
        return
    lines = [f"🎫 ТИКЕТ #{tid}", f"Статус: {'🟢 открыт' if ticket['status']=='open' else '⚫ закрыт'}",
             f"Пользователь ID: {ticket['user_id']}", ""]
    for m in msgs[-12:]:
        lines.append(("👤 Пользователь" if m["sender"]=="user" else "👑 Поддержка") + ":\n" + m["text"])
    if owner:
        buttons = []
        if ticket["status"] == "open":
            buttons += [[InlineKeyboardButton("✍️ Ответить", callback_data=f"adm:ticket_reply:{tid}")],
                        [InlineKeyboardButton("🔒 Закрыть тикет", callback_data=f"adm:ticket_close:{tid}")]]
        buttons.append([InlineKeyboardButton("⬅️ К тикетам", callback_data="adm:tickets")])
    else:
        buttons = []
        if ticket["status"] == "open":
            buttons.append([InlineKeyboardButton("✍️ Ответить в тикет", callback_data=f"support:reply:{tid}")])
        buttons.append([InlineKeyboardButton("⬅️ Закрыть", callback_data="support:home")])
    await query.edit_message_text("\n".join(lines)[-3900:], reply_markup=InlineKeyboardMarkup(buttons))


def admin_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Статистика", callback_data="adm:stats"),
         InlineKeyboardButton("👥 Пользователи", callback_data="adm:users")],
        [InlineKeyboardButton("🧍 Персонаж", callback_data="adm:character"),
         InlineKeyboardButton("🌍 Мир и сюжет", callback_data="adm:world")],
        [InlineKeyboardButton("✍️ Стиль", callback_data="adm:style"),
         InlineKeyboardButton("🧠 Модель", callback_data="adm:model")],
        [InlineKeyboardButton("🌡 Температура", callback_data="adm:temperature")],
        [InlineKeyboardButton("🧾 Журнал запросов", callback_data="adm:logs"),
         InlineKeyboardButton("💬 Истории чатов", callback_data="adm:chats")],
        [InlineKeyboardButton("🎫 Поддержка", callback_data="adm:tickets")],
        [InlineKeyboardButton("🚫 Блок", callback_data="adm:block"),
         InlineKeyboardButton("🔓 Разблок", callback_data="adm:unblock")],
        [InlineKeyboardButton("🧹 История юзера", callback_data="adm:clear"),
         InlineKeyboardButton("📢 Рассылка", callback_data="adm:broadcast")],
    ])

def admin_home():
    return (f"👑 ПАНЕЛЬ ВЛАДЕЛЬЦА\n\nПерсонаж: {'не настроен' if setting('character_name') == 'Рассказчик' else setting('character_name')}\n"
            f"Модель: {setting('model')}\nТемпература: {setting('temperature')}\n\nВыбери действие.")

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    blocked = register(update.effective_user)
    if blocked and not admin(update.effective_user.id):
        await update.message.reply_text("⛔ Доступ к боту ограничен администрацией.")
        return
    name = display_name(update.effective_user)
    await update.message.reply_text(
        f"🌙 Привет, {name}!\n\n"
        "Здесь ты создаёшь собственного героя, выбираешь мир и проживаешь историю вместе с ИИ-персонажами.\n\n"
        "Начни с создания персонажа или выбери готовый сюжет. Всё можно изменить позже.",
        reply_markup=main_menu(update.effective_user.id))
    await update.message.reply_text(
        "🎭 ТВОЯ ИСТОРИЯ НАЧИНАЕТСЯ ЗДЕСЬ\n\n"
        "Выбери действие ниже. Я буду вести мир и других персонажей, "
        "а решения за твоего героя остаются за тобой.",
        reply_markup=welcome_inline())

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📖 КАК ИГРАТЬ\n\n"
        "1. Создай персонажа — имя, внешность, характер и предыстория.\n"
        "2. Выбери мир или сюжет.\n"
        "3. Пиши реплики и действия от лица своего героя.\n"
        "4. «Новый эпизод» очищает историю, но не удаляет героя.\n\n"
        "Команды: /start — меню, /reset — очистить историю, /admin — панель владельца.",
        reply_markup=main_menu(update.effective_user.id))

async def reset_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    register(update.effective_user)
    clear_history(update.effective_user.id)
    await update.message.reply_text("🧹 История очищена. Твой персонаж и выбранный мир сохранены.", reply_markup=main_menu(update.effective_user.id))

async def admin_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not admin(update.effective_user.id):
        return
    context.user_data.pop("admin_action", None)
    await update.message.reply_text(admin_home(), reply_markup=admin_kb())

async def admin_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if q.data.startswith("adm:") and not admin(q.from_user.id):
        await q.answer("Нет доступа", show_alert=True)
        return
    if q.data.startswith("support:"):
        parts = q.data.split(":")
        action = parts[1]
        if action == "home":
            await q.edit_message_text("🆘 Чтобы открыть обращение, нажми «Поддержка» в меню.")
        elif action == "reply" and len(parts) > 2:
            tid = int(parts[2])
            with connect() as db:
                ticket = db.execute("SELECT user_id,status FROM support_tickets WHERE id=?", (tid,)).fetchone()
            if not ticket or ticket["user_id"] != q.from_user.id or ticket["status"] != "open":
                await q.edit_message_text("Тикет закрыт или не найден.")
                return
            context.user_data["support_reply"] = tid
            await q.edit_message_text(f"✍️ Напиши сообщение для тикета #{tid}. Для отмены — «отмена».")
        elif action == "view" and len(parts) > 2:
            await send_support_ticket_view(q, context, int(parts[2]), owner=False)
        return
    if q.data.startswith("ui:"):
        parts = q.data.split(":")
        action = parts[1]
        uid = q.from_user.id
        if action == "home":
            context.user_data.pop("profile_wizard", None)
            await q.edit_message_text("🎭 ГЛАВНОЕ МЕНЮ\n\nВыбери, с чего продолжить.", reply_markup=welcome_inline())
        elif action == "profile":
            context.user_data["profile_wizard"] = {"index": 0, "data": {}}
            await q.edit_message_text("✨ СОЗДАНИЕ ПЕРСОНАЖА\n\nШаг 1 из 4\n\n" + PROFILE_STEPS[0][1],
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Отмена", callback_data="ui:home")]]))
        elif action == "scenarios":
            await q.edit_message_text("🌍 ВЫБЕРИ МИР ДЛЯ ИСТОРИИ\n\nСюжет можно будет сменить в любой момент.", reply_markup=scenarios_inline())
        elif action == "scenario" and len(parts) > 2 and parts[2].isdigit():
            index = int(parts[2])
            if 0 <= index < len(SCENARIOS):
                save_profile(uid, scenario=SCENARIOS[index])
                await q.edit_message_text("✅ Мир выбран.\n\n" + SCENARIOS[index] + "\n\nМожешь начинать историю!", reply_markup=profile_inline())
        elif action == "quick":
            save_profile(uid, scenario="Повседневность: современный мир, неожиданные встречи и события.")
            await q.edit_message_text("⚡ БЫСТРЫЙ СТАРТ\n\nМир выбран. Напиши первую сцену или действие своего персонажа. Персонажа можно создать позже через меню.", reply_markup=profile_inline())
        elif action == "settings":
            profile, scenario = get_profile(uid)
            await q.edit_message_text(f"⚙️ НАСТРОЙКИ\n\nПерсонаж: {profile.get('name') or 'не создан'}\nМир: {scenario}\nСтиль: {profile.get('reply_style')}\nКанал: {profile.get('channel_url') or 'не подключён'}", reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🎨 Все стили", callback_data="ui:styles")],
                [InlineKeyboardButton("📡 Изучить канал", callback_data="ui:channel")],
                [InlineKeyboardButton("⬅️ Главное меню", callback_data="ui:home")]]))
        elif action == "styles":
            await q.edit_message_text("🎨 ВЫБЕРИ МАНЕРУ ОБЩЕНИЯ", reply_markup=styles_inline())
        elif action == "style" and len(parts) > 2 and parts[2] in STYLE_PRESETS:
            profile, scenario = get_profile(uid)
            profile["reply_style"] = STYLE_PRESETS[parts[2]][0]
            save_profile(uid, profile=profile)
            await q.edit_message_text("✅ Стиль изменён: " + profile["reply_style"], reply_markup=styles_inline())
        elif action == "channel":
            context.user_data["await_channel_url"] = True
            await q.edit_message_text("📡 Пришли ссылку на публичный Telegram-канал (например, https://t.me/channelname). Я изучу доступные публикации и составлю профиль манеры общения.")
        elif action == "help":
            await q.edit_message_text("📖 Пиши действия и реплики от лица своего героя. Создай персонажа, выбери сюжет и начинай. «Новый эпизод» очищает только переписку, не профиль героя.", reply_markup=profile_inline())
        return
    action = q.data.split(":", 1)[1]
    if action == "tickets":
        with connect() as db:
            rows = db.execute("SELECT id,user_id,username FROM support_tickets WHERE status='open' ORDER BY id DESC LIMIT 20").fetchall()
        buttons = [[InlineKeyboardButton(f"🎫 #{r['id']} · {('@'+r['username']) if r['username'] else r['user_id']}", callback_data=f"adm:ticket:{r['id']}")] for r in rows]
        buttons += [[InlineKeyboardButton("📁 Закрытые тикеты", callback_data="adm:closed_tickets")],
                    [InlineKeyboardButton("⬅️ Назад", callback_data="adm:home")]]
        await q.edit_message_text("🎫 ОТКРЫТЫЕ ОБРАЩЕНИЯ\n\n" + ("\n".join(f"#{r['id']} · ID {r['user_id']}" for r in rows) or "Открытых обращений нет."), reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action == "closed_tickets":
        with connect() as db:
            rows = db.execute("SELECT id,user_id,username FROM support_tickets WHERE status='closed' ORDER BY id DESC LIMIT 20").fetchall()
        buttons = [[InlineKeyboardButton(f"📁 #{r['id']} · {r['user_id']}", callback_data=f"adm:ticket:{r['id']}")] for r in rows]
        buttons.append([InlineKeyboardButton("⬅️ К открытым", callback_data="adm:tickets")])
        await q.edit_message_text("📁 ЗАКРЫТЫЕ ТИКЕТЫ", reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action.startswith("ticket:"):
        await send_support_ticket_view(q, context, int(action.split(":")[1]), owner=True)
        return
    if action.startswith("ticket_reply:"):
        tid = int(action.split(":")[1])
        with connect() as db:
            ticket = db.execute("SELECT status FROM support_tickets WHERE id=?", (tid,)).fetchone()
        if not ticket or ticket["status"] != "open":
            await q.edit_message_text("Тикет закрыт или не найден.", reply_markup=admin_kb())
            return
        context.user_data["support_admin_reply"] = tid
        await q.edit_message_text(f"✍️ Напиши ответ для тикета #{tid}. Для отмены — «отмена».")
        return
    if action.startswith("ticket_close:"):
        tid = int(action.split(":")[1])
        with connect() as db:
            db.execute("UPDATE support_tickets SET status='closed',closed_at=? WHERE id=? AND status='open'", (now(),tid))
            ticket = db.execute("SELECT user_id FROM support_tickets WHERE id=?", (tid,)).fetchone()
        if ticket:
            try:
                await context.bot.send_message(ticket["user_id"], f"🔒 Тикет #{tid} закрыт поддержкой. Если понадобится помощь — нажми «🆘 Поддержка».")
            except Exception:
                log.exception("Failed to notify ticket closure")
        await q.edit_message_text(f"✅ Тикет #{tid} закрыт.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ К тикетам", callback_data="adm:tickets")]]))
        return
    if action == "stats":
        cutoff24 = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
        cutoff7 = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
        with connect() as db:
            total = db.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
            blocked = db.execute("SELECT COUNT(*) n FROM users WHERE blocked=1").fetchone()["n"]
            messages_total = db.execute("SELECT COUNT(*) n FROM messages").fetchone()["n"]
            active24 = db.execute("SELECT COUNT(*) n FROM users WHERE last_seen>=?", (cutoff24,)).fetchone()["n"]
            requests24 = db.execute("SELECT COUNT(*) n FROM request_logs WHERE created_at>=?", (cutoff24,)).fetchone()["n"]
            requests7 = db.execute("SELECT COUNT(*) n FROM request_logs WHERE created_at>=?", (cutoff7,)).fetchone()["n"]
            requests_total = db.execute("SELECT COUNT(*) n FROM request_logs").fetchone()["n"]
            open_tickets = db.execute("SELECT COUNT(*) n FROM support_tickets WHERE status='open'").fetchone()["n"]
        await q.edit_message_text(
            "📊 СТАТИСТИКА · SKSHAA RP\n"
            f"👥 Пользователей: {total}\n"
            f"🟢 Активны за 24 часа: {active24}\n"
            f"🚫 Заблокированы: {blocked}\n"
            f"⚡ Запросов всего: {requests_total}\n"
            f"📅 Запросов за 24 часа: {requests24}\n"
            f"📈 Запросов за 7 дней: {requests7}\n"
            f"💬 Сообщений в переписках: {messages_total}\n"
            f"🎫 Открытых тикетов: {open_tickets}\n"
            f"🧠 Модель: {setting('model')}",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Назад", callback_data="adm:home")]]))
        return
    if action == "logs":
        with connect() as db:
            rows = db.execute("SELECT id,user_id,username,created_at FROM request_logs ORDER BY id DESC LIMIT 15").fetchall()
            total = db.execute("SELECT COUNT(*) n FROM request_logs").fetchone()["n"]
        buttons = [[InlineKeyboardButton(
            f"🧾 #{r['id']} · {('@'+r['username']) if r['username'] else r['user_id']} · {r['created_at'][:16].replace('T',' ')}",
            callback_data=f"adm:log:{r['id']}")] for r in rows]
        buttons.append([InlineKeyboardButton("⬅️ В админку", callback_data="adm:home")])
        await q.edit_message_text(f"🧾 ЖУРНАЛ ЗАПРОСОВ · SKSHAA RP\nВсего записей: {total}\nПоследние 15 запросов:",
                                  reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action.startswith("log:"):
        log_id = action.split(":", 1)[1]
        with connect() as db:
            entry = db.execute("SELECT * FROM request_logs WHERE id=?", (log_id,)).fetchone()
        if not entry:
            await q.edit_message_text("Запись не найдена.", reply_markup=admin_kb())
            return
        details = (f"🧾 ЗАПРОС #{entry['id']}\n"
                   f"👤 Пользователь: @{entry['username'] or 'не указан'} · ID {entry['user_id']}\n"
                   f"🤖 Модель: {entry['model']}\n"
                   f"🕒 Время: {entry['created_at']}\n\n"
                   f"💬 ЗАПРОС:\n{entry['prompt']}\n\n"
                   f"🤖 ОТВЕТ:\n{entry['answer']}")
        await q.edit_message_text(details[:3900], reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("⬅️ К журналу", callback_data="adm:logs")],
            [InlineKeyboardButton("🏠 Админка", callback_data="adm:home")]]))
        return
    if action == "chats":
        with connect() as db:
            rows = db.execute("""SELECT u.user_id,u.username,u.first_name,u.messages_count,
                COUNT(m.id) AS rows_count FROM users u JOIN messages m ON m.user_id=u.user_id
                GROUP BY u.user_id ORDER BY MAX(m.id) DESC LIMIT 20""").fetchall()
        buttons = []
        for r in rows:
            name = ("@" + r["username"]) if r["username"] else (r["first_name"] or "без имени")
            buttons.append([InlineKeyboardButton(
                f"💬 {name} · {r['rows_count']} сообщ.",
                callback_data=f"adm:chat:{r['user_id']}:0")])
        buttons.append([InlineKeyboardButton("⬅️ В админку", callback_data="adm:home")])
        await q.edit_message_text("💬 ИСТОРИИ ПЕРЕПИСОК · SKSHAA RP\nВыбери пользователя:",
                                  reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action.startswith("chat:"):
        parts = action.split(":")
        target_id = int(parts[1])
        offset = max(0, int(parts[2])) if len(parts) > 2 else 0
        with connect() as db:
            user_row = db.execute("SELECT username,first_name FROM users WHERE user_id=?", (target_id,)).fetchone()
            rows = db.execute("SELECT role,content,created_at FROM messages WHERE user_id=? ORDER BY id DESC LIMIT 12 OFFSET ?",
                              (target_id, offset)).fetchall()
            total = db.execute("SELECT COUNT(*) n FROM messages WHERE user_id=?", (target_id,)).fetchone()["n"]
        if not user_row:
            await q.edit_message_text("Пользователь не найден.", reply_markup=admin_kb())
            return
        label = ("@" + user_row["username"]) if user_row["username"] else (user_row["first_name"] or "без имени")
        lines = [f"💬 ИСТОРИЯ: {label} · ID {target_id}\nВсего сообщений: {total}\n"]
        for row in reversed(rows):
            role = "👤 Пользователь" if row["role"] == "user" else "🤖 SKSHAA RP"
            stamp = row["created_at"][:16].replace("T", " ")
            lines.append(f"[{stamp}] {role}:\n{row['content']}")
        buttons = []
        if offset + 12 < total:
            buttons.append([InlineKeyboardButton("⬅️ Старее", callback_data=f"adm:chat:{target_id}:{offset+12}")])
        if offset > 0:
            buttons.append([InlineKeyboardButton("Новее ➡️", callback_data=f"adm:chat:{target_id}:{max(0,offset-12)}")])
        buttons.append([InlineKeyboardButton("👥 К списку", callback_data="adm:chats")])
        await q.edit_message_text("\n\n".join(lines)[-3900:],
                                  reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action == "users":
        with connect() as db:
            rows = db.execute("SELECT user_id,username,first_name,messages_count,blocked FROM users ORDER BY last_seen DESC LIMIT 20").fetchall()
        lines = [f"{('@'+r['username']) if r['username'] else (r['first_name'] or 'без имени')} · ID {r['user_id']} · {r['messages_count']} сообщ. · {'🚫' if r['blocked'] else '🟢'}" for r in rows]
        await q.edit_message_text("👥 ПОСЛЕДНИЕ ПОЛЬЗОВАТЕЛИ\n\n" + ("\n".join(lines) or "Пользователей пока нет."),
                                  reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Назад", callback_data="adm:home")]]))
        return
    edits = {
        "character": (["character_name","personality","appearance","backstory"],
                      ["Новое имя персонажа:", "Характер и манера поведения:", "Внешность (или «нет»):", "Предыстория (или «нет»):"]),
        "world": (["world"], ["Опиши мир и основу сюжета:"]),
        "style": (["style"], ["Опиши стиль ответов:"]),
        "model": (["model"], ["Отправь точный model ID OpenRouter:"]),
        "temperature": (["temperature"], ["Температура от 0 до 1.5 (например 0.9):"]),
    }
    if action in edits:
        keys, prompts = edits[action]
        context.user_data["admin_action"] = {"kind":"edit", "keys":keys, "prompts":prompts, "index":0}
        await q.edit_message_text(prompts[0] + (" Напиши «нет», если поле необязательно." if action == "character" and keys[0] == "appearance" else ""),
                                  reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Отмена", callback_data="adm:home")]]))
        return
    if action in ("block","unblock","clear"):
        context.user_data["admin_action"] = {"kind":action}
        prompt = {"block":"Введи Telegram ID для блокировки:", "unblock":"Введи Telegram ID для разблокировки:", "clear":"Введи Telegram ID, чью историю очистить:"}[action]
        await q.edit_message_text(prompt, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Отмена", callback_data="adm:home")]]))
        return
    if action == "broadcast":
        context.user_data["admin_action"] = {"kind":"broadcast"}
        await q.edit_message_text("Отправь текст рассылки:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Отмена", callback_data="adm:home")]]))
        return
    if action == "home":
        context.user_data.pop("admin_action", None)
        await q.edit_message_text(admin_home(), reply_markup=admin_kb())

async def admin_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    state = context.user_data.get("admin_action")
    if not state or not admin(update.effective_user.id):
        return False
    value = (update.message.text or "").strip()
    if not value:
        await update.message.reply_text("Отправь текстовое значение.")
        return True
    kind = state["kind"]
    if kind == "edit":
        key = state["keys"][state["index"]]
        if len(value) > 12000:
            await update.message.reply_text("Слишком длинно: максимум 12 000 символов.")
            return True
        if value.lower() == "нет" and key in ("appearance","backstory"):
            value = ""
        if key == "temperature":
            try:
                number = float(value)
                if not 0 <= number <= 1.5: raise ValueError()
                value = str(number)
            except ValueError:
                await update.message.reply_text("Нужно число от 0 до 1.5.")
                return True
        set_setting(key, value)
        state["index"] += 1
        if state["index"] < len(state["keys"]):
            await update.message.reply_text(state["prompts"][state["index"]])
        else:
            context.user_data.pop("admin_action", None)
            await update.message.reply_text("✅ Сохранено.", reply_markup=admin_kb())
        return True
    if kind in ("block","unblock","clear"):
        if not value.isdigit():
            await update.message.reply_text("Нужен числовой Telegram ID.")
            return True
        uid = int(value)
        if uid == ADMIN_ID:
            await update.message.reply_text("Владельца нельзя заблокировать или очистить этой командой.")
            return True
        with connect() as db:
            if kind == "block":
                db.execute("UPDATE users SET blocked=1 WHERE user_id=?", (uid,))
                result = "Пользователь заблокирован."
            elif kind == "unblock":
                db.execute("UPDATE users SET blocked=0 WHERE user_id=?", (uid,))
                result = "Пользователь разблокирован."
            else:
                db.execute("DELETE FROM messages WHERE user_id=?", (uid,))
                result = "История пользователя очищена."
        context.user_data.pop("admin_action", None)
        await update.message.reply_text("✅ " + result, reply_markup=admin_kb())
        return True
    if kind == "broadcast":
        context.user_data.pop("admin_action", None)
        with connect() as db:
            rows = db.execute("SELECT user_id FROM users WHERE blocked=0").fetchall()
        status = await update.message.reply_text("📢 Рассылка запущена…")
        sent = failed = 0
        for row in rows:
            try:
                await context.bot.send_message(row["user_id"], value)
                sent += 1
            except Exception as exc:
                failed += 1
                log.warning("Broadcast failed: %s", type(exc).__name__)
        await status.edit_text(f"Готово. Доставлено: {sent}; ошибок: {failed}.", reply_markup=admin_kb())
        return True
    return False

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.effective_user or update.effective_chat.type != "private":
        return
    user = update.effective_user
    if admin(user.id) and await admin_input(update, context):
        return
    blocked = register(user)
    if blocked and not admin(user.id):
        await update.message.reply_text("⛔ Доступ к боту ограничен администрацией.")
        return
    prompt = (update.message.text or update.message.caption or "").strip()
    if prompt.lower() in ("отмена", "/cancel") and any(context.user_data.get(k) for k in ("support_new","support_reply","support_admin_reply")):
        for key in ("support_new","support_reply","support_admin_reply"):
            context.user_data.pop(key, None)
        await update.message.reply_text("Действие отменено.", reply_markup=main_menu(user.id))
        return
    if context.user_data.get("support_new") or context.user_data.get("support_reply"):
        is_new = bool(context.user_data.pop("support_new", False))
        tid = context.user_data.pop("support_reply", None)
        if not prompt:
            await update.message.reply_text("Отправь текстовое сообщение.")
            return
        with connect() as db:
            if is_new:
                cur = db.execute("INSERT INTO support_tickets(user_id,username,status,created_at) VALUES(?,?, 'open', ?)",
                                 (user.id,user.username or "",now()))
                tid = cur.lastrowid
            ticket = db.execute("SELECT status FROM support_tickets WHERE id=? AND user_id=?", (tid,user.id)).fetchone()
            if not ticket or ticket["status"] != "open":
                await update.message.reply_text("Тикет закрыт или не найден.")
                return
            db.execute("INSERT INTO support_messages(ticket_id,sender,text,created_at) VALUES(?,?,?,?)",
                       (tid,"user",prompt[:MAX_MESSAGE],now()))
        try:
            await notify_admin_ticket(context,tid,user.id,user.username or "",prompt,new_ticket=is_new)
        except Exception:
            log.exception("Could not notify owner about support ticket")
        await update.message.reply_text(f"✅ Сообщение добавлено в тикет #{tid}. Ответ поддержки придёт сюда.", reply_markup=main_menu(user.id))
        return
    if admin(user.id) and context.user_data.get("support_admin_reply"):
        tid = context.user_data.pop("support_admin_reply")
        with connect() as db:
            ticket = db.execute("SELECT user_id,status FROM support_tickets WHERE id=?", (tid,)).fetchone()
            if ticket and ticket["status"] == "open":
                db.execute("INSERT INTO support_messages(ticket_id,sender,text,created_at) VALUES(?,?,?,?)",
                           (tid,"admin",prompt[:MAX_MESSAGE],now()))
        if not ticket or ticket["status"] != "open":
            await update.message.reply_text("Тикет закрыт или не найден.", reply_markup=admin_kb())
            return
        try:
            await context.bot.send_message(ticket["user_id"],f"💬 Ответ поддержки по тикету #{tid}:\n\n{prompt}",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("✍️ Ответить",callback_data=f"support:reply:{tid}")]]))
            result = "Ответ доставлен."
        except Exception:
            log.exception("Could not deliver support reply")
            result = "Не удалось доставить ответ пользователю."
        await update.message.reply_text(f"✅ Ответ по тикету #{tid} сохранён. {result}", reply_markup=admin_kb())
        return
    wizard = context.user_data.get("profile_wizard")
    if wizard is not None:
        key, question = PROFILE_STEPS[wizard["index"]]
        value = prompt.strip()
        if not value:
            await update.message.reply_text("Напиши значение или «пропустить».")
            return
        if value.lower() in ("пропустить", "нет", "—") and key in ("appearance", "backstory"):
            value = ""
        if key == "name" and len(value) > 60:
            await update.message.reply_text("Имя должно быть не длиннее 60 символов.")
            return
        wizard["data"][key] = value
        wizard["index"] += 1
        if wizard["index"] < len(PROFILE_STEPS):
            next_key, next_question = PROFILE_STEPS[wizard["index"]]
            await update.message.reply_text(f"✨ Шаг {wizard['index']+1} из 4\n\n{next_question}")
        else:
            save_profile(user.id, profile=wizard["data"])
            context.user_data.pop("profile_wizard", None)
            await update.message.reply_text(
                f"✅ Персонаж {wizard['data'].get('name','Герой')} создан!\n\nТеперь выбери мир или начинай первую сцену.",
                reply_markup=main_menu(update.effective_user.id))
        return
    menu_actions = {
        "🎭 Начать ролевую": "start_roleplay",
        "🧍 Мой персонаж": "profile",
        "🌍 Выбрать сюжет": "scenarios",
        "⚙️ Настройки": "settings",
        "📡 Изучить канал": "channel",
        "🖼 Фото персонажа": "photo",
        "🧹 Новый эпизод": "reset",
        "❔ Помощь": "help",
        "🆘 Поддержка": "support",
        "👑 Админ-панель": "admin",
    }
    if prompt in menu_actions:
        action = menu_actions[prompt]
        if action == "admin":
            if not admin(user.id):
                await update.message.reply_text("⛔ Нет доступа.")
            else:
                await update.message.reply_text(admin_home(), reply_markup=admin_kb())
        elif action == "support":
            await show_support(update, context)
        elif action == "start_roleplay":
            await update.message.reply_text("🎬 Отлично. Опиши первую сцену, действие или реплику своего героя.", reply_markup=main_menu(update.effective_user.id))
        elif action == "profile":
            profile, scenario = get_profile(user.id)
            await update.message.reply_text(
                f"🧍 ТВОЙ ПЕРСОНАЖ\nИмя: {profile.get('name') or 'не задано'}\nВнешность: {profile.get('appearance') or 'не задана'}\nХарактер: {profile.get('personality') or 'не задан'}\nПредыстория: {profile.get('backstory') or 'не задана'}",
                reply_markup=profile_inline())
        elif action == "scenarios":
            await update.message.reply_text("🌍 Выбери мир:", reply_markup=scenarios_inline())
        elif action == "settings":
            profile, scenario = get_profile(user.id)
            await update.message.reply_text(f"⚙️ Настройки\nМир: {scenario}\nСтиль: {profile.get('reply_style')}\nКанал: {profile.get('channel_url') or 'не подключён'}", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🎨 Стили", callback_data="ui:styles")],[InlineKeyboardButton("📡 Канал", callback_data="ui:channel")]]))
        elif action == "channel":
            context.user_data["await_channel_url"] = True
            await update.message.reply_text("📡 Пришли публичную ссылку на канал (t.me/name).")
        elif action == "photo":
            await update.message.reply_text("🖼 Отправь фотографию сюда. Можешь добавить подпись с вопросом или описанием.")
        elif action == "reset":
            clear_history(user.id)
            await update.message.reply_text("🧹 История очищена. Профиль персонажа сохранён.", reply_markup=main_menu(update.effective_user.id))
        elif action == "help":
            await help_cmd(update, context)
        return
    if context.user_data.get("await_channel_url"):
        context.user_data.pop("await_channel_url", None)
        match = re.search(r"(?:https?://)?t\.me/(?:s/)?([A-Za-z0-9_]{5,})", prompt)
        if not match:
            await update.message.reply_text("Не распознал ссылку. Пришли публичную ссылку вида https://t.me/channelname.")
            return
        channel = match.group(1)
        try:
            async with httpx.AsyncClient(timeout=30, follow_redirects=True, headers={"User-Agent":"Mozilla/5.0"}) as client:
                response = await client.get("https://t.me/s/" + channel)
                response.raise_for_status()
            soup = BeautifulSoup(response.text, "html.parser")
            posts = [el.get_text(" ", strip=True) for el in soup.select(".tgme_widget_message_text")]
            posts = [p for p in posts if p][:35]
            if not posts:
                await update.message.reply_text("Не удалось получить публикации. Канал может быть закрытым, пустым или ограниченным.")
                return
            source = "\n\n".join("Публикация " + str(i+1) + ": " + p[:1800] for i,p in enumerate(posts))
            analysis = ("Проанализируй публичные публикации. Составь компактный профиль персонажа: характер, манера речи, длина фраз, лексика, юмор, эмоциональность, интересы и повторяющиеся темы. Разделяй наблюдения и предположения, не выдумывай биографию. Не копируй посты дословно.\n\n" + source)
            await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
            result = await ask_model(user.id, analysis, save=False)
            profile, scenario = get_profile(user.id)
            profile["channel_url"] = "https://t.me/" + channel
            profile["channel_profile"] = result[:10000]
            save_profile(user.id, profile=profile)
            await update.message.reply_text("Изучил " + str(len(posts)) + " доступных публикаций и сохранил профиль манеры общения.\n\n" + result[:2800], reply_markup=main_menu(update.effective_user.id))
        except Exception:
            log.exception("Public channel import failed")
            await update.message.reply_text("Не удалось прочитать канал. Проверь публичную ссылку и попробуй позже.")
        return
    if not prompt and not update.message.photo:
        await update.message.reply_text("Напиши сообщение или отправь фотографию.")
        return
    if len(prompt) > MAX_MESSAGE:
        await update.message.reply_text(f"Сообщение слишком длинное. Максимум {MAX_MESSAGE} символов.")
        return
    image_data = None
    if update.message.photo:
        photo = update.message.photo[-1]
        telegram_file = await context.bot.get_file(photo.file_id)
        raw = await telegram_file.download_as_bytearray()
        image_data = base64.b64encode(bytes(raw)).decode("ascii")
        if not prompt:
            prompt = "Опиши изображение и выдели детали, полезные для ролевого персонажа."
    await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
    try:
        answer = await ask_model(user.id, prompt, image_data=image_data, username=user.username or "")
    except httpx.HTTPStatusError as exc:
        log.exception("OpenRouter HTTP %s", exc.response.status_code)
        await update.message.reply_text(f"⚠️ Ошибка модели (HTTP {exc.response.status_code}). Проверь модель и баланс OpenRouter.")
        return
    except Exception:
        log.exception("Model request failed")
        await update.message.reply_text("⚠️ Не получилось получить ответ. Попробуй позже.")
        return
    for i in range(0, len(answer), 3900):
        await update.message.reply_text(answer[i:i+3900])

async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    log.exception("Unhandled Telegram error", exc_info=context.error)

def main():
    init_db()
    app: Application = ApplicationBuilder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("reset", reset_cmd))
    app.add_handler(CommandHandler("admin", admin_cmd))
    app.add_handler(CallbackQueryHandler(admin_callback, pattern=r"^(adm|ui|support):"))
    app.add_handler(MessageHandler((filters.TEXT | filters.PHOTO) & ~filters.COMMAND, handle_message))
    app.add_error_handler(error_handler)
    log.info("Roleplay bot starting; DB=%s; model=%s", DB_PATH, setting("model"))
    app.run_polling(allowed_updates=Update.ALL_TYPES)

if __name__ == "__main__":
    main()
