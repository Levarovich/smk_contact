import asyncio
import html
import io
import logging
import os
import re
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional

from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ChatMemberUpdated,
    ErrorEvent,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    TelegramObject,
)
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont

from db import Database, normalize_tg_link

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("vip_gate")

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "catalog.db").strip()
BACKUP_DIR = os.getenv("BACKUP_DIR", "backups").strip()
BACKUP_INTERVAL_HOURS = int(os.getenv("BACKUP_INTERVAL_HOURS", "12") or "12")

PRIMARY_ADMIN_ID = int(
    (os.getenv("PRIMARY_ADMIN_ID") or os.getenv("ADMIN_ID") or "0").split(",")[0].strip() or "0"
)
BACKUP_ADMIN_ID = int((os.getenv("BACKUP_ADMIN_ID") or "0").strip() or "0")

ENV_VIP_CHANNEL_ID = int((os.getenv("VIP_CHANNEL_ID") or os.getenv("CHANNEL_ID") or "0").strip() or "0")
ENV_VIP_CHANNEL_URL = (os.getenv("VIP_CHANNEL_URL") or os.getenv("CHANNEL_URL") or "").strip()

TG_API_ID_RAW = (os.getenv("TG_API_ID") or os.getenv("API_ID") or "").strip()
TG_API_HASH = (os.getenv("TG_API_HASH") or os.getenv("API_HASH") or "").strip()
WORKER_SESSION_NAME = (os.getenv("WORKER_SESSION_NAME") or os.getenv("TELETHON_SESSION") or "worker_session").strip()
WORKER_INTERVAL_SECONDS = int((os.getenv("WORKER_INTERVAL_SECONDS") or os.getenv("CHECK_INTERVAL") or "1800").strip() or "1800")

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN в окружении / .env")

db = Database(
    db_path=DB_PATH,
    primary_admin_id=PRIMARY_ADMIN_ID,
    backup_admin_id=BACKUP_ADMIN_ID,
)

# Ключ кэша: (profile_id, user_id, can_view, views_count)
_WATERMARK_CACHE: dict[tuple[int, int, bool, int], bytes] = {}
_WATERMARK_SEMAPHORE = asyncio.Semaphore(3)
_TELETHON_CLIENT: object = None


# ======================== АНТИФЛУД / ЗАЩИТА ОТ ПЕРЕГРУЗКИ ========================

class AntiFloodMiddleware(BaseMiddleware):
    """Защита от спама кликами и перегрузки CPU рендерингом карточек."""

    def __init__(self, rate_limit: float = 0.65, burst_limit: int = 8, ban_seconds: float = 15.0) -> None:
        self.rate_limit = rate_limit
        self.burst_limit = burst_limit
        self.ban_seconds = ban_seconds
        self._last_time: dict[int, float] = {}
        self._burst_count: dict[int, int] = {}
        self._banned_until: dict[int, float] = {}

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        user = data.get("event_from_user")
        if not user:
            return await handler(event, data)

        uid = int(user.id)
        if db.is_any_admin(uid):
            return await handler(event, data)

        now = time.monotonic()

        if len(self._last_time) > 10000:
            cutoff = now - 300.0
            self._last_time = {k: v for k, v in self._last_time.items() if v > cutoff}
            self._burst_count.clear()
            self._banned_until = {k: v for k, v in self._banned_until.items() if v > now}

        ban_exp = self._banned_until.get(uid, 0.0)
        if now < ban_exp:
            if isinstance(event, CallbackQuery):
                try:
                    await event.answer("Слишком частые нажатия. Подождите пару секунд.", show_alert=False)
                except Exception:
                    pass
            return None

        last = self._last_time.get(uid, 0.0)
        delta = now - last
        self._last_time[uid] = now

        if delta < self.rate_limit:
            cnt = self._burst_count.get(uid, 0) + 1
            self._burst_count[uid] = cnt
            if cnt >= self.burst_limit:
                self._banned_until[uid] = now + self.ban_seconds
                self._burst_count[uid] = 0
                logger.warning("AntiFlood: временная блокировка спамера %s на %ss", uid, self.ban_seconds)
            if isinstance(event, CallbackQuery):
                try:
                    await event.answer()
                except Exception:
                    pass
            return None

        self._burst_count[uid] = 0
        return await handler(event, data)


# ======================== СОСТОЯНИЯ (FSM) ========================

class AddProfileFSM(StatesGroup):
    number = State()
    photo = State()
    name = State()
    city = State()
    tg_link = State()


class EditProfileFSM(StatesGroup):
    profile_id = State()
    photo = State()
    name = State()
    city = State()
    tg_link = State()


class DeleteProfileFSM(StatesGroup):
    profile_id = State()


class ProfileViewersFSM(StatesGroup):
    profile_id = State()


class AccessManageFSM(StatesGroup):
    add_prepaid_client = State()
    grant_full_user_id = State()
    revoke_full_user_id = State()
    grant_single = State()
    revoke_single = State()


class UserHistoryFSM(StatesGroup):
    user_id = State()


class SendCardFSM(StatesGroup):
    user_id = State()
    card_text = State()


class CardTemplateFSM(StatesGroup):
    text = State()


class PaymentReceiptFSM(StatesGroup):
    waiting_receipt = State()


class SearchByNumberFSM(StatesGroup):
    number = State()


class MessageToAdminFSM(StatesGroup):
    text = State()


class AdminReplyFSM(StatesGroup):
    text = State()


class BroadcastFSM(StatesGroup):
    audience = State()
    text = State()
    confirm = State()


# ======================== БЕЗОПАСНЫЕ ОБЁРТКИ TELEGRAM API ========================

async def safe_callback_answer(
    callback: CallbackQuery,
    text: Optional[str] = None,
    show_alert: bool = False,
) -> None:
    try:
        await callback.answer(text=text, show_alert=show_alert)
    except (TelegramBadRequest, TelegramForbiddenError):
        pass
    except Exception:
        pass


# ======================== РЕЗОЛВ КЛИЕНТОВ (ID / @USERNAME / ПЕРЕСЫЛКА) ========================

def _extract_username_token(raw: str) -> Optional[str]:
    val = (raw or "").strip()
    if val.startswith("https://t.me/"):
        val = val[len("https://t.me/"):]
    elif val.startswith("http://t.me/"):
        val = val[len("http://t.me/"):]
    elif val.startswith("t.me/"):
        val = val[len("t.me/"):]
    val = val.split("?", maxsplit=1)[0].strip("/").lstrip("@")
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", val):
        return val
    return None


async def resolve_user_identifier(
    bot: Bot,
    raw_token: str,
) -> tuple[Optional[int], Optional[str], Optional[str]]:
    token = (raw_token or "").strip()
    if not token:
        return None, None, None

    if token.isdigit():
        uid = int(token)
        try:
            chat = await bot.get_chat(uid)
            return uid, getattr(chat, "username", None), getattr(chat, "first_name", None)
        except Exception:
            return uid, None, None

    uname = _extract_username_token(token)
    if not uname:
        return None, None, None

    db_uid = db.find_user_id_by_username(uname)
    if db_uid:
        return db_uid, uname, None

    try:
        chat = await bot.get_chat(f"@{uname}")
        if getattr(chat, "id", None):
            return int(chat.id), getattr(chat, "username", None) or uname, getattr(chat, "first_name", None)
    except Exception:
        pass

    if _TELETHON_CLIENT is not None:
        try:
            entity = await _TELETHON_CLIENT.get_entity(uname)  # type: ignore[attr-defined]
            if getattr(entity, "id", None):
                return (
                    int(entity.id),
                    getattr(entity, "username", None) or uname,
                    getattr(entity, "first_name", None),
                )
        except Exception:
            pass

    return None, uname, None


# ======================== ФОРМАТИРОВАНИЕ РЕКВИЗИТОВ ДЛЯ КОПИРОВАНИЯ ========================

def format_copyable_card_text(raw_text: str) -> str:
    text = (raw_text or "").strip()
    if not text:
        return ""
    if "<code>" in text or "<pre>" in text:
        return text

    escaped = html.escape(text)
    lines: list[str] = []
    for line in escaped.splitlines():
        stripped = line.strip()
        if not stripped:
            lines.append("")
            continue

        new_line, count = re.subn(
            r"(?<!\d)(\d{4}[\s-]?\d{4}[\s-]?\d{4}[\s-]?\d{4})(?!\d)",
            lambda m: f"<code>{m.group(1)}</code>",
            line,
        )
        if count > 0:
            lines.append(new_line)
            continue

        new_line, count = re.subn(
            r"\b([A-Z]{2}\d{2}[A-Z0-9]{11,30})\b",
            lambda m: f"<code>{m.group(1)}</code>",
            line,
        )
        if count > 0:
            lines.append(new_line)
            continue

        new_line, count = re.subn(
            r"(?<!\d)(\+?\d[\d\s()-]{9,18}\d)(?!\d)",
            lambda m: f"<code>{m.group(1)}</code>",
            line,
        )
        if count > 0:
            lines.append(new_line)
            continue

        lines.append(line)

    return "\n".join(lines)


# ======================== ПРОВЕРКА УЧАСТИЯ В VIP-КАНАЛЕ ========================

def get_vip_channel_id() -> int:
    return db.get_vip_channel_id(ENV_VIP_CHANNEL_ID)


async def is_user_in_vip_channel(bot: Bot, user_id: int) -> bool:
    if db.is_any_admin(user_id):
        return True
    if db.has_any_paid_access(user_id):
        return True

    channel_id = get_vip_channel_id()
    if not channel_id:
        return False
    try:
        member = await bot.get_chat_member(chat_id=channel_id, user_id=user_id)
        status = str(getattr(member, "status", ""))
        if status in {"creator", "administrator", "member"}:
            return True
        if status == "restricted":
            return bool(getattr(member, "is_member", False))
        return False
    except Exception:
        return False


async def get_vip_invite_url(bot: Bot) -> str:
    saved_url = db.get_vip_channel_url(ENV_VIP_CHANNEL_URL)
    if saved_url:
        return saved_url
    channel_id = get_vip_channel_id()
    if not channel_id:
        return ""
    try:
        chat = await bot.get_chat(channel_id)
        if getattr(chat, "username", None):
            url = f"https://t.me/{chat.username}"
            db.set_vip_channel_url(url)
            return url
        if getattr(chat, "invite_link", None):
            db.set_vip_channel_url(chat.invite_link)
            return chat.invite_link
        link_obj = await bot.create_chat_invite_link(chat_id=channel_id, name="SMK Contact Gate")
        if link_obj and link_obj.invite_link:
            db.set_vip_channel_url(link_obj.invite_link)
            return link_obj.invite_link
    except Exception:
        pass
    return ""


async def ensure_vip_access_or_deny(
    event: Message | CallbackQuery,
    bot: Bot,
    start_arg: str = "",
) -> bool:
    user = event.from_user
    if not user:
        return False
    if await is_user_in_vip_channel(bot=bot, user_id=user.id):
        return True

    if isinstance(event, CallbackQuery):
        await safe_callback_answer(event, "Доступ только для участников VIP-канала", show_alert=True)

    await clear_user_ephemeral_messages(bot=bot, user_id=user.id, clear_catalog=True)

    channel_id = get_vip_channel_id()
    invite_url = await get_vip_invite_url(bot)

    rows: list[list[InlineKeyboardButton]] = []
    if invite_url:
        rows.append([InlineKeyboardButton(text="🔒 Вступить в VIP-канал", url=invite_url)])
    check_payload = f"vip_check:{start_arg}" if start_arg else "vip_check:"
    rows.append([InlineKeyboardButton(text="🔄 Я вступил, проверить доступ", callback_data=check_payload)])

    if not channel_id:
        text = (
            "⛔ <b>Доступ к боту закрыт.</b>\n\n"
            "Бот находится в режиме настройки VIP-канала. Попробуйте позже."
        )
    else:
        text = (
            "⛔ <b>Доступ закрыт</b>\n\n"
            "Этот бот работает только для участников закрытого VIP-канала.\n"
            "Если вы не состоите в канале, просмотр анкет недоступен."
        )

    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text=text,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        protect_content=True,
    )
    return False


# ======================== РЕНДЕР ЗАЩИЩЁННОЙ КАРТОЧКИ (ФОТО + ТЕКСТ В КАРТИНКЕ + ВОТЕРМАРКИ) ========================

def _load_font(size: int) -> ImageFont.ImageFont:
    candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
        "arial.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size=size)
            except Exception:
                pass
    return ImageFont.load_default()


def _truncate_text_to_width(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.ImageFont,
    max_width: int,
) -> str:
    if draw.textbbox((0, 0), text, font=font)[2] <= max_width:
        return text
    trimmed = text
    while len(trimmed) > 3 and draw.textbbox((0, 0), trimmed + "…", font=font)[2] > max_width:
        trimmed = trimmed[:-1]
    return trimmed + "…"


def render_protected_profile_card(
    image_bytes: bytes,
    watermark_text: str,
    title_line: str,
    city_line: str,
    status_line: str,
    views_line: str,
    is_unlocked: bool,
) -> bytes:
    with Image.open(io.BytesIO(image_bytes)) as raw_img:
        photo = raw_img.convert("RGBA")

    # Приводим ширину карточки к стандарту 720..1080 px, чтобы текст всегда читался чётко
    target_w = max(720, min(1080, photo.width))
    if photo.width != target_w:
        ratio = target_w / float(photo.width)
        photo = photo.resize((target_w, max(1, int(photo.height * ratio))), Image.Resampling.LANCZOS)

    w, photo_h = photo.size
    footer_h = max(205, int(w * 0.27))
    total_h = photo_h + footer_h

    # Единый холст: сверху фото, снизу тёмная плашка со всей информацией
    canvas = Image.new("RGBA", (w, total_h), (18, 20, 26, 255))
    canvas.paste(photo, (0, 0))

    draw = ImageDraw.Draw(canvas)
    draw.line([(0, photo_h), (w, photo_h)], fill=(52, 58, 72, 255), width=2)

    pad_x = max(26, w // 25)
    max_text_w = w - pad_x * 2

    font_title = _load_font(max(28, w // 22))
    font_city = _load_font(max(22, w // 28))
    font_status = _load_font(max(20, w // 31))
    font_views = _load_font(max(17, w // 37))

    title_fit = _truncate_text_to_width(draw, title_line, font_title, max_text_w)
    city_fit = _truncate_text_to_width(draw, city_line, font_city, max_text_w)
    status_fit = _truncate_text_to_width(draw, status_line, font_status, max_text_w)

    y_cursor = photo_h + max(18, int(footer_h * 0.10))
    draw.text((pad_x, y_cursor), title_fit, font=font_title, fill=(255, 255, 255, 255))

    y_cursor += max(38, int(footer_h * 0.23))
    draw.text((pad_x, y_cursor), city_fit, font=font_city, fill=(205, 212, 224, 255))

    y_cursor += max(36, int(footer_h * 0.22))
    status_color = (88, 224, 138, 255) if is_unlocked else (245, 185, 85, 255)
    draw.text((pad_x, y_cursor), status_fit, font=font_status, fill=status_color)

    y_cursor += max(34, int(footer_h * 0.21))
    draw.text((pad_x, y_cursor), views_line, font=font_views, fill=(140, 149, 166, 255))

    # Полупрозрачная персональная вотермарка поверх всего холста (и фото, и текстового блока)
    overlay = Image.new("RGBA", (w, total_h), (0, 0, 0, 0))
    w_draw = ImageDraw.Draw(overlay)
    wm_font = _load_font(max(13, min(w, total_h) // 44))

    bbox = w_draw.textbbox((0, 0), watermark_text, font=wm_font)
    text_w = max(1, bbox[2] - bbox[0])
    text_h = max(1, bbox[3] - bbox[1])

    seed = sum(ord(ch) for ch in watermark_text)
    jx = ((seed * 7) % 19) - 9
    jy = ((seed * 13) % 19) - 9

    wm_pad_x = max(12, w // 50)
    wm_pad_y = max(12, total_h // 60)

    anchors = [
        (max(wm_pad_x, w - text_w - wm_pad_x + jx), max(wm_pad_y, photo_h - text_h - wm_pad_y + jy)),
        (max(wm_pad_x, wm_pad_x + jx), max(wm_pad_y, int(photo_h * 0.25) + jy)),
        (max(wm_pad_x, int(w * 0.42) + jx), max(wm_pad_y, int(photo_h * 0.55) - jy)),
        (max(wm_pad_x, w - text_w - wm_pad_x - jx), max(wm_pad_y, total_h - text_h - 16)),
    ]

    for x, y in anchors:
        x = max(4, min(w - text_w - 4, x))
        y = max(4, min(total_h - text_h - 4, y))
        w_draw.text((x + 1, y + 1), watermark_text, font=wm_font, fill=(0, 0, 0, 46))
        w_draw.text((x, y), watermark_text, font=wm_font, fill=(255, 255, 255, 56))

    combined = Image.alpha_composite(canvas, overlay).convert("RGB")
    out = io.BytesIO()
    combined.save(out, format="JPEG", quality=90, optimize=True)
    return out.getvalue()


async def build_watermarked_input_file(
    bot: Bot,
    file_id: str,
    profile: dict,
    user_id: int,
    can_view: bool,
    views_count: int,
) -> BufferedInputFile:
    profile_id = int(profile["id"])
    cache_key = (profile_id, user_id, can_view, views_count)
    if cache_key not in _WATERMARK_CACHE:
        async with _WATERMARK_SEMAPHORE:
            if cache_key not in _WATERMARK_CACHE:
                tg_file = await bot.get_file(file_id)
                buf = io.BytesIO()
                await bot.download_file(tg_file.file_path, destination=buf)

                name = str(profile.get("name") or "—")
                city = str(profile.get("city") or "—")
                title_line = f"Анкета #{profile_id} — {name}"
                city_line = f"Город: {city}"
                status_line = (
                    "Контакт открыт — нажмите «Написать девушке» ниже"
                    if can_view
                    else "Контакт закрыт — купите контакт или полный доступ"
                )
                views_line = f"Просмотров: {views_count}"

                rendered = await asyncio.to_thread(
                    render_protected_profile_card,
                    buf.getvalue(),
                    f"ID {user_id}",
                    title_line,
                    city_line,
                    status_line,
                    views_line,
                    can_view,
                )
                _WATERMARK_CACHE[cache_key] = rendered
                if len(_WATERMARK_CACHE) > 800:
                    _WATERMARK_CACHE.pop(next(iter(_WATERMARK_CACHE)))

    return BufferedInputFile(_WATERMARK_CACHE[cache_key], filename=f"p{profile_id}_u{user_id}.jpg")


def invalidate_profile_cache(profile_id: int) -> None:
    keys_to_drop = [k for k in _WATERMARK_CACHE if k[0] == profile_id]
    for k in keys_to_drop:
        _WATERMARK_CACHE.pop(k, None)


# ======================== ЕДИНОЕ ОКНО И АВТООЧИСТКА СООБЩЕНИЙ ========================

async def safe_delete_msg(bot: Bot, chat_id: int, msg_id: Optional[int]) -> bool:
    if not msg_id:
        return False
    try:
        await bot.delete_message(chat_id=chat_id, message_id=msg_id)
        return True
    except Exception:
        return False


async def delete_user_message_silently(message: Message) -> None:
    try:
        await message.delete()
    except Exception:
        pass


async def delete_previous_system_message(bot: Bot, user_id: int) -> bool:
    sys_msg_id = db.get_last_system_msg_id(user_id)
    deleted = await safe_delete_msg(bot, chat_id=user_id, msg_id=sys_msg_id)
    db.set_last_system_msg_id(user_id, None)
    return deleted


async def delete_previous_catalog_message(bot: Bot, user_id: int) -> bool:
    cat_msg_id = db.get_last_catalog_msg_id(user_id)
    deleted = await safe_delete_msg(bot, chat_id=user_id, msg_id=cat_msg_id)
    db.set_last_catalog_msg_id(user_id, None)
    return deleted


async def delete_payment_message_for_user(bot: Bot, user_id: int) -> bool:
    pay_msg_id = db.get_last_payment_msg_id(user_id)
    deleted = await safe_delete_msg(bot, chat_id=user_id, msg_id=pay_msg_id)
    db.set_last_payment_msg_id(user_id, None)
    return deleted


async def clear_user_ephemeral_messages(
    bot: Bot,
    user_id: int,
    clear_system: bool = True,
    clear_payment: bool = True,
    clear_catalog: bool = False,
) -> tuple[bool, bool]:
    sys_del = await delete_previous_system_message(bot, user_id) if clear_system else False
    pay_del = await delete_payment_message_for_user(bot, user_id) if clear_payment else False
    if clear_catalog:
        await delete_previous_catalog_message(bot, user_id)
    return sys_del, pay_del


async def send_single_system_message(
    bot: Bot,
    user_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup | ReplyKeyboardMarkup] = None,
    protect_content: bool = True,
) -> Optional[int]:
    await delete_previous_system_message(bot, user_id)
    is_admin = db.is_any_admin(user_id)
    try:
        sent = await bot.send_message(
            chat_id=user_id,
            text=text,
            parse_mode="HTML",
            reply_markup=reply_markup,
            protect_content=False if is_admin else protect_content,
        )
        db.set_last_system_msg_id(user_id, sent.message_id)
        return sent.message_id
    except (TelegramForbiddenError, TelegramBadRequest):
        return None


# ======================== КЛАВИАТУРЫ ========================

def get_main_reply_keyboard(user_id: int) -> ReplyKeyboardMarkup:
    if db.is_any_admin(user_id):
        return ReplyKeyboardMarkup(
            keyboard=[
                [KeyboardButton(text="📋 Каталог"), KeyboardButton(text="📑 Список анкет")],
                [KeyboardButton(text="➕ Добавить анкету"), KeyboardButton(text="✏️ Редактировать анкету")],
                [KeyboardButton(text="🗑 Удалить анкету"), KeyboardButton(text="📣 Рассылка")],
                [KeyboardButton(text="💳 Отправить карту"), KeyboardButton(text="⚙️ Шаблон карты")],
                [KeyboardButton(text="➕ Добавить клиента"), KeyboardButton(text="✅ Выдать полный доступ")],
                [KeyboardButton(text="⛔ Снять полный доступ"), KeyboardButton(text="🔓 Открыть 1 анкету")],
                [KeyboardButton(text="🔒 Закрыть 1 анкету"), KeyboardButton(text="👥 Пользователи")],
                [KeyboardButton(text="🕵️‍♂️ История ников"), KeyboardButton(text="📊 Статус")],
                [KeyboardButton(text="💾 Бэкап БД"), KeyboardButton(text="🔄 Перехват прав")],
                [KeyboardButton(text="🔙 Вернуть права")],
            ],
            resize_keyboard=True,
        )

    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📋 Каталог"), KeyboardButton(text="🔎 Поиск по номеру")],
            [KeyboardButton(text="⭐️ Купить полный доступ"), KeyboardButton(text="✉️ Написать админу")],
        ],
        resize_keyboard=True,
    )


def get_cancel_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="❌ Отмена")]],
        resize_keyboard=True,
    )


def get_card_input_keyboard() -> ReplyKeyboardMarkup:
    saved = db.get_saved_card_template()
    rows: list[list[KeyboardButton]] = []
    if saved:
        rows.append([KeyboardButton(text="📋 Отправить сохранённую карту")])
    rows.append([KeyboardButton(text="❌ Отмена")])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)


def get_broadcast_audience_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🟢 Только с доступом"), KeyboardButton(text="🌐 Всем пользователям")],
            [KeyboardButton(text="❌ Отмена")],
        ],
        resize_keyboard=True,
    )


def get_broadcast_confirm_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🚀 Отправить рассылку"), KeyboardButton(text="❌ Отмена")],
        ],
        resize_keyboard=True,
    )


def build_after_add_keyboard(profile_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="➕ Ещё одну", callback_data="add_more:start")],
            [
                InlineKeyboardButton(text="✏️ Редактировать", callback_data=f"edit_open:{profile_id}"),
                InlineKeyboardButton(text="🗑 Удалить", callback_data=f"del_ask:{profile_id}"),
            ],
        ]
    )


def build_edit_fields_keyboard(profile_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🖼 Заменить фото", callback_data=f"edit_field:{profile_id}:photo"),
                InlineKeyboardButton(text="🔗 Изменить ТГ ссылку", callback_data=f"edit_field:{profile_id}:tg_link"),
            ],
            [
                InlineKeyboardButton(text="👤 Изменить имя", callback_data=f"edit_field:{profile_id}:name"),
                InlineKeyboardButton(text="📍 Изменить город", callback_data=f"edit_field:{profile_id}:city"),
            ],
            [
                InlineKeyboardButton(text="🗑 Удалить анкету", callback_data=f"del_ask:{profile_id}"),
                InlineKeyboardButton(text="✔ Готово", callback_data=f"edit_done:{profile_id}"),
            ],
        ]
    )


def build_stats_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📊 Просмотры по анкетам", callback_data="stats:by_profile:0"),
                InlineKeyboardButton(text="🔥 Топ анкет", callback_data="stats:top"),
            ],
            [
                InlineKeyboardButton(text="👁 Кто смотрел анкету", callback_data="stats:viewers"),
                InlineKeyboardButton(text="💤 Непросмотренные", callback_data="stats:unviewed"),
            ],
            [
                InlineKeyboardButton(text="📅 Активность 24ч / 7д", callback_data="stats:activity"),
            ],
        ]
    )


def format_profile_card_for_admin(profile: dict) -> str:
    pid = int(profile["id"])
    views_info = db.get_profile_views_summary(pid)
    return (
        f"🛠 <b>Анкета #{pid}</b>\n"
        f"👤 Имя: <b>{profile.get('name') or '—'}</b>\n"
        f"📍 Город: <b>{profile.get('city') or '—'}</b>\n"
        f"🔗 ТГ: <code>{profile.get('tg_link') or '—'}</code>\n"
        f"👁 Просмотров: <b>{views_info['total_views']}</b> (уникальных: <b>{views_info['unique_users']}</b>)\n\n"
        f"Выберите действие:"
    )


def get_notified_admin_ids() -> list[int]:
    ids: list[int] = []
    active_id = db.get_active_admin_id()
    if active_id:
        ids.append(active_id)
    if PRIMARY_ADMIN_ID and PRIMARY_ADMIN_ID not in ids:
        ids.append(PRIMARY_ADMIN_ID)
    if BACKUP_ADMIN_ID and BACKUP_ADMIN_ID not in ids:
        ids.append(BACKUP_ADMIN_ID)
    return ids


# ======================== КАРТОЧКА АНКЕТЫ ДЛЯ ПОЛЬЗОВАТЕЛЯ ========================

def build_profile_keyboard(profile: dict, user_id: int) -> InlineKeyboardMarkup:
    pid = int(profile["id"])
    can_view = db.can_view_contact(user_id=user_id, profile_id=pid)
    tg_url = normalize_tg_link(profile.get("tg_link") or "")

    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data=f"nav:prev:{pid}"),
            InlineKeyboardButton(text="🔎 Поиск", callback_data="search:prompt"),
            InlineKeyboardButton(text="Вперёд ➡️", callback_data=f"nav:next:{pid}"),
        ]
    ]

    if can_view and tg_url:
        rows.append([
            InlineKeyboardButton(
                text="📩 Написать девушке",
                url=tg_url,
            )
        ])
    elif can_view and not tg_url:
        rows.append([
            InlineKeyboardButton(
                text="⚠️ Ссылка не указана — написать админу",
                callback_data=f"msg_admin:profile:{pid}",
            )
        ])
    else:
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Купить контакт #{pid}",
                callback_data=f"buy_contact:one:{pid}",
            )
        ])
        rows.append([
            InlineKeyboardButton(
                text="⭐️ Полный доступ ко всем",
                callback_data=f"buy_contact:full:{pid}",
            )
        ])

    return InlineKeyboardMarkup(inline_keyboard=rows)


async def send_card_to_user(bot: Bot, user_id: int, card_text: str) -> int:
    await delete_payment_message_for_user(bot, user_id)
    await delete_previous_system_message(bot, user_id)
    copyable_block = format_copyable_card_text(card_text)
    sent = await bot.send_message(
        chat_id=user_id,
        text=(
            f"💳 <b>Реквизиты для оплаты</b> <i>(нажмите на номер карты, чтобы скопировать)</i>:\n\n"
            f"{copyable_block}\n\n"
            f"<i>После перевода нажмите «📎 Прислать чек / скриншот» или сразу отправьте фото/PDF чека в этот чат.</i>"
        ),
        parse_mode="HTML",
        protect_content=True,
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📎 Прислать чек / скриншот", callback_data="send_receipt:start")],
                [InlineKeyboardButton(text="✅ Я оплатил", callback_data="pay_done_notify")],
            ]
        ),
    )
    db.set_last_payment_msg_id(user_id, sent.message_id)
    return sent.message_id


async def send_or_edit_profile(
    target: Message | CallbackQuery,
    bot: Bot,
    user_id: int,
    profile: Optional[dict],
    edit_existing: bool = False,
    replace_previous: bool = False,
) -> None:
    chat_id = target.message.chat.id if isinstance(target, CallbackQuery) and target.message else target.chat.id

    await delete_previous_system_message(bot, user_id)

    if not profile:
        text = "Анкета не найдена или каталог пока пуст."
        if isinstance(target, CallbackQuery):
            await safe_callback_answer(target, text, show_alert=True)
        else:
            await send_single_system_message(
                bot=bot,
                user_id=user_id,
                text=text,
                reply_markup=get_main_reply_keyboard(user_id),
                protect_content=True,
            )
        return

    if isinstance(target, CallbackQuery):
        await safe_callback_answer(target)

    profile_id = int(profile["id"])
    views_count = db.log_view(user_id=user_id, profile_id=profile_id)
    db.set_last_viewed_profile_id(user_id, profile_id)
    can_view = db.can_view_contact(user_id=user_id, profile_id=profile_id)
    kb = build_profile_keyboard(profile, user_id=user_id)

    # Весь текст вшит в картинку; caption=None, чтобы при скриншоте замазывалось 100% информации
    photo_file = await build_watermarked_input_file(
        bot=bot,
        file_id=profile["photo_file_id"],
        profile=profile,
        user_id=user_id,
        can_view=can_view,
        views_count=views_count,
    )

    if isinstance(target, CallbackQuery) and edit_existing and target.message and target.message.photo:
        try:
            await target.message.edit_media(
                media=InputMediaPhoto(media=photo_file, caption=None),
                reply_markup=kb,
            )
            db.set_last_catalog_msg_id(user_id, target.message.message_id)
            return
        except Exception:
            pass

    if replace_previous:
        await delete_previous_catalog_message(bot, user_id=user_id)

    try:
        sent = await bot.send_photo(
            chat_id=chat_id,
            photo=photo_file,
            caption=None,
            reply_markup=kb,
            protect_content=True,
        )
        db.set_last_catalog_msg_id(user_id, sent.message_id)
    except (TelegramForbiddenError, TelegramBadRequest):
        pass


async def refresh_user_active_profile_window(
    bot: Bot,
    user_id: int,
    priority_profile_id: Optional[int] = None,
) -> bool:
    win = db.get_user_window_state(user_id)
    cat_msg_id = win.get("last_catalog_msg_id")
    target_pid = priority_profile_id or win.get("last_viewed_profile_id")
    profile = db.get_profile_by_id(int(target_pid)) if target_pid else db.get_adjacent_profile(None, "next")
    if not profile:
        return False

    pid = int(profile["id"])
    db.set_last_viewed_profile_id(user_id, pid)
    views_count = max(1, db.get_user_profile_views_count(user_id, pid))
    can_view = db.can_view_contact(user_id=user_id, profile_id=pid)
    kb = build_profile_keyboard(profile, user_id=user_id)

    photo_file = await build_watermarked_input_file(
        bot=bot,
        file_id=profile["photo_file_id"],
        profile=profile,
        user_id=user_id,
        can_view=can_view,
        views_count=views_count,
    )

    if cat_msg_id:
        try:
            await bot.edit_message_media(
                chat_id=user_id,
                message_id=int(cat_msg_id),
                media=InputMediaPhoto(media=photo_file, caption=None),
                reply_markup=kb,
            )
            return True
        except Exception:
            await delete_previous_catalog_message(bot, user_id)

    try:
        sent = await bot.send_photo(
            chat_id=user_id,
            photo=photo_file,
            caption=None,
            reply_markup=kb,
            protect_content=True,
        )
        db.set_last_catalog_msg_id(user_id, sent.message_id)
        return True
    except Exception:
        return False


async def notify_admins(
    bot: Bot,
    text: str,
    exclude_user_id: Optional[int] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
) -> None:
    for admin_id in get_notified_admin_ids():
        if exclude_user_id and admin_id == exclude_user_id:
            continue
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML", reply_markup=reply_markup)
        except Exception:
            if admin_id == PRIMARY_ADMIN_ID and BACKUP_ADMIN_ID and db.get_active_admin_id() != BACKUP_ADMIN_ID:
                db.failover_to_backup()
                try:
                    await bot.send_message(
                        chat_id=BACKUP_ADMIN_ID,
                        text=f"⚠️ Основной админ недоступен, права переведены на резервного.\n\n{text}",
                        parse_mode="HTML",
                        reply_markup=reply_markup,
                    )
                except Exception:
                    pass


async def background_backup_loop(bot: Bot) -> None:
    if BACKUP_INTERVAL_HOURS <= 0:
        return
    interval_sec = BACKUP_INTERVAL_HOURS * 3600
    while True:
        await asyncio.sleep(interval_sec)
        try:
            path = await asyncio.to_thread(db.create_backup, BACKUP_DIR)
            for admin_id in get_notified_admin_ids():
                try:
                    await bot.send_document(
                        chat_id=admin_id,
                        document=FSInputFile(path),
                        caption=f"💾 Автобэкап БД: <code>{os.path.basename(path)}</code>",
                        parse_mode="HTML",
                    )
                    break
                except Exception:
                    continue
        except Exception as exc:
            logger.error("Ошибка автобэкапа БД: %s", exc)


# --- Встроенный фоновый воркер отслеживания ников клиентов ---

async def _run_username_sync_once(bot: Bot, client: object) -> None:
    users = await asyncio.to_thread(db.get_users_for_username_watch)
    for item in users:
        uid = int(item["user_id"])
        try:
            entity = await client.get_entity(uid)  # type: ignore[attr-defined]
        except Exception:
            continue

        new_nick = (getattr(entity, "username", None) or "").strip() or None
        new_fn = (getattr(entity, "first_name", None) or "").strip() or None
        old_nick = (item.get("username") or "").strip() or None
        old_fn = (item.get("first_name") or "").strip() or None

        if new_nick != old_nick or new_fn != old_fn:
            await asyncio.to_thread(db.log_user_identity_change, uid, old_nick, new_nick, old_fn, new_fn)
            old_fmt = f"@{old_nick}" if old_nick else "—"
            new_fmt = f"@{new_nick}" if new_nick else "удалён / нет ника"
            await notify_admins(
                bot,
                f"🔄 <b>Воркер: клиент сменил данные</b>\n"
                f"ID: <code>{uid}</code>\n"
                f"Ник: {old_fmt} → {new_fmt}\n"
                f"Имя: {old_fn or '—'} → {new_fn or '—'}",
            )
        await asyncio.sleep(1.5)


async def background_username_worker_loop(bot: Bot) -> None:
    global _TELETHON_CLIENT
    if not TG_API_ID_RAW or not TG_API_ID_RAW.isdigit() or not TG_API_HASH:
        return
    try:
        from telethon import TelegramClient
    except ImportError:
        await notify_admins(
            bot,
            "⚠️ Воркер не запущен: в окружении не установлен <code>Telethon</code>.",
        )
        return

    api_id = int(TG_API_ID_RAW)
    interval_sec = max(60, WORKER_INTERVAL_SECONDS)
    client = TelegramClient(WORKER_SESSION_NAME, api_id, TG_API_HASH)

    try:
        await client.connect()
        if not await client.is_user_authorized():
            await notify_admins(
                bot,
                f"⚠️ Воркер <code>{WORKER_SESSION_NAME}</code> не авторизован. "
                f"Пройдите вход в сессию один раз через консоль.",
            )
            return

        _TELETHON_CLIENT = client
        while True:
            try:
                await _run_username_sync_once(bot=bot, client=client)
            except Exception as exc:
                logger.warning("Ошибка цикла воркера ников: %s", exc)
            await asyncio.sleep(interval_sec)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.error("Критическая ошибка воркера Telethon: %s", exc)
    finally:
        _TELETHON_CLIENT = None
        try:
            await client.disconnect()
        except Exception:
            pass


dp = Dispatcher()
dp.message.middleware(AntiFloodMiddleware(rate_limit=0.65, burst_limit=8, ban_seconds=15.0))
dp.callback_query.middleware(AntiFloodMiddleware(rate_limit=0.45, burst_limit=10, ban_seconds=15.0))


# ======================== ОТСЛЕЖИВАНИЕ ДОБАВЛЕНИЯ БОТА В VIP-КАНАЛ ========================

@dp.my_chat_member()
async def on_bot_chat_member_update(event: ChatMemberUpdated, bot: Bot) -> None:
    chat = event.chat
    if str(chat.type) != "channel":
        return

    new_status = str(getattr(event.new_chat_member, "status", ""))
    if new_status in {"administrator", "creator"}:
        current_vip = get_vip_channel_id()
        if not current_vip:
            db.set_vip_channel_id(chat.id)
            await notify_admins(
                bot,
                f"✅ <b>Бот назначен админом в VIP-канале</b>\n"
                f"Канал: <b>{chat.title or 'Без названия'}</b>\n"
                f"ID: <code>{chat.id}</code>\n"
                f"Канал автоматически привязан для проверки подписки.",
            )
    elif new_status in {"left", "kicked"} and get_vip_channel_id() == chat.id:
        await notify_admins(
            bot,
            f"⚠️ <b>Внимание!</b> Бота удалили из VIP-канала <code>{chat.id}</code> — проверка подписки не сможет работать, пока бота не вернут.",
        )


@dp.message(Command("set_vip_channel"))
async def cmd_set_vip_channel(message: Message, command: CommandObject) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    args = (command.args or "").strip().split()
    if not args:
        cur_id = get_vip_channel_id()
        cur_url = db.get_vip_channel_url(ENV_VIP_CHANNEL_URL) or "не задана"
        await message.answer(
            f"🔐 <b>Настройки VIP-канала</b>\n"
            f"ID канала: <code>{cur_id or 'не задан'}</code>\n"
            f"Ссылка: <code>{cur_url}</code>\n\n"
            f"Задать вручную: <code>/set_vip_channel -1001234567890 https://t.me/+ссылка</code>\n"
            f"Или просто перешлите сюда любой пост из VIP-канала.",
            parse_mode="HTML",
        )
        return

    raw_id = args[0]
    try:
        ch_id = int(raw_id)
    except ValueError:
        await message.answer("ID канала должен быть числом (например: <code>-1001234567890</code>).", parse_mode="HTML")
        return

    db.set_vip_channel_id(ch_id)
    if len(args) > 1:
        db.set_vip_channel_url(args[1])

    await message.answer(
        f"✅ VIP-канал обновлён: <code>{ch_id}</code>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.forward_from_chat)
async def on_admin_forwarded_channel_post(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    fchat = message.forward_from_chat
    if fchat and str(fchat.type) == "channel":
        db.set_vip_channel_id(fchat.id)
        if getattr(fchat, "username", None):
            db.set_vip_channel_url(f"https://t.me/{fchat.username}")
        await message.answer(
            f"✅ VIP-канал привязан по пересланному посту:\n"
            f"Название: <b>{fchat.title or '—'}</b>\n"
            f"ID: <code>{fchat.id}</code>",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )


@dp.callback_query(F.data.startswith("vip_check:"))
async def cb_vip_recheck(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if not user or not callback.data:
        return
    start_arg = callback.data.split(":", maxsplit=1)[1].strip().lstrip("#")
    if not await is_user_in_vip_channel(bot=bot, user_id=user.id):
        await safe_callback_answer(callback, "Вы ещё не вступили в VIP-канал.", show_alert=True)
        return

    await safe_callback_answer(callback, "Доступ подтверждён!")
    await delete_previous_system_message(bot, user.id)

    profile = (
        db.get_profile_by_id(int(start_arg))
        if start_arg.isdigit()
        else db.get_adjacent_profile(current_id=None, direction="next")
    )
    await send_or_edit_profile(
        callback,
        bot=bot,
        user_id=user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== УНИВЕРСАЛЬНАЯ ОТМЕНА ========================

@dp.message(F.text == "❌ Отмена")
@dp.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user:
        return
    await state.clear()
    if db.is_any_admin(message.from_user.id):
        await message.answer("Действие отменено.", reply_markup=get_main_reply_keyboard(message.from_user.id))
        return

    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return
    last_pid = db.get_last_viewed_profile_id(message.from_user.id)
    profile = db.get_profile_by_id(last_pid) if last_pid else db.get_adjacent_profile(None, "next")
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== СТАРТ И НАВИГАЦИЯ КАТАЛОГА ========================

@dp.message(Command("start"))
async def cmd_start(message: Message, command: CommandObject, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    user = message.from_user
    if not user:
        return

    await delete_user_message_silently(message)

    is_new = db.upsert_user(user_id=user.id, username=user.username, first_name=user.first_name)
    if is_new and not db.is_any_admin(user.id):
        nick = f"@{user.username}" if user.username else "без юзернейма"
        full_name = user.full_name or "—"
        prepaid_tag = " (✅ уже в базе VIP)" if db.has_any_paid_access(user.id) else ""
        quick_kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{user.id}"),
                    InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{user.id}"),
                ],
                [
                    InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user.id}"),
                ],
            ]
        )
        await notify_admins(
            bot,
            f"🆕 <b>Новый пользователь в боте{prepaid_tag}</b>\n"
            f"ID: <code>{user.id}</code>\n"
            f"Имя: {full_name}\n"
            f"Ник: {nick}",
            exclude_user_id=user.id,
            reply_markup=quick_kb,
        )

    args = (command.args or "").strip().lstrip("#")

    if not await ensure_vip_access_or_deny(message, bot=bot, start_arg=args):
        return

    if db.is_any_admin(user.id):
        await bot.send_message(
            chat_id=message.chat.id,
            text="Панель администратора активна:",
            reply_markup=get_main_reply_keyboard(user.id),
        )

    if args.isdigit():
        profile = db.get_profile_by_id(int(args))
        await send_or_edit_profile(
            message,
            bot=bot,
            user_id=user.id,
            profile=profile,
            edit_existing=False,
            replace_previous=True,
        )
        return

    first_profile = db.get_adjacent_profile(current_id=None, direction="next")
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=user.id,
        profile=first_profile,
        edit_existing=False,
        replace_previous=True,
    )


@dp.message(F.text == "📋 Каталог")
async def btn_catalog(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    if not message.from_user:
        return
    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return

    first_profile = db.get_adjacent_profile(current_id=None, direction="next")
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=first_profile,
        edit_existing=False,
        replace_previous=True,
    )


@dp.callback_query(F.data.startswith("nav:"))
async def cb_navigate(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not callback.data:
        return
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return

    parts = callback.data.split(":")
    if len(parts) != 3:
        await safe_callback_answer(callback)
        return
    _, direction, current_id_str = parts
    current_id = int(current_id_str) if current_id_str.isdigit() else None
    next_profile = db.get_adjacent_profile(current_id=current_id, direction=direction)

    if not next_profile:
        await safe_callback_answer(callback, "Анкет пока нет", show_alert=False)
        return

    await send_or_edit_profile(
        callback,
        bot=bot,
        user_id=callback.from_user.id,
        profile=next_profile,
        edit_existing=True,
    )


# ======================== ПОИСК ПО НОМЕРУ ========================

@dp.message(F.text == "🔎 Поиск по номеру")
@dp.callback_query(F.data == "search:prompt")
async def start_search_prompt(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    if not event.from_user:
        return
    if isinstance(event, Message):
        await delete_user_message_silently(event)
    else:
        await safe_callback_answer(event)
    if not await ensure_vip_access_or_deny(event, bot=bot):
        return

    await state.set_state(SearchByNumberFSM.number)
    await send_single_system_message(
        bot=bot,
        user_id=event.from_user.id,
        text="🔎 Введите номер анкеты из канала:",
        reply_markup=get_cancel_keyboard(),
        protect_content=True,
    )


@dp.message(SearchByNumberFSM.number)
async def fsm_search_number(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user:
        return
    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        await state.clear()
        return

    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await send_single_system_message(
            bot=bot,
            user_id=message.from_user.id,
            text="Номер должен быть целым числом. Введите номер или нажмите «❌ Отмена».",
            reply_markup=get_cancel_keyboard(),
            protect_content=True,
        )
        return

    await state.clear()
    profile = db.get_profile_by_id(int(raw))
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


@dp.message(Command("id"))
async def cmd_profile_by_id(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user:
        return
    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return

    args = (command.args or "").strip().lstrip("#")
    if not args.isdigit():
        await send_single_system_message(
            bot=bot,
            user_id=message.from_user.id,
            text="Укажите номер анкеты: <code>/id 12</code>",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
            protect_content=True,
        )
        return
    profile = db.get_profile_by_id(int(args))
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== ПОКУПКА КОНТАКТА, ЧЕК ОПЛАТЫ И ПОЛНЫЙ ДОСТУП ========================

def _build_admin_payment_review_keyboard(user_id: int, last_pid: Optional[int]) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="✅ Выдать полный доступ", callback_data=f"adm_grant:{user_id}")],
    ]
    if last_pid:
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{last_pid}",
                callback_data=f"adm_contact_one:{user_id}:{last_pid}",
            )
        ])
    rows.append([
        InlineKeyboardButton(text="🗑 Удалить карту у клиента", callback_data=f"adm_del_card:{user_id}"),
        InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user_id}"),
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def _forward_receipt_to_admins(message: Message, bot: Bot) -> bool:
    user = message.from_user
    if not user:
        return False

    db.upsert_user(user.id, user.username, user.first_name)
    nick = f"@{user.username}" if user.username else "без юзернейма"
    last_pid = db.get_last_viewed_profile_id(user.id)
    review_kb = _build_admin_payment_review_keyboard(user.id, last_pid)
    caption_user = (message.caption or "").strip()
    extra_caption = f"\nКомментарий: {html.escape(caption_user)}" if caption_user else ""

    header = (
        f"🧾 <b>Чек / подтверждение оплаты от клиента</b>\n"
        f"ID: <code>{user.id}</code> ({nick})\n"
        f"Открытая анкета: <b>#{last_pid or '—'}</b>{extra_caption}"
    )

    if message.photo:
        file_id = message.photo[-1].file_id
        for admin_id in get_notified_admin_ids():
            try:
                await bot.send_photo(
                    chat_id=admin_id,
                    photo=file_id,
                    caption=header,
                    parse_mode="HTML",
                    reply_markup=review_kb,
                )
            except Exception:
                continue
        return True

    if message.document:
        file_id = message.document.file_id
        for admin_id in get_notified_admin_ids():
            try:
                await bot.send_document(
                    chat_id=admin_id,
                    document=file_id,
                    caption=header,
                    parse_mode="HTML",
                    reply_markup=review_kb,
                )
            except Exception:
                continue
        return True

    return False


@dp.message(F.text == "⭐️ Купить полный доступ")
@dp.callback_query(F.data.startswith("buy_contact:"))
async def user_request_contact_purchase(event: Message | CallbackQuery, bot: Bot) -> None:
    user = event.from_user
    if not user:
        return
    if isinstance(event, Message):
        await delete_user_message_silently(event)
    if not await ensure_vip_access_or_deny(event, bot=bot):
        return

    db.upsert_user(user.id, user.username, user.first_name)

    mode = "full"
    profile_id: Optional[int] = None
    if isinstance(event, CallbackQuery) and event.data:
        parts = event.data.split(":")
        if len(parts) >= 2:
            mode = parts[1]
        if len(parts) == 3 and parts[2].isdigit():
            profile_id = int(parts[2])

    if mode == "one" and profile_id and db.can_view_contact(user.id, profile_id):
        msg = f"Контакт анкеты #{profile_id} у вас уже открыт!"
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, msg, show_alert=True)
        else:
            await send_single_system_message(bot, user.id, msg, reply_markup=get_main_reply_keyboard(user.id))
        return

    if mode == "full" and db.has_full_access(user.id):
        msg = "Полный доступ ко всем анкетам у вас уже открыт!"
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, msg, show_alert=True)
        else:
            await send_single_system_message(bot, user.id, msg, reply_markup=get_main_reply_keyboard(user.id))
        return

    if isinstance(event, CallbackQuery):
        await safe_callback_answer(event, "Заявка отправлена")

    nick = f"@{user.username}" if user.username else "без юзернейма"
    full_name = user.full_name or "—"

    if mode == "one" and profile_id:
        prof = db.get_profile_by_id(profile_id)
        prof_desc = f"<b>#{profile_id} ({prof['name']}, {prof['city']})</b>" if prof else f"<b>#{profile_id}</b>"
        title = f"🔓 <b>Запрос на покупку КОНТАКТА анкеты {prof_desc}</b>"
    else:
        title = "⭐️ <b>Запрос на покупку ПОЛНОГО ДОСТУПА ко всем анкетам</b>"

    rows = [
        [InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{user.id}")],
    ]
    if profile_id:
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{profile_id}",
                callback_data=f"adm_contact_one:{user.id}:{profile_id}",
            )
        ])
    rows.append([
        InlineKeyboardButton(text="✅ Выдать полный доступ", callback_data=f"adm_grant:{user.id}"),
        InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user.id}"),
    ])

    await notify_admins(
        bot,
        f"{title}\n"
        f"ID: <code>{user.id}</code>\n"
        f"Имя: {full_name}\n"
        f"Ник: {nick}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )

    reply_text = (
        "⏳ <b>Заявка отправлена администратору!</b>\n"
        "Ожидайте реквизиты для оплаты. После одобрения контакты откроются автоматически."
    )
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text=reply_text,
        reply_markup=get_main_reply_keyboard(user.id),
        protect_content=True,
    )


@dp.callback_query(F.data == "send_receipt:start")
async def cb_start_send_receipt(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = callback.from_user
    if not user:
        return
    await safe_callback_answer(callback)
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return

    await state.set_state(PaymentReceiptFSM.waiting_receipt)
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="🧾 Отправьте <b>скриншот или PDF-файл чека</b> об оплате в этот чат:",
        reply_markup=get_cancel_keyboard(),
        protect_content=True,
    )


@dp.message(PaymentReceiptFSM.waiting_receipt)
async def fsm_receive_payment_receipt(message: Message, state: FSMContext, bot: Bot) -> None:
    user = message.from_user
    if not user:
        await state.clear()
        return

    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        await state.clear()
        return

    if not message.photo and not message.document:
        await send_single_system_message(
            bot=bot,
            user_id=user.id,
            text="⚠️ Пожалуйста, прикрепите <b>фото (скриншот)</b> или <b>файл чека (PDF)</b>. Или нажмите «❌ Отмена».",
            reply_markup=get_cancel_keyboard(),
            protect_content=True,
        )
        return

    await state.clear()
    await _forward_receipt_to_admins(message=message, bot=bot)
    await delete_payment_message_for_user(bot=bot, user_id=user.id)
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="✅ <b>Чек отправлен администратору на проверку!</b>\nКак только оплата подтвердится, контакты откроются автоматически.",
        reply_markup=get_main_reply_keyboard(user.id),
        protect_content=True,
    )


@dp.callback_query(F.data == "pay_done_notify")
async def user_paid_notify(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if not user:
        return
    await safe_callback_answer(callback, "Уведомление отправлено")
    nick = f"@{user.username}" if user.username else "без юзернейма"
    last_pid = db.get_last_viewed_profile_id(user.id)
    review_kb = _build_admin_payment_review_keyboard(user.id, last_pid)

    await notify_admins(
        bot,
        f"💸 <b>Пользователь нажал «Я оплатил»</b>\n"
        f"ID: <code>{user.id}</code> ({nick})\n"
        f"Последняя открытая анкета: <b>#{last_pid or '—'}</b>\n"
        f"Проверьте поступление и откройте доступ:",
        reply_markup=review_kb,
    )
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="⏳ <b>Уведомление об оплате передано администратору.</b>\nПри желании можете также прикрепить скриншот чека прямо в этот чат.",
        reply_markup=get_main_reply_keyboard(user.id),
        protect_content=True,
    )


# ======================== СВЯЗЬ С АДМИНОМ ========================

@dp.message(F.text.in_({"✉️ Написать админу", "✉️ Написать администратору"}))
@dp.callback_query(F.data.startswith("msg_admin:"))
async def start_msg_admin(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = event.from_user
    if not user:
        return
    if isinstance(event, Message):
        await delete_user_message_silently(event)
    else:
        await safe_callback_answer(event)
    if not await ensure_vip_access_or_deny(event, bot=bot):
        return

    profile_id: Optional[int] = None
    if isinstance(event, CallbackQuery) and event.data:
        parts = event.data.split(":")
        if len(parts) == 3 and parts[1] == "profile" and parts[2].isdigit():
            profile_id = int(parts[2])

    await state.set_state(MessageToAdminFSM.text)
    await state.update_data(profile_id=profile_id)

    prompt = (
        f"✉️ Напишите сообщение администратору по анкете <b>#{profile_id}</b>:"
        if profile_id
        else "✉️ Напишите сообщение для администратора:"
    )

    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text=prompt,
        reply_markup=get_cancel_keyboard(),
        protect_content=True,
    )


@dp.message(MessageToAdminFSM.text)
async def fsm_msg_admin_send(message: Message, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    if not message.from_user:
        await state.clear()
        return

    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        await state.clear()
        return

    db.upsert_user(message.from_user.id, message.from_user.username, message.from_user.first_name)
    nick = f"@{message.from_user.username}" if message.from_user.username else "без юзернейма"
    profile_id = data.get("profile_id") or db.get_last_viewed_profile_id(message.from_user.id)
    context_line = f"📋 Анкета: <b>#{profile_id}</b>\n" if profile_id else ""

    rows = [
        [
            InlineKeyboardButton(
                text="💬 Ответить",
                callback_data=f"adm_reply:{message.from_user.id}:{profile_id or 0}",
            ),
            InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{message.from_user.id}"),
        ]
    ]
    if profile_id:
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{profile_id}",
                callback_data=f"adm_contact_one:{message.from_user.id}:{profile_id}",
            ),
            InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{message.from_user.id}"),
        ])

    reply_kb = InlineKeyboardMarkup(inline_keyboard=rows)

    if message.photo or message.document:
        await state.clear()
        await _forward_receipt_to_admins(message=message, bot=bot)
    elif message.text:
        await state.clear()
        await notify_admins(
            bot,
            f"✉️ <b>Сообщение от пользователя</b>\n"
            f"{context_line}"
            f"От: <code>{message.from_user.id}</code> ({nick})\n"
            f"Текст: {html.escape(message.text)}",
            reply_markup=reply_kb,
        )
    else:
        await send_single_system_message(
            bot=bot,
            user_id=message.from_user.id,
            text="Отправьте текстовое сообщение, скриншот или PDF-чек.",
            reply_markup=get_cancel_keyboard(),
            protect_content=True,
        )
        return

    await send_single_system_message(
        bot=bot,
        user_id=message.from_user.id,
        text="✅ Передано администратору. Ответ придёт прямо в этот бот.",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
        protect_content=True,
    )


@dp.callback_query(F.data.startswith("adm_reply:"))
async def cb_admin_reply_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    parts = callback.data.split(":")
    target_id_str = parts[1]
    prof_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
    if not target_id_str.isdigit():
        return

    await state.set_state(AdminReplyFSM.text)
    await state.update_data(target_user_id=int(target_id_str), profile_id=prof_id)
    if callback.message:
        await callback.message.answer(
            f"Введите текст ответа для пользователя <code>{target_id_str}</code>:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(AdminReplyFSM.text)
async def fsm_admin_reply_send(message: Message, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    await state.clear()
    if not message.from_user or not db.is_any_admin(message.from_user.id) or not message.text:
        return
    target_id = int(data["target_user_id"])
    prof_id = int(data.get("profile_id") or 0)

    header = f"💬 <b>Ответ администратора (Анкета #{prof_id}):</b>\n" if prof_id else "💬 <b>Ответ администратора:</b>\n"

    try:
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text=f"{header}{html.escape(message.text)}",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )
        await message.answer(
            f"✅ Ответ отправлен пользователю <code>{target_id}</code>.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
    except Exception as exc:
        await message.answer(
            f"Не удалось отправить сообщение: {exc}",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )


@dp.message(Command("reply"))
async def cmd_admin_reply(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    args = (command.args or "").strip().split(maxsplit=1)
    if len(args) < 2 or not args[0].isdigit():
        await message.answer("Формат: <code>/reply user_id текст ответа</code>", parse_mode="HTML")
        return
    target_id = int(args[0])
    reply_text = html.escape(args[1])
    try:
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text=f"💬 <b>Ответ администратора:</b>\n{reply_text}",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )
        await message.answer(f"✅ Ответ отправлен пользователю <code>{target_id}</code>.", parse_mode="HTML")
    except Exception as exc:
        await message.answer(f"Не удалось отправить сообщение: {exc}")


# ======================== АДМИНКА: КАРТЫ, ПРЕДЗАГРУЗКА КЛИЕНТОВ И ДОСТУПЫ ========================

@dp.message(F.text == "⚙️ Шаблон карты")
async def btn_card_template_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    current = db.get_saved_card_template() or "не задан"
    await state.set_state(CardTemplateFSM.text)
    await message.answer(
        f"Текущий шаблон карты:\n<blockquote>{html.escape(current)}</blockquote>\n\n"
        f"Введите новый текст реквизитов (номер карты, банк, сумма — номер карты автоматически оформится для копирования):",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(CardTemplateFSM.text)
async def fsm_card_template_save(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    text = (message.text or "").strip()
    if not text:
        await message.answer("Текст реквизитов не может быть пустым.")
        return
    await state.clear()
    db.set_saved_card_template(text)
    await message.answer(
        "✅ Шаблон реквизитов карты сохранён.",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "💳 Отправить карту")
async def btn_send_card_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(SendCardFSM.user_id)
    await message.answer("Введите числовой Telegram ID пользователя, которому отправить карту:", reply_markup=get_cancel_keyboard())


@dp.message(SendCardFSM.user_id)
async def fsm_send_card_user_id(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    if not raw.isdigit():
        await message.answer("ID должен состоять только из цифр. Повторите ввод или нажмите «❌ Отмена».")
        return
    await state.update_data(target_user_id=int(raw))
    await state.set_state(SendCardFSM.card_text)
    await message.answer(
        f"Введите номер карты / сумму для пользователя <code>{raw}</code> (или нажмите кнопку сохранённой карты):",
        parse_mode="HTML",
        reply_markup=get_card_input_keyboard(),
    )


@dp.callback_query(F.data.startswith("adm_card:"))
async def cb_admin_send_card_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Нет активных прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    uid_str = callback.data.split(":", maxsplit=1)[1]
    if not uid_str.isdigit():
        return
    await state.set_state(SendCardFSM.card_text)
    await state.update_data(target_user_id=int(uid_str))
    if callback.message:
        await callback.message.answer(
            f"Введите реквизиты карты / сумму для пользователя <code>{uid_str}</code> (или выберите сохранённую карту):",
            parse_mode="HTML",
            reply_markup=get_card_input_keyboard(),
        )


@dp.message(SendCardFSM.card_text)
async def fsm_send_card_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return

    raw = (message.text or "").strip()
    if raw == "📋 Отправить сохранённую карту":
        saved = db.get_saved_card_template()
        if not saved:
            await message.answer("Сохранённый шаблон карты не найден. Введите текст реквизитов вручную.")
            return
        card_text = saved
    else:
        if not raw:
            await message.answer("Введите текст реквизитов или нажмите «❌ Отмена».")
            return
        card_text = raw

    data = await state.get_data()
    target_uid = int(data["target_user_id"])
    await state.clear()

    try:
        msg_id = await send_card_to_user(bot=bot, user_id=target_uid, card_text=card_text)
        manage_kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(text="✅ Полный доступ + удалить карту", callback_data=f"adm_grant:{target_uid}"),
                ],
                [
                    InlineKeyboardButton(text="🗑 Удалить сообщение с картой", callback_data=f"adm_del_card:{target_uid}"),
                ],
            ]
        )
        await message.answer(
            f"✅ Реквизиты отправлены пользователю <code>{target_uid}</code> (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        await message.answer(
            f"Управление оплатой для <code>{target_uid}</code>:",
            parse_mode="HTML",
            reply_markup=manage_kb,
        )
    except Exception as exc:
        await message.answer(
            f"Не удалось отправить карту пользователю <code>{target_uid}</code>: {exc}",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )


@dp.callback_query(F.data.startswith("adm_del_card:"))
async def cb_admin_delete_card(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    uid_str = callback.data.split(":", maxsplit=1)[1]
    if not uid_str.isdigit():
        return
    uid = int(uid_str)
    deleted = await delete_payment_message_for_user(bot=bot, user_id=uid)
    if deleted:
        await safe_callback_answer(callback, "Сообщение с картой удалено", show_alert=True)
        if callback.message:
            await callback.message.answer(f"🗑 Сообщение с картой удалено из чата пользователя <code>{uid}</code>.", parse_mode="HTML")
    else:
        await safe_callback_answer(callback, "Не удалось удалить (уже удалено или истекло 48ч)", show_alert=True)


async def _grant_full_and_cleanup_card(bot: Bot, uid: int) -> tuple[bool, bool]:
    db.set_full_access(uid, True)
    _, card_deleted = await clear_user_ephemeral_messages(
        bot=bot,
        user_id=uid,
        clear_system=True,
        clear_payment=True,
        clear_catalog=False,
    )
    window_updated = await refresh_user_active_profile_window(bot=bot, user_id=uid)
    return card_deleted, window_updated


async def _grant_single_and_cleanup_card(bot: Bot, uid: int, profile_id: int) -> tuple[bool, bool]:
    db.grant_single_profile_contact(uid, profile_id)
    _, card_deleted = await clear_user_ephemeral_messages(
        bot=bot,
        user_id=uid,
        clear_system=True,
        clear_payment=True,
        clear_catalog=False,
    )
    window_updated = await refresh_user_active_profile_window(
        bot=bot,
        user_id=uid,
        priority_profile_id=profile_id,
    )
    return card_deleted, window_updated


# --- Предварительное добавление уже купивших клиентов ---

async def _process_prepaid_tokens(bot: Bot, tokens: list[str]) -> list[str]:
    report_lines: list[str] = []
    for tok in tokens:
        uid, uname, fname = await resolve_user_identifier(bot=bot, raw_token=tok)
        if uid:
            db.register_prepaid_user(
                user_id=uid,
                username=uname,
                first_name=fname,
                full_access=True,
            )
            await _grant_full_and_cleanup_card(bot=bot, uid=uid)
            label = f"<code>{uid}</code>" + (f" (@{uname})" if uname else "")
            report_lines.append(f"✅ {label} — добавлен и открыт полный доступ")
        elif uname:
            db.add_pending_vip_username(username=uname, full_access=True)
            report_lines.append(f"🕒 <code>@{uname}</code> — внесён в VIP-список (полный доступ активируется при первом входе)")
        else:
            report_lines.append(f"⚠️ <code>{html.escape(tok)}</code> — не распознан (нужен ID или @username)")
    return report_lines


@dp.message(F.text == "➕ Добавить клиента")
@dp.message(Command("add_vip"))
async def btn_add_prepaid_client_start(
    message: Message,
    command: Optional[CommandObject] = None,
    state: Optional[FSMContext] = None,
    bot: Optional[Bot] = None,
) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return

    if command and command.args and bot:
        tokens = [t.strip() for t in re.split(r"[\s,;]+", command.args) if t.strip()]
        lines = await _process_prepaid_tokens(bot=bot, tokens=tokens)
        await message.answer(
            "\n".join(lines),
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    if state:
        await state.set_state(AccessManageFSM.add_prepaid_client)
    pending = db.get_pending_vip_list()
    pending_note = f"\n\n<i>Сейчас в листе ожидания по @username: {len(pending)} чел.</i>" if pending else ""
    await message.answer(
        "➕ <b>Добавление клиента, который уже купил продукт</b>\n\n"
        "Отправьте любым удобным способом:\n"
        "• Числовой <b>Telegram ID</b> (например: <code>123456789</code>)\n"
        "• <b>@username</b> или ссылку <code>https://t.me/username</code>\n"
        "• <b>Перешлите сюда любое сообщение</b> от клиента\n"
        "• Или вставьте сразу <b>список ID / @username</b> (по одному на строку) — бот добавит всех разом."
        f"{pending_note}",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.add_prepaid_client)
async def fsm_add_prepaid_client_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return

    if message.forward_from:
        f_user = message.forward_from
        await state.clear()
        db.register_prepaid_user(
            user_id=f_user.id,
            username=f_user.username,
            first_name=f_user.first_name,
            full_access=True,
        )
        await _grant_full_and_cleanup_card(bot=bot, uid=f_user.id)
        nick = f" (@{f_user.username})" if f_user.username else ""
        await message.answer(
            f"✅ Клиент <code>{f_user.id}</code>{nick} добавлен по пересланному сообщению — полный доступ открыт.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    if message.forward_sender_name:
        await message.answer(
            f"⚠️ У пользователя <b>{html.escape(message.forward_sender_name)}</b> скрыта пересылка аккаунта настройками приватности.\n"
            f"Введите его числовой ID или <code>@username</code> вручную (или нажмите «❌ Отмена»).",
            parse_mode="HTML",
        )
        return

    raw_text = (message.text or "").strip()
    if not raw_text:
        await message.answer("Отправьте ID, @username, список клиентов или перешлите сообщение от клиента.")
        return

    tokens = [t.strip() for t in re.split(r"[\s,;]+", raw_text) if t.strip()]
    if not tokens:
        await message.answer("Не найдено ни одного ID или @username. Повторите ввод.")
        return

    await state.clear()
    lines = await _process_prepaid_tokens(bot=bot, tokens=tokens)
    await message.answer(
        "\n".join(lines),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.callback_query(F.data.startswith("adm_grant:"))
async def cb_quick_grant_full(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Нет активных прав", show_alert=True)
        return
    uid_str = callback.data.split(":", maxsplit=1)[1]
    if not uid_str.isdigit():
        return
    uid = int(uid_str)
    await safe_callback_answer(callback, f"Выдаём доступ: {uid}...")
    card_deleted, window_updated = await _grant_full_and_cleanup_card(bot=bot, uid=uid)
    extra = []
    if card_deleted:
        extra.append("карта удалена")
    if window_updated:
        extra.append("контакты открыты в окне анкеты")
    suffix = f" ({', '.join(extra)})" if extra else ""
    if callback.message:
        await callback.message.answer(f"⭐️ Полный доступ выдан пользователю <code>{uid}</code>{suffix}.", parse_mode="HTML")


@dp.callback_query(F.data.startswith("adm_contact_one:"))
async def cb_quick_grant_contact_one(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Нет активных прав", show_alert=True)
        return
    parts = callback.data.split(":")
    if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
        return
    uid = int(parts[1])
    pid = int(parts[2])
    await safe_callback_answer(callback, f"Открываем контакт #{pid}...")
    card_deleted, window_updated = await _grant_single_and_cleanup_card(bot=bot, uid=uid, profile_id=pid)
    extra = []
    if card_deleted:
        extra.append("карта удалена")
    if window_updated:
        extra.append("кнопка «Написать девушке» открыта")
    suffix = f" ({', '.join(extra)})" if extra else ""
    if callback.message:
        await callback.message.answer(
            f"🔓 Контакт анкеты <b>#{pid}</b> открыт пользователю <code>{uid}</code>{suffix}.",
            parse_mode="HTML",
        )


@dp.message(F.text == "✅ Выдать полный доступ")
async def btn_grant_full_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(AccessManageFSM.grant_full_user_id)
    await message.answer(
        "Введите числовой Telegram ID или <code>@username</code> пользователя (или перешлите его сообщение):",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.grant_full_user_id)
async def fsm_grant_full_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return

    if message.forward_from:
        uid = message.forward_from.id
        await state.clear()
        db.register_prepaid_user(
            user_id=uid,
            username=message.forward_from.username,
            first_name=message.forward_from.first_name,
            full_access=True,
        )
        card_deleted, window_updated = await _grant_full_and_cleanup_card(bot=bot, uid=uid)
        extra = " (карта и системные сообщения очищены, контакты открыты)" if (card_deleted or window_updated) else ""
        await message.answer(
            f"⭐️ Полный доступ выдан пользователю <code>{uid}</code>{extra}.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    raw = (message.text or "").strip()
    if not raw:
        await message.answer("Введите ID, @username или перешлите сообщение пользователя.")
        return

    await state.clear()
    lines = await _process_prepaid_tokens(bot=bot, tokens=[raw])
    await message.answer(
        "\n".join(lines),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "⛔ Снять полный доступ")
async def btn_revoke_full_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(AccessManageFSM.revoke_full_user_id)
    await message.answer("Введите числовой Telegram ID или <code>@username</code> пользователя для снятия полного доступа:", parse_mode="HTML", reply_markup=get_cancel_keyboard())


@dp.message(AccessManageFSM.revoke_full_user_id)
async def fsm_revoke_full_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    uid, uname, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not uid:
        await message.answer("Пользователь не найден по ID / @username. Введите числовой ID.")
        return
    await state.clear()
    db.set_full_access(uid, False)
    await refresh_user_active_profile_window(bot=bot, user_id=uid)
    label = f"<code>{uid}</code>" + (f" (@{uname})" if uname else "")
    await message.answer(
        f"⛔ Полный доступ снят с пользователя {label}.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "🔓 Открыть 1 анкету")
async def btn_grant_single_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(AccessManageFSM.grant_single)
    await message.answer(
        "Введите через пробел <code>ID_или_@username номер_анкеты</code>\n"
        "Например: <code>123456789 42</code> или <code>@client_nick 42</code>",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.grant_single)
async def fsm_grant_single_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    parts = (message.text or "").strip().split()
    if len(parts) != 2 or not parts[1].lstrip("#").isdigit():
        await message.answer("Формат: <code>123456789 42</code> или <code>@username 42</code>", parse_mode="HTML")
        return

    pid = int(parts[1].lstrip("#"))
    uid, uname, fname = await resolve_user_identifier(bot=bot, raw_token=parts[0])
    await state.clear()

    if uid:
        db.register_prepaid_user(user_id=uid, username=uname, first_name=fname, full_access=False, profile_id=pid)
        card_deleted, window_updated = await _grant_single_and_cleanup_card(bot=bot, uid=uid, profile_id=pid)
        extra = " (карта и системные сообщения очищены, контакт открыт)" if (card_deleted or window_updated) else ""
        label = f"<code>{uid}</code>" + (f" (@{uname})" if uname else "")
        await message.answer(
            f"🔓 Контакт анкеты <b>#{pid}</b> открыт для {label}{extra}.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
    elif uname:
        db.add_pending_vip_username(username=uname, full_access=False, profile_id=pid)
        await message.answer(
            f"🕒 Контакт анкеты <b>#{pid}</b> привязан к <code>@{uname}</code> (откроется сразу при входе в бота).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
    else:
        await message.answer(
            "Не удалось распознать ID или @username.",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )


@dp.message(F.text == "🔒 Закрыть 1 анкету")
async def btn_revoke_single_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(AccessManageFSM.revoke_single)
    await message.answer(
        "Введите через пробел <code>ID_или_@username номер_анкеты</code>\nНапример: <code>123456789 42</code>",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.revoke_single)
async def fsm_revoke_single_finish(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    parts = (message.text or "").strip().split()
    if len(parts) != 2 or not parts[1].lstrip("#").isdigit():
        await message.answer("Формат: <code>123456789 42</code>", parse_mode="HTML")
        return
    uid, _, _ = await resolve_user_identifier(bot=bot, raw_token=parts[0])
    if not uid:
        await message.answer("Пользователь не найден. Введите числовой ID.")
        return
    pid = int(parts[1].lstrip("#"))
    await state.clear()
    db.revoke_single_profile_contact(uid, pid)
    await refresh_user_active_profile_window(bot=bot, user_id=uid, priority_profile_id=pid)
    await message.answer(
        f"🔒 Доступ к анкете <b>#{pid}</b> закрыт для <code>{uid}</code>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


# ======================== ПОЛЬЗОВАТЕЛИ, ИСТОРИЯ НИКОВ, СТАТУС, БЭКАП И СБРОС ========================

@dp.message(F.text == "👥 Пользователи")
@dp.message(Command("users"))
async def cmd_users(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    users = db.list_users(limit=30)
    pending = db.get_pending_vip_list()
    if not users and not pending:
        await message.answer("Пользователей пока нет.", reply_markup=get_main_reply_keyboard(message.from_user.id))
        return
    lines = ["<b>Последние пользователи (⭐️ полный / 🔓 точечных анкет):</b>"]
    for u in users:
        acc = "⭐️" if u["has_access"] else "🔒"
        nick = f"@{u['username']}" if u["username"] else (u["first_name"] or "—")
        lines.append(f"{acc} <code>{u['user_id']}</code> | {nick} | анкет: {u['single_cnt']} | просм: {u['views_count']}")
    if pending:
        lines.append("\n<b>🕒 Ожидают первого входа (предзагружены по @username):</b>")
        for p in pending[:15]:
            mode_txt = "⭐️ полный" if p["full_access"] else f"🔓 анкеты: {p['profile_ids']}"
            lines.append(f"• <code>@{p['username']}</code> — {mode_txt}")
    await message.answer("\n".join(lines), parse_mode="HTML", reply_markup=get_main_reply_keyboard(message.from_user.id))


@dp.message(F.text == "🕵️‍♂️ История ников")
async def btn_user_history_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    await state.set_state(UserHistoryFSM.user_id)
    await message.answer("Введите числовой Telegram ID пользователя для проверки истории ников:", reply_markup=get_cancel_keyboard())


@dp.message(UserHistoryFSM.user_id)
async def fsm_user_history_show(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    if not raw.isdigit():
        await message.answer("Введите числовой ID пользователя.")
        return
    uid = int(raw)
    await state.clear()

    rows = db.get_username_history(uid)
    if not rows:
        await message.answer(
            f"По <code>{uid}</code> смен ника не зафиксировано.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    lines = [f"🕵️‍♂️ <b>История изменений для <code>{uid}</code>:</b>\n"]
    for r in rows:
        lines.append(
            f"• <i>{r['changed_at']}</i>\n"
            f"  Ник: @{r['old_username'] or '—'} → @{r['new_username'] or '—'}\n"
            f"  Имя: {r['old_name'] or '—'} → {r['new_name'] or '—'}"
        )
    await message.answer("\n".join(lines), parse_mode="HTML", reply_markup=get_main_reply_keyboard(message.from_user.id))


@dp.message(F.text == "📊 Статус")
async def btn_status(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    stats = db.get_stats()
    active_id = db.get_active_admin_id()
    vip_id = get_vip_channel_id()
    worker_status = "включён (при наличии сессии)" if (TG_API_ID_RAW.isdigit() and TG_API_HASH) else "выключен"
    await message.answer(
        f"📊 <b>Состояние системы</b>\n\n"
        f"Основной админ: <code>{PRIMARY_ADMIN_ID}</code>\n"
        f"Резервный админ: <code>{BACKUP_ADMIN_ID}</code>\n"
        f"Активный главный админ: <code>{active_id}</code>\n"
        f"VIP-канал (проверка входа): <code>{vip_id or 'НЕ ПРИВЯЗАН'}</code>\n"
        f"Воркер ников: <b>{worker_status}</b>\n\n"
        f"Анкет в каталоге: <b>{stats['profiles_total']}</b>\n"
        f"Пользователей всего: <b>{stats['users_total']}</b> (полный доступ: <b>{stats['users_full']}</b> | разовых контактов: <b>{stats['single_unlocks']}</b> | ждут входа: <b>{stats['pending_vip']}</b>)\n"
        f"Всего просмотров анкет: <b>{stats['views_total']}</b>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    await message.answer("Выберите аналитический срез:", reply_markup=build_stats_keyboard())


@dp.callback_query(F.data.startswith("stats:by_profile:"))
async def cb_stats_by_profile(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    off_str = callback.data.split(":", maxsplit=2)[2]
    offset = int(off_str) if off_str.isdigit() else 0
    limit = 20

    items, total = db.get_all_profiles_views_counts(limit=limit, offset=offset)
    if not items:
        if callback.message:
            await callback.message.answer("Анкет в каталоге пока нет.", reply_markup=build_stats_keyboard())
        return

    lines = [f"📊 <b>Просмотры по анкетам ({offset + 1}–{min(offset + len(items), total)} из {total}):</b>\n"]
    for p in items:
        lines.append(
            f"• <b>#{p['id']}</b> — {p['name']} ({p['city']}) | всего: <b>{p['total_views']}</b> (уник.: {p['unique_users']})"
        )

    nav_row: list[InlineKeyboardButton] = []
    if offset > 0:
        nav_row.append(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"stats:by_profile:{max(0, offset - limit)}"))
    if offset + limit < total:
        nav_row.append(InlineKeyboardButton(text="Далее ➡️", callback_data=f"stats:by_profile:{offset + limit}"))

    rows = [nav_row] if nav_row else []
    rows.append([InlineKeyboardButton(text="↩️ К меню статистики", callback_data="stats:menu")])

    if callback.message:
        await callback.message.answer(
            "\n".join(lines),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        )


@dp.callback_query(F.data == "stats:menu")
async def cb_stats_menu(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    if callback.message:
        await callback.message.answer("Выберите аналитический срез:", reply_markup=build_stats_keyboard())


@dp.callback_query(F.data == "stats:top")
async def cb_stats_top(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    top = db.get_top_profiles(limit=10)
    if not top:
        if callback.message:
            await callback.message.answer("Просмотров пока нет.", reply_markup=build_stats_keyboard())
        return
    lines = ["🔥 <b>Топ просматриваемых анкет:</b>"]
    for idx, p in enumerate(top, start=1):
        lines.append(
            f"{idx}. <b>#{p['id']}</b> — {p['name']} ({p['city']}) | просмотров: <b>{p['total_views']}</b> (юзеров: {p['unique_users']})"
        )
    if callback.message:
        await callback.message.answer("\n".join(lines), parse_mode="HTML", reply_markup=build_stats_keyboard())


@dp.callback_query(F.data == "stats:unviewed")
async def cb_stats_unviewed(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    items = db.get_unviewed_profiles(limit=25)
    if not items:
        if callback.message:
            await callback.message.answer("Все анкеты из каталога уже просмотрены хотя бы раз.", reply_markup=build_stats_keyboard())
        return
    lines = ["💤 <b>Анкеты без просмотров:</b>"]
    for p in items:
        lines.append(f"• <b>#{p['id']}</b> — {p['name']} ({p['city']})")
    if callback.message:
        await callback.message.answer("\n".join(lines), parse_mode="HTML", reply_markup=build_stats_keyboard())


@dp.callback_query(F.data == "stats:viewers")
async def cb_stats_viewers_prompt(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    await state.set_state(ProfileViewersFSM.profile_id)
    if callback.message:
        await callback.message.answer(
            "Введите номер анкеты, чтобы посмотреть кто её открывал:",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(ProfileViewersFSM.profile_id)
async def fsm_stats_viewers_show(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Введите номер анкеты числом или нажмите «❌ Отмена».")
        return
    await state.clear()
    pid = int(raw)
    summary = db.get_profile_views_summary(pid)
    viewers = db.get_profile_viewers(pid, limit=25)
    if not viewers:
        await message.answer(
            f"По анкете <b>#{pid}</b> просмотров пока нет (всего: <b>0</b>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return
    lines = [
        f"👁 <b>Анкета #{pid} — всего просмотров: {summary['total_views']}</b> (уникальных: {summary['unique_users']}):\n"
    ]
    for v in viewers:
        nick = f"@{v['username']}" if v.get("username") else (v.get("first_name") or "—")
        lines.append(f"• <code>{v['user_id']}</code> ({nick}) — <b>{v['cnt']}</b> раз")
    await message.answer(
        "\n".join(lines),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.callback_query(F.data == "stats:activity")
async def cb_stats_activity(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    r1 = db.get_activity_report(days=1)
    r7 = db.get_activity_report(days=7)

    lines = [
        "📅 <b>Отчёт по активности пользователей</b>\n",
        f"<b>За 24 часа:</b> активных: <b>{r1['active_users']}</b> | просмотров: <b>{r1['views_period']}</b> | новых: <b>{r1['new_users']}</b>",
        f"<b>За 7 дней:</b> активных: <b>{r7['active_users']}</b> | просмотров: <b>{r7['views_period']}</b> | новых: <b>{r7['new_users']}</b>",
    ]

    if r7["top_active"]:
        lines.append("\n<b>Топ активных за 7 дней:</b>")
        for u in r7["top_active"][:7]:
            nick = f"@{u['username']}" if u.get("username") else (u.get("first_name") or "—")
            lines.append(f"• <code>{u['user_id']}</code> ({nick}) — <b>{u['cnt']}</b> просмотров")

    if callback.message:
        await callback.message.answer("\n".join(lines), parse_mode="HTML", reply_markup=build_stats_keyboard())


@dp.message(F.text == "💾 Бэкап БД")
@dp.message(Command("backup"))
async def cmd_backup_now(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    path = await asyncio.to_thread(db.create_backup, BACKUP_DIR)
    await message.answer_document(
        document=FSInputFile(path),
        caption=f"💾 Снапшот базы создан: <code>{os.path.basename(path)}</code>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(Command("reset_db"))
async def cmd_reset_db_ask(message: Message) -> None:
    if not message.from_user or message.from_user.id != PRIMARY_ADMIN_ID:
        return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="💥 Да, снести всю базу", callback_data="reset_db:confirm"),
                InlineKeyboardButton(text="Отмена", callback_data="reset_db:cancel"),
            ]
        ]
    )
    await message.answer(
        "⚠️ <b>Внимание!</b> Будут безвозвратно удалены все анкеты, пользователи, выданные доступы, статистика просмотров и шаблон карты.\n\nПодтвердить очистку?",
        parse_mode="HTML",
        reply_markup=kb,
    )


@dp.callback_query(F.data == "reset_db:confirm")
async def cb_reset_db_confirm(callback: CallbackQuery) -> None:
    if not callback.from_user or callback.from_user.id != PRIMARY_ADMIN_ID:
        await safe_callback_answer(callback, "Доступно только главному админу", show_alert=True)
        return

    _WATERMARK_CACHE.clear()
    db.reset_all_data()
    await safe_callback_answer(callback, "База очищена", show_alert=True)
    if callback.message:
        await callback.message.edit_text(
            "💥 База данных полностью очищена (анкеты, пользователи, доступы и просмотры удалены).",
            parse_mode="HTML",
        )


@dp.callback_query(F.data == "reset_db:cancel")
async def cb_reset_db_cancel(callback: CallbackQuery) -> None:
    await safe_callback_answer(callback, "Отменено")
    if callback.message:
        try:
            await callback.message.delete()
        except Exception:
            pass


@dp.message(F.text == "🔄 Перехват прав")
@dp.message(Command("failover"))
async def cmd_failover(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    new_active = db.failover_to_backup()
    await message.answer(
        f"🔄 Главные права переведены на резервного админа: <code>{new_active}</code>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "🔙 Вернуть права")
@dp.message(Command("restore"))
async def cmd_restore(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    restored = db.restore_primary_admin()
    await message.answer(
        f"🔙 Главные права возвращены основному админу: <code>{restored}</code>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


# ======================== СПИСОК АНКЕТ И РАССЫЛКА ========================

async def _send_compact_profiles_page(target: Message | CallbackQuery, offset: int = 0, limit: int = 15) -> None:
    items, total = db.list_profiles_compact(limit=limit, offset=offset)
    if not items:
        text = "Анкет в каталоге пока нет."
        if isinstance(target, CallbackQuery):
            await safe_callback_answer(target, text, show_alert=True)
        elif target.from_user:
            await target.answer(text, reply_markup=get_main_reply_keyboard(target.from_user.id))
        return

    lines = [f"📑 <b>Список анкет ({offset + 1}–{min(offset + len(items), total)} из {total}):</b>\n"]
    action_rows: list[list[InlineKeyboardButton]] = []

    for p in items:
        lines.append(
            f"<b>#{p['id']}</b> — {p['name']} ({p['city']}) | <code>{p.get('tg_link') or '—'}</code> | просм: <b>{p['views_total']}</b>"
        )
        action_rows.append(
            [
                InlineKeyboardButton(text=f"✏️ #{p['id']}", callback_data=f"edit_open:{p['id']}"),
                InlineKeyboardButton(text=f"🗑 #{p['id']}", callback_data=f"del_ask:{p['id']}"),
            ]
        )

    nav_row: list[InlineKeyboardButton] = []
    if offset > 0:
        nav_row.append(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"plist:{max(0, offset - limit)}"))
    if offset + limit < total:
        nav_row.append(InlineKeyboardButton(text="Далее ➡️", callback_data=f"plist:{offset + limit}"))
    if nav_row:
        action_rows.append(nav_row)

    kb = InlineKeyboardMarkup(inline_keyboard=action_rows)
    if isinstance(target, CallbackQuery) and target.message:
        await safe_callback_answer(target)
        await target.message.answer("\n".join(lines), parse_mode="HTML", reply_markup=kb)
    elif isinstance(target, Message):
        await target.answer("\n".join(lines), parse_mode="HTML", reply_markup=kb)


@dp.message(F.text == "📑 Список анкет")
async def btn_profiles_list(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    await _send_compact_profiles_page(message, offset=0, limit=15)


@dp.callback_query(F.data.startswith("plist:"))
async def cb_profiles_list_page(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.is_any_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    off_str = callback.data.split(":", maxsplit=1)[1]
    offset = int(off_str) if off_str.isdigit() else 0
    await _send_compact_profiles_page(callback, offset=offset, limit=15)


@dp.message(F.text == "📣 Рассылка")
async def btn_broadcast_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав на рассылку. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(BroadcastFSM.audience)
    await message.answer("Кому отправляем объявление?", reply_markup=get_broadcast_audience_keyboard())


@dp.message(BroadcastFSM.audience, F.text.in_({"🟢 Только с доступом", "🌐 Всем пользователям"}))
async def fsm_broadcast_audience(message: Message, state: FSMContext) -> None:
    only_access = message.text == "🟢 Только с доступом"
    await state.update_data(only_access=only_access)
    await state.set_state(BroadcastFSM.text)
    await message.answer("Введите текст объявления для рассылки:", reply_markup=get_cancel_keyboard())


@dp.message(BroadcastFSM.audience)
async def fsm_broadcast_audience_invalid(message: Message) -> None:
    await message.answer("Выберите аудиторию кнопкой ниже или нажмите «❌ Отмена».", reply_markup=get_broadcast_audience_keyboard())


@dp.message(BroadcastFSM.text)
async def fsm_broadcast_preview(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    if not text:
        await message.answer("Текст объявления не может быть пустым.")
        return
    data = await state.get_data()
    only_access = bool(data.get("only_access", True))
    recipients = db.get_broadcast_recipients(only_with_access=only_access)
    await state.update_data(broadcast_text=text)
    await state.set_state(BroadcastFSM.confirm)

    aud_label = "только пользователям с доступом" if only_access else "всем пользователям"
    await message.answer(
        f"👀 <b>Предпросмотр рассылки</b>\n"
        f"Аудитория: <b>{aud_label}</b> (получателей: <b>{len(recipients)}</b>)\n\n"
        f"<blockquote>{html.escape(text)}</blockquote>",
        parse_mode="HTML",
        reply_markup=get_broadcast_confirm_keyboard(),
    )


@dp.message(BroadcastFSM.confirm, F.text == "🚀 Отправить рассылку")
async def fsm_broadcast_send(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    data = await state.get_data()
    await state.clear()

    only_access = bool(data.get("only_access", True))
    text = html.escape(str(data.get("broadcast_text") or ""))
    recipients = db.get_broadcast_recipients(only_with_access=only_access)

    sent_ok = 0
    sent_fail = 0
    for uid in recipients:
        try:
            res = await send_single_system_message(
                bot=bot,
                user_id=uid,
                text=f"📣 <b>Объявление:</b>\n\n{text}",
                reply_markup=get_main_reply_keyboard(uid),
                protect_content=True,
            )
            if res:
                sent_ok += 1
            else:
                sent_fail += 1
            await asyncio.sleep(0.05)
        except TelegramRetryAfter as e:
            await asyncio.sleep(float(e.retry_after) + 0.5)
        except Exception:
            sent_fail += 1

    await message.answer(
        f"✅ Рассылка завершена.\nДоставлено: <b>{sent_ok}</b> | Ошибок/блок: <b>{sent_fail}</b>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(BroadcastFSM.confirm)
async def fsm_broadcast_confirm_invalid(message: Message) -> None:
    await message.answer("Нажмите «🚀 Отправить рассылку» или «❌ Отмена».", reply_markup=get_broadcast_confirm_keyboard())


# ======================== ДОБАВЛЕНИЕ / РЕДАКТИРОВАНИЕ / УДАЛЕНИЕ АНКЕТ ========================

async def _begin_add_profile(message: Message, state: FSMContext) -> None:
    await state.set_state(AddProfileFSM.number)
    await message.answer(
        "Шаг 1/5. Введите <b>номер анкеты</b> (как в закрытом канале, например: <code>42</code>):",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(F.text == "➕ Добавить анкету")
@dp.message(Command("add_profile"))
async def cmd_add_profile(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав на добавление анкет. Сначала выполните «🔄 Перехват прав».")
        return
    await _begin_add_profile(message, state)


@dp.callback_query(F.data == "add_more:start")
async def cb_add_more_profile(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id):
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    if callback.message:
        await _begin_add_profile(callback.message, state)


@dp.message(AddProfileFSM.number)
async def fsm_add_number(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Введите целый номер анкеты (например: <code>42</code>):", parse_mode="HTML")
        return
    num = int(raw)
    await state.update_data(profile_id=num)
    await state.set_state(AddProfileFSM.photo)
    await message.answer(
        f"Номер <b>#{num}</b> принят.\nШаг 2/5. Отправьте фотографию анкеты:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AddProfileFSM.photo, F.photo)
async def fsm_add_photo(message: Message, state: FSMContext) -> None:
    file_id = message.photo[-1].file_id
    await state.update_data(photo_file_id=file_id)
    await state.set_state(AddProfileFSM.name)
    await message.answer("Шаг 3/5. Введите <b>Имя</b> девушки:", parse_mode="HTML", reply_markup=get_cancel_keyboard())


@dp.message(AddProfileFSM.photo)
async def fsm_add_photo_invalid(message: Message) -> None:
    await message.answer("Нужно отправить именно фото. Или нажмите «❌ Отмена».")


@dp.message(AddProfileFSM.name)
async def fsm_add_name(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    if not text:
        await message.answer("Имя не может быть пустым.")
        return
    await state.update_data(name=text)
    await state.set_state(AddProfileFSM.city)
    await message.answer("Шаг 4/5. Введите <b>Город</b>:", parse_mode="HTML", reply_markup=get_cancel_keyboard())


@dp.message(AddProfileFSM.city)
async def fsm_add_city(message: Message, state: FSMContext) -> None:
    city = (message.text or "").strip()
    if not city:
        await message.answer("Город не может быть пустым.")
        return
    await state.update_data(city=city)
    await state.set_state(AddProfileFSM.tg_link)
    await message.answer(
        "Шаг 5/5. Отправьте <b>Telegram девушки</b> (<code>@username</code> или ссылку <code>https://t.me/username</code>):",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AddProfileFSM.tg_link)
async def fsm_add_tg_link(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user:
        return
    raw_link = (message.text or "").strip()
    clean_link = normalize_tg_link(raw_link)
    if not clean_link or len(clean_link) < 12:
        await message.answer("Введите корректный @username или ссылку https://t.me/...")
        return

    data = await state.get_data()
    await state.clear()

    profile_id = int(data["profile_id"])
    name = str(data["name"])
    city = str(data["city"])
    photo_file_id = str(data["photo_file_id"])

    db.add_profile(
        profile_id=profile_id,
        name=name,
        city=city,
        tg_link=clean_link,
        photo_file_id=photo_file_id,
    )
    invalidate_profile_cache(profile_id)

    bot_username = (await bot.me()).username
    await message.answer(
        f"✅ Анкета <b>#{profile_id} — {name} ({city})</b> добавлена в каталог.\n"
        f"🔗 ТГ: <code>{clean_link}</code>\n\n"
        f"Ссылка для поста в закрытый канал:\n"
        f"<code>https://t.me/{bot_username}?start={profile_id}</code>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    await message.answer(
        f"Управление анкетой <b>#{profile_id}</b>:",
        parse_mode="HTML",
        reply_markup=build_after_add_keyboard(profile_id),
    )


async def _open_profile_editor(bot: Bot, chat_id: int, user_id: int, profile_id: int) -> bool:
    profile = db.get_profile_by_id(profile_id)
    if not profile:
        return False
    await bot.send_message(
        chat_id=chat_id,
        text="Карточка открыта для редактирования:",
        reply_markup=get_main_reply_keyboard(user_id),
    )
    await bot.send_photo(
        chat_id=chat_id,
        photo=profile["photo_file_id"],
        caption=format_profile_card_for_admin(profile),
        parse_mode="HTML",
        reply_markup=build_edit_fields_keyboard(profile_id),
    )
    return True


@dp.message(F.text == "✏️ Редактировать анкету")
async def btn_edit_profile_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав на редактирование анкет. Сначала выполните «🔄 Перехват прав».")
        return
    await state.set_state(EditProfileFSM.profile_id)
    await message.answer("Введите номер анкеты для редактирования:", reply_markup=get_cancel_keyboard())


@dp.message(EditProfileFSM.profile_id)
async def fsm_edit_choose_profile(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Номер анкеты должен быть целым числом. Повторите ввод или нажмите «❌ Отмена».")
        return

    pid = int(raw)
    if not db.get_profile_by_id(pid):
        await message.answer(f"Анкета <b>#{pid}</b> не найдена. Введите другой номер или нажмите «❌ Отмена».", parse_mode="HTML")
        return

    await state.clear()
    await _open_profile_editor(bot=bot, chat_id=message.chat.id, user_id=message.from_user.id, profile_id=pid)


@dp.callback_query(F.data.startswith("edit_open:"))
async def cb_edit_open(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    pid_str = callback.data.split(":", maxsplit=1)[1]
    if not pid_str.isdigit():
        return
    await state.clear()
    ok = await _open_profile_editor(
        bot=bot,
        chat_id=callback.message.chat.id if callback.message else callback.from_user.id,
        user_id=callback.from_user.id,
        profile_id=int(pid_str),
    )
    if not ok and callback.message:
        await callback.message.answer("Анкета не найдена.")


@dp.callback_query(F.data.startswith("edit_field:"))
async def cb_edit_field_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return

    _, profile_id_str, field = callback.data.split(":", maxsplit=2)
    if not profile_id_str.isdigit():
        return
    profile_id = int(profile_id_str)
    if not db.get_profile_by_id(profile_id):
        await safe_callback_answer(callback, "Анкета не найдена", show_alert=True)
        return

    await safe_callback_answer(callback)
    await state.update_data(edit_profile_id=profile_id)
    if callback.message:
        if field == "photo":
            await state.set_state(EditProfileFSM.photo)
            await callback.message.answer(
                f"Отправьте новое фото для анкеты <b>#{profile_id}</b>:",
                parse_mode="HTML",
                reply_markup=get_cancel_keyboard(),
            )
        elif field == "name":
            await state.set_state(EditProfileFSM.name)
            await callback.message.answer(
                f"Введите новое имя для анкеты <b>#{profile_id}</b>:",
                parse_mode="HTML",
                reply_markup=get_cancel_keyboard(),
            )
        elif field == "city":
            await state.set_state(EditProfileFSM.city)
            await callback.message.answer(
                f"Введите новый город для анкеты <b>#{profile_id}</b>:",
                parse_mode="HTML",
                reply_markup=get_cancel_keyboard(),
            )
        elif field == "tg_link":
            await state.set_state(EditProfileFSM.tg_link)
            await callback.message.answer(
                f"Введите новый Telegram девушки (<code>@username</code> или ссылку) для анкеты <b>#{profile_id}</b>:",
                parse_mode="HTML",
                reply_markup=get_cancel_keyboard(),
            )


@dp.message(EditProfileFSM.photo, F.photo)
async def fsm_edit_photo_save(message: Message, state: FSMContext) -> None:
    if not message.from_user:
        return
    data = await state.get_data()
    profile_id = int(data["edit_profile_id"])
    await state.clear()

    file_id = message.photo[-1].file_id
    db.update_profile(profile_id, photo_file_id=file_id)
    invalidate_profile_cache(profile_id)
    profile = db.get_profile_by_id(profile_id)
    await message.answer(
        f"✅ Фото анкеты <b>#{profile_id}</b> обновлено.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if profile:
        await message.answer_photo(
            photo=profile["photo_file_id"],
            caption=format_profile_card_for_admin(profile),
            parse_mode="HTML",
            reply_markup=build_edit_fields_keyboard(profile_id),
        )


@dp.message(EditProfileFSM.photo)
async def fsm_edit_photo_invalid(message: Message) -> None:
    await message.answer("Нужно отправить именно фото. Или нажмите «❌ Отмена».")


@dp.message(EditProfileFSM.name)
async def fsm_edit_name_save(message: Message, state: FSMContext) -> None:
    if not message.from_user:
        return
    text = (message.text or "").strip()
    if not text:
        await message.answer("Имя не может быть пустым.")
        return
    data = await state.get_data()
    profile_id = int(data["edit_profile_id"])
    await state.clear()

    db.update_profile(profile_id, name=text)
    invalidate_profile_cache(profile_id)
    profile = db.get_profile_by_id(profile_id)
    await message.answer(
        f"✅ Имя анкеты <b>#{profile_id}</b> обновлено.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if profile:
        await message.answer_photo(
            photo=profile["photo_file_id"],
            caption=format_profile_card_for_admin(profile),
            parse_mode="HTML",
            reply_markup=build_edit_fields_keyboard(profile_id),
        )


@dp.message(EditProfileFSM.city)
async def fsm_edit_city_save(message: Message, state: FSMContext) -> None:
    if not message.from_user:
        return
    text = (message.text or "").strip()
    if not text:
        await message.answer("Город не может быть пустым.")
        return
    data = await state.get_data()
    profile_id = int(data["edit_profile_id"])
    await state.clear()

    db.update_profile(profile_id, city=text)
    invalidate_profile_cache(profile_id)
    profile = db.get_profile_by_id(profile_id)
    await message.answer(
        f"✅ Город анкеты <b>#{profile_id}</b> обновлён.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if profile:
        await message.answer_photo(
            photo=profile["photo_file_id"],
            caption=format_profile_card_for_admin(profile),
            parse_mode="HTML",
            reply_markup=build_edit_fields_keyboard(profile_id),
        )


@dp.message(EditProfileFSM.tg_link)
async def fsm_edit_tg_link_save(message: Message, state: FSMContext) -> None:
    if not message.from_user:
        return
    clean_link = normalize_tg_link(message.text or "")
    if not clean_link or len(clean_link) < 12:
        await message.answer("Введите корректный @username или ссылку https://t.me/...")
        return
    data = await state.get_data()
    profile_id = int(data["edit_profile_id"])
    await state.clear()

    db.update_profile(profile_id, tg_link=clean_link)
    invalidate_profile_cache(profile_id)
    profile = db.get_profile_by_id(profile_id)
    await message.answer(
        f"✅ ТГ ссылка анкеты <b>#{profile_id}</b> обновлена: <code>{clean_link}</code>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if profile:
        await message.answer_photo(
            photo=profile["photo_file_id"],
            caption=format_profile_card_for_admin(profile),
            parse_mode="HTML",
            reply_markup=build_edit_fields_keyboard(profile_id),
        )


@dp.callback_query(F.data.startswith("edit_done:"))
async def cb_edit_done(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await safe_callback_answer(callback, "Готово")
    if callback.message:
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        if callback.from_user:
            await callback.message.answer(
                "Редактирование завершено.",
                reply_markup=get_main_reply_keyboard(callback.from_user.id),
            )


@dp.callback_query(F.data.startswith("del_ask:"))
async def cb_delete_ask(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    pid_str = callback.data.split(":", maxsplit=1)[1]
    if not pid_str.isdigit():
        return
    pid = int(pid_str)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🗑 Да, удалить", callback_data=f"del_yes:{pid}"),
                InlineKeyboardButton(text="Отмена", callback_data="del_no"),
            ]
        ]
    )
    if callback.message:
        await callback.message.answer(f"Удалить анкету <b>#{pid}</b>?", parse_mode="HTML", reply_markup=kb)


@dp.callback_query(F.data.startswith("del_yes:"))
async def cb_delete_confirm(callback: CallbackQuery) -> None:
    if not callback.from_user or not db.can_manage_catalog_and_access(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    pid_str = callback.data.split(":", maxsplit=1)[1]
    if not pid_str.isdigit():
        return
    pid = int(pid_str)
    deleted = db.delete_profile(pid)
    if deleted:
        invalidate_profile_cache(pid)
    if callback.message:
        await callback.message.answer(
            f"🗑 Анкета <b>#{pid}</b> удалена." if deleted else f"Анкета <b>#{pid}</b> не найдена.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(callback.from_user.id),
        )


@dp.callback_query(F.data == "del_no")
async def cb_delete_cancel(callback: CallbackQuery) -> None:
    await safe_callback_answer(callback, "Отменено")
    if callback.message:
        try:
            await callback.message.delete()
        except Exception:
            pass


@dp.message(F.text == "🗑 Удалить анкету")
async def btn_delete_profile_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await message.answer("Нет прав на удаление анкет.")
        return
    await state.set_state(DeleteProfileFSM.profile_id)
    await message.answer("Введите номер анкеты для удаления:", reply_markup=get_cancel_keyboard())


@dp.message(DeleteProfileFSM.profile_id)
async def fsm_delete_profile_finish(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Номер анкеты должен быть целым числом. Повторите ввод или нажмите «❌ Отмена».")
        return
    await state.clear()
    profile_id = int(raw)
    deleted = db.delete_profile(profile_id)
    if deleted:
        invalidate_profile_cache(profile_id)
    msg = f"🗑 Анкета <b>#{profile_id}</b> удалена." if deleted else f"Анкета <b>#{profile_id}</b> не найдена."
    await message.answer(msg, parse_mode="HTML", reply_markup=get_main_reply_keyboard(message.from_user.id))


# ======================== АВТОПРИЁМ ЧЕКА БЕЗ НАЖАТИЯ КНОПКИ ========================

@dp.message(F.photo | F.document)
async def handle_direct_receipt_upload(message: Message, bot: Bot) -> None:
    user = message.from_user
    if not user or db.is_any_admin(user.id):
        return

    await delete_user_message_silently(message)
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return

    await _forward_receipt_to_admins(message=message, bot=bot)
    await delete_payment_message_for_user(bot=bot, user_id=user.id)
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="✅ <b>Чек отправлен администратору на проверку!</b>\nКак только оплата подтвердится, контакты откроются автоматически.",
        reply_markup=get_main_reply_keyboard(user.id),
        protect_content=True,
    )


# ======================== ПОИСК ПО НОМЕРУ БЕЗ НАЖАТИЯ КНОПКИ ========================

@dp.message(F.text)
async def handle_direct_number_input(message: Message, bot: Bot) -> None:
    if not message.from_user or not message.text:
        return

    if not db.is_any_admin(message.from_user.id):
        await delete_user_message_silently(message)

    db.upsert_user(message.from_user.id, message.from_user.username, message.from_user.first_name)

    if not await ensure_vip_access_or_deny(message, bot=bot):
        return

    cleaned = message.text.strip()
    match = re.fullmatch(r"#?(\d{1,6})", cleaned)
    if not match:
        if db.is_any_admin(message.from_user.id):
            await message.answer(
                "Отправьте <b>номер анкеты</b> (например: <code>42</code>) или выберите действие на клавиатуре.",
                parse_mode="HTML",
                reply_markup=get_main_reply_keyboard(message.from_user.id),
            )
        else:
            await send_single_system_message(
                bot=bot,
                user_id=message.from_user.id,
                text="Отправьте <b>номер анкеты</b> из канала (например: <code>42</code>) или воспользуйтесь кнопками меню.",
                reply_markup=get_main_reply_keyboard(message.from_user.id),
                protect_content=True,
            )
        return

    num = int(match.group(1))
    profile = db.get_profile_by_id(num)
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== ГЛОБАЛЬНЫЙ ПЕРЕХВАТ ОШИБОК ========================

@dp.errors()
async def global_error_handler(event: ErrorEvent) -> bool:
    exc = event.exception
    if isinstance(exc, TelegramBadRequest):
        msg = str(exc)
        if "query is too old" in msg or "message is not modified" in msg or "message to delete not found" in msg:
            return True
    if isinstance(exc, TelegramForbiddenError):
        return True
    logger.exception("Необработанная ошибка в апдейте: %s", exc)
    return True


# ======================== ТОЧКА ВХОДА ========================

async def main() -> None:
    bot = Bot(token=BOT_TOKEN)
    backup_task = asyncio.create_task(background_backup_loop(bot))
    worker_task = asyncio.create_task(background_username_worker_loop(bot))
    try:
        while True:
            try:
                await dp.start_polling(
                    bot,
                    drop_pending_updates=True,
                    allowed_updates=dp.resolve_used_update_types(),
                )
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Сбой поллинга (%s), перезапуск через 3 секунды...", exc)
                await asyncio.sleep(3)
    finally:
        backup_task.cancel()
        worker_task.cancel()
        await asyncio.gather(backup_task, worker_task, return_exceptions=True)
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())