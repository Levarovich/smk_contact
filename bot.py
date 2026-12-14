import asyncio
import contextlib
import html
import io
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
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

from db import Database, extract_tg_user_id_from_link, normalize_tg_link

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
ENV_ADMIN_FORUM_ID = int((os.getenv("ADMIN_FORUM_ID") or "-1005772900733").strip() or "0")

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN в окружении / .env")

db = Database(
    db_path=DB_PATH,
    primary_admin_id=PRIMARY_ADMIN_ID,
    backup_admin_id=BACKUP_ADMIN_ID,
)

# Кэш исходных фото по profile_id, чтобы не качать их повторно из Telegram/БД
_SOURCE_PHOTO_CACHE: dict[int, bytes] = {}
# Ключ кэша рендера БЕЗ views_count: (profile_id, user_id, can_view, is_fav)
_WATERMARK_CACHE: dict[tuple[int, int, bool, bool], bytes] = {}
# Кэш Telegram file_id для готовых рендеров: (profile_id, user_id, can_view, is_fav) -> (file_id, expires_at)
_RENDERED_FILE_ID_CACHE: dict[tuple[int, int, bool, bool], tuple[str, float]] = {}
# Короткий TTL-кэш списков ID каталога по городу: city_key -> (ids, expires_at)
_CATALOG_IDS_CACHE: dict[str, tuple[list[int], float]] = {}
# Короткий TTL-кэш данных пользователя/прав: user_id -> (payload, expires_at)
_USER_FAST_CACHE: dict[int, tuple[dict[str, Any], float]] = {}
# Короткий TTL-кэш статуса подписки на VIP-канал: (channel_id, user_id) -> (is_member, expires_at)
_VIP_MEMBER_CACHE: dict[tuple[int, int], tuple[bool, float]] = {}

# Короткие TTL-кэши для проверок, которые раньше долбили SQLite на КАЖДЫЙ апдейт прямо в event loop
_ADMIN_CACHE: dict[int, tuple[bool, float]] = {}
_PAID_CACHE: dict[int, tuple[bool, float]] = {}
_FULL_CACHE: dict[int, tuple[bool, float]] = {}
_VIP_CHANNEL_ID_CACHE: dict[str, tuple[int, float]] = {}

_WATERMARK_SEMAPHORE = asyncio.Semaphore(4)
# Ограничиваем фоновое логирование в форум, чтобы не копились сотни задач и не ловить flood-limit
_LOG_SEMAPHORE = asyncio.Semaphore(2)
_FORUM_BACKOFF_UNTIL = 0.0
_BACKGROUND_TASKS: set[asyncio.Task[Any]] = set()
_MAX_BACKGROUND_LOG_TASKS = 150


def _spawn_background(coro: Awaitable[Any]) -> None:
    task = asyncio.create_task(coro)
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_TASKS.discard)


def _is_admin(user_id: int) -> bool:
    """db.is_any_admin с TTL-кэшем (вызывается в каждом middleware и десятках хендлеров)."""
    now = time.monotonic()
    entry = _ADMIN_CACHE.get(user_id)
    if entry and entry[1] > now:
        return entry[0]
    val = bool(db.is_any_admin(user_id))
    _ADMIN_CACHE[user_id] = (val, now + 5.0)
    if len(_ADMIN_CACHE) > 5000:
        _ADMIN_CACHE.clear()
    return val


def _has_full_cached(user_id: int) -> bool:
    now = time.monotonic()
    entry = _FULL_CACHE.get(user_id)
    if entry and entry[1] > now:
        return entry[0]
    val = bool(db.has_full_access(user_id))
    _FULL_CACHE[user_id] = (val, now + 8.0)
    if len(_FULL_CACHE) > 5000:
        _FULL_CACHE.clear()
    return val


async def _aprefetch_access(user_id: int) -> None:
    """Прогрев кэшей прав ОДНИМ запросом в потоке (вызывается из middleware на каждый апдейт),
    чтобы синхронные хелперы дальше по хендлеру не ходили в БД прямо в event loop."""
    now = time.monotonic()
    f = _FULL_CACHE.get(user_id)
    p = _PAID_CACHE.get(user_id)
    if f and f[1] > now and p and p[1] > now:
        return
    if _is_admin(user_id):
        return
    try:
        has_full, has_paid = await asyncio.to_thread(db.get_user_access_flags, user_id)
    except Exception as exc:
        logger.warning("Не удалось прогреть кэш прав для %s: %s", user_id, exc)
        return
    t = time.monotonic() + 8.0
    _FULL_CACHE[user_id] = (has_full, t)
    _PAID_CACHE[user_id] = (has_paid, t)


def _has_any_paid_access_cached(user_id: int) -> bool:
    now = time.monotonic()
    entry = _PAID_CACHE.get(user_id)
    if entry and entry[1] > now:
        return entry[0]
    val = bool(db.has_any_paid_access(user_id))
    _PAID_CACHE[user_id] = (val, now + 5.0)
    if len(_PAID_CACHE) > 5000:
        _PAID_CACHE.clear()
    return val


def _invalidate_user_fast_cache(user_id: int) -> None:
    _USER_FAST_CACHE.pop(user_id, None)
    _PAID_CACHE.pop(user_id, None)
    _FULL_CACHE.pop(user_id, None)
    _ADMIN_CACHE.pop(user_id, None)
    for k in [key for key in _VIP_MEMBER_CACHE if key[1] == user_id]:
        _VIP_MEMBER_CACHE.pop(k, None)


def _invalidate_catalog_cache() -> None:
    _CATALOG_IDS_CACHE.clear()


def _get_cached_catalog_ids(city: Optional[str]) -> list[int]:
    key = (city or "").strip().lower()
    now = time.monotonic()
    entry = _CATALOG_IDS_CACHE.get(key)
    if entry and entry[1] > now:
        return entry[0]
    ids = db.get_catalog_ids(city=city)
    _CATALOG_IDS_CACHE[key] = (ids, now + 10.0)
    return ids


def _get_user_fast_state(user_id: int) -> dict[str, Any]:
    now = time.monotonic()
    entry = _USER_FAST_CACHE.get(user_id)
    if entry and entry[1] > now:
        return dict(entry[0])
    payload = db.get_user_fast_payload(user_id)  # 1 запрос вместо 3
    _USER_FAST_CACHE[user_id] = (payload, now + 8.0)
    return dict(payload)


async def _aget_user_fast_state(user_id: int) -> dict[str, Any]:
    entry = _USER_FAST_CACHE.get(user_id)
    if entry and entry[1] > time.monotonic():
        return dict(entry[0])
    return await asyncio.to_thread(_get_user_fast_state, user_id)


def _can_view_contact_fast(user_id: int, profile_id: int, fast_state: Optional[dict[str, Any]] = None) -> bool:
    st = fast_state or _get_user_fast_state(user_id)
    if st.get("has_full"):
        return True
    return db.can_view_contact(user_id=user_id, profile_id=profile_id)


# ======================== АНТИФЛУД / ЗАЩИТА ОТ ПЕРЕГРУЗКИ ========================

class AntiFloodMiddleware(BaseMiddleware):
    def __init__(self, rate_limit: float = 0.55, burst_limit: int = 8, ban_seconds: float = 15.0) -> None:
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
        if _is_admin(uid):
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
                with contextlib.suppress(Exception):
                    await event.answer("Слишком частые нажатия. Подождите пару секунд.", show_alert=False)
            return None

        last = self._last_time.get(uid, 0.0)
        delta = now - last

        if delta < self.rate_limit:
            cnt = self._burst_count.get(uid, 0) + 1
            self._burst_count[uid] = cnt
            if cnt >= self.burst_limit:
                self._banned_until[uid] = now + self.ban_seconds
                self._burst_count[uid] = 0
                logger.warning("AntiFlood: временная блокировка спамера %s на %ss", uid, self.ban_seconds)
            if isinstance(event, CallbackQuery):
                with contextlib.suppress(Exception):
                    await event.answer()
            return None

        # Время обновляем только для ПРОПУЩЕННОГО события: иначе при частых нажатиях
        # (каждые <0.35с) пользователя навсегда «замораживает», пока он не остановится.
        self._last_time[uid] = now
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


class UserActivityFSM(StatesGroup):
    user_id = State()


class SendCardFSM(StatesGroup):
    user_id = State()
    card_text = State()


class CardTemplateFSM(StatesGroup):
    text = State()


class SendDonateFSM(StatesGroup):
    user_id = State()
    donate_text = State()


class DonateTemplateFSM(StatesGroup):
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
    with contextlib.suppress(TelegramBadRequest, TelegramForbiddenError, Exception):
        await callback.answer(text=text, show_alert=show_alert)


# ======================== ШАБЛОНЫ ДОНАТА (С ФОЛБЭКОМ НА ШАБЛОН КАРТЫ) ========================

_LOCAL_DONATE_TEMPLATE: Optional[str] = None


def get_saved_donate_template() -> Optional[str]:
    if hasattr(db, "get_saved_donate_template"):
        val = db.get_saved_donate_template()
        if val:
            return val
    return _LOCAL_DONATE_TEMPLATE or db.get_saved_card_template()


def set_saved_donate_template(text: str) -> None:
    global _LOCAL_DONATE_TEMPLATE
    _LOCAL_DONATE_TEMPLATE = text
    if hasattr(db, "set_saved_donate_template"):
        with contextlib.suppress(Exception):
            db.set_saved_donate_template(text)


# ======================== ТОПИКИ СУПЕРГРУППЫ И ЛОГИРОВАНИЕ ========================

def get_admin_forum_id() -> int:
    return db.get_admin_forum_id(ENV_ADMIN_FORUM_ID)


def _format_topic_title(user_id: int, username: Optional[str], first_name: Optional[str]) -> str:
    nick = f"@{username}" if username else (first_name or "Клиент")
    return f"{nick} | {user_id}"[:120]


def _build_topic_header_keyboard(user_id: int, is_closed: bool = False) -> InlineKeyboardMarkup:
    has_full = _has_full_cached(user_id)
    access_row = (
        [InlineKeyboardButton(text="⛔ Снять доступ", callback_data=f"adm_revoke:{user_id}")]
        if has_full
        else [
            InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{user_id}"),
            InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{user_id}"),
        ]
    )
    topic_btn = (
        InlineKeyboardButton(text="🔓 Открыть топик", callback_data=f"adm_topic_open:{user_id}")
        if is_closed
        else InlineKeyboardButton(text="🔒 Закрыть топик", callback_data=f"adm_topic_close:{user_id}")
    )
    rows: list[list[InlineKeyboardButton]] = [access_row]
    if has_full:
        rows.append([
            InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user_id}"),
            InlineKeyboardButton(text="🕵️‍♂️ История ников", callback_data=f"adm_hist:{user_id}"),
        ])
    else:
        rows.append([
            InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user_id}"),
            InlineKeyboardButton(text="⛔ Снять доступ", callback_data=f"adm_revoke:{user_id}"),
        ])
        rows.append([
            InlineKeyboardButton(text="🕵️‍♂️ История ников", callback_data=f"adm_hist:{user_id}"),
        ])
    rows.append([
        InlineKeyboardButton(text="📜 Журнал действий", callback_data=f"adm_act:{user_id}"),
        topic_btn,
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def sync_user_topic_title_if_changed(
    bot: Bot,
    user_id: int,
    username: Optional[str],
    first_name: Optional[str],
) -> None:
    forum_id = get_admin_forum_id()
    if not forum_id:
        return
    thread_id = (await asyncio.to_thread(db.get_user_topic, user_id=user_id, forum_id=forum_id))
    if not thread_id:
        return
    with contextlib.suppress(Exception):
        await bot.edit_forum_topic(
            chat_id=forum_id,
            message_thread_id=thread_id,
            name=_format_topic_title(user_id=user_id, username=username, first_name=first_name),
        )


async def get_or_create_user_topic_thread(
    bot: Bot,
    user_id: int,
    username: Optional[str] = None,
    first_name: Optional[str] = None,
) -> Optional[tuple[int, int]]:
    forum_id = get_admin_forum_id()
    if not forum_id:
        return None

    existing_thread = (await asyncio.to_thread(db.get_user_topic, user_id=user_id, forum_id=forum_id))
    if existing_thread:
        return forum_id, existing_thread

    if not username and not first_name:
        uinfo = (await asyncio.to_thread(db.get_user_info, user_id))
        if uinfo:
            username = uinfo.get("username")
            first_name = uinfo.get("first_name")

    topic_title = _format_topic_title(user_id=user_id, username=username, first_name=first_name)
    try:
        topic = await bot.create_forum_topic(chat_id=forum_id, name=topic_title)
        thread_id = int(topic.message_thread_id)
        (await asyncio.to_thread(db.set_user_topic, user_id=user_id, forum_id=forum_id, thread_id=thread_id))

        nick_line = f"@{username}" if username else "без юзернейма"
        vip_status = "⭐️ VIP / Полный доступ" if _has_full_cached(user_id) else "🔒 Без VIP"
        await bot.send_message(
            chat_id=forum_id,
            message_thread_id=thread_id,
            text=(
                f"📌 <b>Карточка клиента</b> | ID: <code>{user_id}</code> | "
                f"Имя: <b>{html.escape(first_name or '—')}</b> | {html.escape(nick_line)} | <b>{vip_status}</b>\n"
                f"<i>Сообщение в этот топик уйдёт клиенту в бот.</i>"
            ),
            parse_mode="HTML",
            reply_markup=_build_topic_header_keyboard(user_id=user_id, is_closed=False),
        )
        return forum_id, thread_id
    except Exception as exc:
        logger.warning("Не удалось создать топик в форуме %s для %s: %s", forum_id, user_id, exc)
        return None


async def send_to_user_topic(
    bot: Bot,
    user_id: int,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    photo_file_id: Optional[str] = None,
    document_file_id: Optional[str] = None,
    username: Optional[str] = None,
    first_name: Optional[str] = None,
) -> bool:
    target = await get_or_create_user_topic_thread(
        bot=bot,
        user_id=user_id,
        username=username,
        first_name=first_name,
    )
    if not target:
        return False

    forum_id, thread_id = target

    for attempt in range(2):
        try:
            if photo_file_id:
                await bot.send_photo(
                    chat_id=forum_id,
                    message_thread_id=thread_id,
                    photo=photo_file_id,
                    caption=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            elif document_file_id:
                await bot.send_document(
                    chat_id=forum_id,
                    message_thread_id=thread_id,
                    document=document_file_id,
                    caption=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            else:
                await bot.send_message(
                    chat_id=forum_id,
                    message_thread_id=thread_id,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            return True
        except TelegramRetryAfter as exc:
            global _FORUM_BACKOFF_UNTIL
            _FORUM_BACKOFF_UNTIL = time.monotonic() + float(exc.retry_after) + 1.0
            logger.warning("Форум: flood-limit, пауза %ss", exc.retry_after)
            return False
        except TelegramBadRequest as exc:
            msg = str(exc).lower()
            if attempt == 0 and ("thread not found" in msg or "topic_deleted" in msg or "topic_closed" in msg):
                if "topic_closed" in msg:
                    with contextlib.suppress(Exception):
                        await bot.reopen_forum_topic(chat_id=forum_id, message_thread_id=thread_id)
                        continue
                (await asyncio.to_thread(db.delete_user_topic, user_id))
                recreated = await get_or_create_user_topic_thread(
                    bot=bot,
                    user_id=user_id,
                    username=username,
                    first_name=first_name,
                )
                if not recreated:
                    return False
                forum_id, thread_id = recreated
                continue
            logger.warning("Ошибка отправки в топик %s/%s: %s", forum_id, thread_id, exc)
            return False
        except Exception as exc:
            logger.warning("Ошибка отправки в топик %s/%s: %s", forum_id, thread_id, exc)
            return False
    return False


async def _log_client_activity_worker(
    bot: Bot,
    user_id: int,
    action_text: str,
    username: Optional[str] = None,
    first_name: Optional[str] = None,
) -> None:
    try:
        plain_action = re.sub(r"<[^>]+>", "", action_text or "").strip()
        await asyncio.to_thread(db.log_activity, user_id=user_id, action=plain_action)

        # В журнале БД запись уже есть; в форум не пишем, пока действует flood-limit Telegram
        if time.monotonic() < _FORUM_BACKOFF_UNTIL:
            return

        line = f"🧭 {action_text}"
        async with _LOG_SEMAPHORE:
            sent_to_topic = await send_to_user_topic(
                bot=bot,
                user_id=user_id,
                text=line,
                username=username,
                first_name=first_name,
            )
        if not sent_to_topic and not get_admin_forum_id():
            for admin_id in get_notified_admin_ids():
                if admin_id == user_id:
                    continue
                with contextlib.suppress(Exception):
                    await bot.send_message(
                        chat_id=admin_id,
                        text=f"{line} (<code>{user_id}</code>)",
                        parse_mode="HTML",
                    )
    except Exception as exc:
        logger.debug("Ошибка фонового логирования активности для %s: %s", user_id, exc)


async def log_client_activity(
    bot: Bot,
    user_id: int,
    action_text: str,
    username: Optional[str] = None,
    first_name: Optional[str] = None,
) -> None:
    if _is_admin(user_id):
        return
    if len(_BACKGROUND_TASKS) > _MAX_BACKGROUND_LOG_TASKS:
        return  # перегруз: лучше потерять строку лога, чем тормозить бота
    _spawn_background(
        _log_client_activity_worker(
            bot=bot,
            user_id=user_id,
            action_text=action_text,
            username=username,
            first_name=first_name,
        )
    )


# ======================== СЖАТИЕ И СОХРАНЕНИЕ ФОТО В БД ========================

def _compress_source_photo_sync(raw_bytes: bytes) -> bytes:
    with Image.open(io.BytesIO(raw_bytes)) as img:
        rgb = img.convert("RGB")
        if rgb.width > 1080:
            ratio = 1080.0 / float(rgb.width)
            rgb = rgb.resize((1080, max(1, int(rgb.height * ratio))), Image.Resampling.BILINEAR)
        out = io.BytesIO()
        rgb.save(out, format="JPEG", quality=82)
        return out.getvalue()


async def download_and_compress_tg_photo(bot: Bot, file_id: str) -> Optional[bytes]:
    try:
        tg_file = await bot.get_file(file_id)
        buf = io.BytesIO()
        await bot.download_file(tg_file.file_path, destination=buf)
        return await asyncio.to_thread(_compress_source_photo_sync, buf.getvalue())
    except Exception as exc:
        logger.warning("Не удалось скачать/сжать фото %s: %s", file_id, exc)
        return None


def _build_photo_input_from_profile(profile: dict) -> str | BufferedInputFile:
    pid = int(profile["id"])
    raw_bytes = _SOURCE_PHOTO_CACHE.get(pid) or db.get_profile_photo_bytes(pid)
    if raw_bytes:
        return BufferedInputFile(raw_bytes, filename=f"profile_{pid}.jpg")
    return profile["photo_file_id"]


# ======================== РЕЗОЛВ КЛИЕНТОВ И АНКЕТ ========================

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


def _is_valid_profile_contact_input(raw: str) -> bool:
    val = (raw or "").strip()
    if not val:
        return False
    if val.isdigit():
        return True
    if val.startswith("tg://user?id="):
        return extract_tg_user_id_from_link(val) is not None
    if val.startswith(("https://t.me/", "http://t.me/", "t.me/", "@")):
        return len(normalize_tg_link(val)) >= 12
    return _extract_username_token(val) is not None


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

    db_uid = (await asyncio.to_thread(db.find_user_id_by_username, uname))
    if db_uid:
        return db_uid, uname, None

    with contextlib.suppress(Exception):
        chat = await bot.get_chat(f"@{uname}")
        if getattr(chat, "id", None):
            return int(chat.id), getattr(chat, "username", None) or uname, getattr(chat, "first_name", None)

    return None, uname, None


def get_profile_contact_url_fast(profile: dict) -> str:
    raw_link = (profile.get("tg_link") or "").strip()
    tg_uid = profile.get("tg_user_id") or extract_tg_user_id_from_link(raw_link)
    if raw_link.startswith(("https://t.me/", "http://t.me/", "tg://")):
        return raw_link
    if tg_uid:
        return f"tg://user?id={int(tg_uid)}"
    return normalize_tg_link(raw_link)


async def resolve_profile_contact_url(bot: Bot, profile: dict) -> str:
    return get_profile_contact_url_fast(profile)


# ======================== ФОРМАТИРОВАНИЕ РЕКВИЗИТОВ ДЛЯ КОПИРОВАНИЯ ========================

def _is_payment_card_message(text: str) -> bool:
    raw = (text or "").strip()
    if not raw:
        return False
    digits_only = re.sub(r"[\s\-]+", "", raw)
    if re.search(r"\d{13,19}", digits_only):
        return True
    if re.search(r"\b(?:\d[\s\-]?){13,19}\b", raw):
        return True
    lower = raw.lower()
    keywords = ("карт", "реквизит", "iban", "моно", "mono", "приват", "оплат", "перевод")
    return any(k in lower for k in keywords)


def format_copyable_card_text(raw_text: str) -> str:
    text = (raw_text or "").strip()
    if not text:
        return ""
    plain = re.sub(r"<[^>]+>", "", text).strip()
    lines: list[str] = []
    for line in plain.splitlines():
        s = line.strip()
        if not s:
            continue
        compact = re.sub(r"[\s\-]+", "", s)
        if re.fullmatch(r"\d{13,19}", compact):
            lines.append(f"<code>{html.escape(s)}</code>")
        else:
            lines.append(html.escape(s))
    if not lines:
        return f"<code>{html.escape(plain)}</code>"
    if not any("<code>" in x for x in lines) and len(lines) == 1:
        return f"<code>{html.escape(plain)}</code>"
    return "\n".join(lines)


def _build_card_admin_keyboard(user_id: int, payment_msg_id: Optional[int] = None) -> InlineKeyboardMarkup:
    del_cb = f"adm_del_card:{user_id}:{payment_msg_id}" if payment_msg_id else f"adm_del_card:{user_id}"
    rows: list[list[InlineKeyboardButton]] = []
    if not _has_full_cached(user_id):
        rows.append([InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{user_id}")])
    rows.append([InlineKeyboardButton(text="🗑 Удалить сообщение у клиента", callback_data=del_cb)])
    rows.append([InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user_id}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ======================== ПРОВЕРКА ДОСТУПА И КЛАВИАТУРЫ КЛИЕНТА ========================

def get_vip_channel_id() -> int:
    now = time.monotonic()
    entry = _VIP_CHANNEL_ID_CACHE.get("id")
    if entry and entry[1] > now:
        return entry[0]
    val = int(db.get_vip_channel_id(ENV_VIP_CHANNEL_ID) or 0)
    _VIP_CHANNEL_ID_CACHE["id"] = (val, now + 10.0)
    return val


def get_no_access_reply_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(text="💳 Купить доступ"),
                KeyboardButton(text="✉️ Связь с админом"),
            ]
        ],
        resize_keyboard=True,
    )


def get_no_access_inline_keyboard(start_arg: str = "") -> InlineKeyboardMarkup:
    check_payload = f"vip_check:{start_arg}" if start_arg else "vip_check:"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="💳 Купить доступ", callback_data="buy_contact:full"),
                InlineKeyboardButton(text="✉️ Связь с админом", callback_data="msg_admin:support"),
            ],
            [
                InlineKeyboardButton(text="🔄 Проверить доступ", callback_data=check_payload),
            ],
        ]
    )


async def is_user_in_vip_channel(bot: Bot, user_id: int, force_recheck: bool = False) -> bool:
    if _is_admin(user_id):
        return True
    if _has_any_paid_access_cached(user_id):
        return True

    channel_id = get_vip_channel_id()
    if not channel_id:
        return True

    now = time.monotonic()
    cache_key = (channel_id, user_id)
    if not force_recheck:
        cached = _VIP_MEMBER_CACHE.get(cache_key)
        if cached and cached[1] > now:
            return cached[0]

    try:
        member = await bot.get_chat_member(chat_id=channel_id, user_id=user_id)
        status = str(getattr(member, "status", ""))
        is_ok = status in {"creator", "administrator", "member"} or (
            status == "restricted" and bool(getattr(member, "is_member", False))
        )
        _VIP_MEMBER_CACHE[cache_key] = (is_ok, now + (30.0 if is_ok else 8.0))
        return is_ok
    except Exception as exc:
        # Сетевой сбой/flood-limit не должен выкидывать легитимного клиента в «Доступ закрыт»:
        # если есть просроченное, но известное значение — используем его.
        logger.warning("get_chat_member(%s, %s) не удался: %s", channel_id, user_id, exc)
        stale = _VIP_MEMBER_CACHE.get(cache_key)
        return bool(stale[0]) if stale else False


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

    channel_id = get_vip_channel_id()
    if not channel_id:
        return True

    if isinstance(event, CallbackQuery):
        await safe_callback_answer(event, "Доступ закрыт", show_alert=True)

    await clear_user_ephemeral_messages(bot=bot, user_id=user.id, clear_catalog=True)
    with contextlib.suppress(Exception):
        await bot.send_message(
            chat_id=user.id,
            text="🔒 <b>Доступ закрыт.</b> Выберите действие ниже:",
            parse_mode="HTML",
            reply_markup=get_no_access_reply_keyboard(),
            protect_content=True,
        )
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="⛔ <b>Доступ закрыт.</b> Оформите доступ или напишите администратору.",
        reply_markup=get_no_access_inline_keyboard(start_arg=start_arg),
        protect_content=True,
    )
    return False


# ======================== РЕНДЕР ЗАЩИЩЁННОЙ КАРТОЧКИ ========================

@lru_cache(maxsize=32)
def _load_font(size: int) -> ImageFont.ImageFont:
    candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
        "arial.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            with contextlib.suppress(Exception):
                return ImageFont.truetype(path, size=size)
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
    is_unlocked: bool,
) -> bytes:
    with Image.open(io.BytesIO(image_bytes)) as raw_img:
        photo = raw_img.convert("RGB")

    target_w = max(720, min(960, photo.width))
    if photo.width != target_w:
        ratio = target_w / float(photo.width)
        photo = photo.resize((target_w, max(1, int(photo.height * ratio))), Image.Resampling.BILINEAR)

    w, photo_h = photo.size
    footer_h = max(160, int(w * 0.21))
    total_h = photo_h + footer_h

    canvas = Image.new("RGB", (w, total_h), (18, 20, 26))
    canvas.paste(photo, (0, 0))

    # Режим "RGBA" у Draw на RGB-холсте даёт альфа-смешивание без отдельного оверлея и alpha_composite
    draw = ImageDraw.Draw(canvas, "RGBA")
    draw.line([(0, photo_h), (w, photo_h)], fill=(52, 58, 72, 255), width=2)

    pad_x = max(24, w // 25)
    max_text_w = w - pad_x * 2

    font_title = _load_font(max(26, w // 23))
    font_city = _load_font(max(21, w // 29))
    font_status = _load_font(max(19, w // 32))

    title_fit = _truncate_text_to_width(draw, title_line, font_title, max_text_w)
    city_fit = _truncate_text_to_width(draw, city_line, font_city, max_text_w)
    status_fit = _truncate_text_to_width(draw, status_line, font_status, max_text_w)

    y_cursor = photo_h + max(18, int(footer_h * 0.13))
    draw.text((pad_x, y_cursor), title_fit, font=font_title, fill=(255, 255, 255, 255))

    y_cursor += max(38, int(footer_h * 0.28))
    draw.text((pad_x, y_cursor), city_fit, font=font_city, fill=(205, 212, 224, 255))

    y_cursor += max(36, int(footer_h * 0.27))
    status_color = (88, 224, 138, 255) if is_unlocked else (245, 185, 85, 255)
    draw.text((pad_x, y_cursor), status_fit, font=font_status, fill=status_color)

    wm_font = _load_font(max(13, min(w, total_h) // 44))

    bbox = draw.textbbox((0, 0), watermark_text, font=wm_font)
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

    # Водяной знак рисуем ОДИН раз на маленьком прозрачном тайле и накладываем по маске:
    # так не нужен полноразмерный RGBA-слой + alpha_composite всей картинки (дорого по CPU/памяти).
    tile = Image.new("RGBA", (bbox[2] + 4, bbox[3] + 4), (0, 0, 0, 0))
    t_draw = ImageDraw.Draw(tile)
    t_draw.text((1, 1), watermark_text, font=wm_font, fill=(0, 0, 0, 46))
    t_draw.text((0, 0), watermark_text, font=wm_font, fill=(255, 255, 255, 56))

    for x, y in anchors:
        x = max(4, min(w - text_w - 4, x))
        y = max(4, min(total_h - text_h - 4, y))
        canvas.paste(tile, (x, y), tile)

    out = io.BytesIO()
    canvas.save(out, format="JPEG", quality=80)
    return out.getvalue()


async def _get_profile_raw_source(bot: Bot, file_id: str, profile: dict) -> bytes:
    profile_id = int(profile["id"])
    cached_src = _SOURCE_PHOTO_CACHE.get(profile_id)
    if cached_src:
        return cached_src

    raw_source: Optional[bytes] = None
    if profile.get("has_photo_blob"):
        raw_source = await asyncio.to_thread(db.get_profile_photo_bytes, profile_id)

    if not raw_source and file_id:
        try:
            tg_file = await bot.get_file(file_id)
            buf = io.BytesIO()
            await bot.download_file(tg_file.file_path, destination=buf)
            raw_source = buf.getvalue()
            if raw_source and not profile.get("has_photo_blob"):
                compressed = await asyncio.to_thread(_compress_source_photo_sync, raw_source)
                await asyncio.to_thread(db.update_profile, profile_id, photo_bytes=compressed)
                raw_source = compressed
        except Exception as exc:
            logger.info("file_id для анкеты #%s недоступен (%s), читаем фото из БД...", profile_id, exc)
            raw_source = await asyncio.to_thread(db.get_profile_photo_bytes, profile_id)

    if not raw_source:
        raise RuntimeError(f"Фото для анкеты #{profile_id} не найдено ни в Telegram, ни в БД")

    _SOURCE_PHOTO_CACHE[profile_id] = raw_source
    if len(_SOURCE_PHOTO_CACHE) > 250:
        _SOURCE_PHOTO_CACHE.pop(next(iter(_SOURCE_PHOTO_CACHE)))
    return raw_source


async def build_watermarked_media(
    bot: Bot,
    file_id: str,
    profile: dict,
    user_id: int,
    can_view: bool,
    views_count: int = 0,
    pos_line: str = "",
    is_fav: bool = False,
) -> str | BufferedInputFile:
    profile_id = int(profile["id"])
    cache_key = (profile_id, user_id, can_view, bool(is_fav))
    now = time.monotonic()

    cached_fid = _RENDERED_FILE_ID_CACHE.get(cache_key)
    if cached_fid and cached_fid[1] > now:
        return cached_fid[0]

    if cache_key not in _WATERMARK_CACHE:
        async with _WATERMARK_SEMAPHORE:
            if cache_key not in _WATERMARK_CACHE:
                raw_source = await _get_profile_raw_source(bot=bot, file_id=file_id, profile=profile)

                name = str(profile.get("name") or "—")
                city = str(profile.get("city") or "—")
                fav_mark = " ★" if is_fav else ""
                title_line = f"Анкета #{profile_id} — {name}{fav_mark}"
                city_line = f"Город: {city}"
                status_line = (
                    "Контакт открыт"
                    if can_view
                    else "Контакт закрыт — купите контакт или полный доступ"
                )

                rendered = await asyncio.to_thread(
                    render_protected_profile_card,
                    raw_source,
                    f"ID {user_id}",
                    title_line,
                    city_line,
                    status_line,
                    can_view,
                )
                _WATERMARK_CACHE[cache_key] = rendered
                if len(_WATERMARK_CACHE) > 300:
                    _WATERMARK_CACHE.pop(next(iter(_WATERMARK_CACHE)))

    return BufferedInputFile(_WATERMARK_CACHE[cache_key], filename=f"p{profile_id}_u{user_id}.jpg")


def _remember_sent_photo_file_id(
    cache_key: tuple[int, int, bool, bool],
    sent_message: Optional[Message],
) -> None:
    if not sent_message or not sent_message.photo:
        return
    fid = sent_message.photo[-1].file_id
    if fid:
        _RENDERED_FILE_ID_CACHE[cache_key] = (fid, time.monotonic() + 3600.0)
        if len(_RENDERED_FILE_ID_CACHE) > 1500:
            _RENDERED_FILE_ID_CACHE.pop(next(iter(_RENDERED_FILE_ID_CACHE)))


def _build_profile_caption(views_count: int, pos_line: str) -> str:
    parts = [f"👁 Просмотров: <b>{views_count}</b>"]
    if pos_line:
        parts.append(f"📋 <b>{html.escape(pos_line)}</b>")
    return "  |  ".join(parts)


def invalidate_profile_cache(profile_id: int) -> None:
    _SOURCE_PHOTO_CACHE.pop(profile_id, None)
    _invalidate_catalog_cache()
    db.invalidate_profile_meta_cache(profile_id)
    for k in [key for key in _WATERMARK_CACHE if key[0] == profile_id]:
        _WATERMARK_CACHE.pop(k, None)
    for k in [key for key in _RENDERED_FILE_ID_CACHE if key[0] == profile_id]:
        _RENDERED_FILE_ID_CACHE.pop(k, None)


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
    with contextlib.suppress(Exception):
        await message.delete()


async def delete_previous_system_message(bot: Bot, user_id: int) -> bool:
    sys_msg_id = (await asyncio.to_thread(db.pop_last_system_msg_id, user_id))
    return await safe_delete_msg(bot, chat_id=user_id, msg_id=sys_msg_id)


async def delete_previous_catalog_message(bot: Bot, user_id: int) -> bool:
    cat_msg_id = (await asyncio.to_thread(db.get_last_catalog_msg_id, user_id))
    deleted = await safe_delete_msg(bot, chat_id=user_id, msg_id=cat_msg_id)
    (await asyncio.to_thread(db.set_last_catalog_msg_id, user_id, None))
    return deleted


async def delete_payment_message_for_user(bot: Bot, user_id: int) -> bool:
    pay_msg_id = (await asyncio.to_thread(db.pop_last_payment_msg_id, user_id))
    return await safe_delete_msg(bot, chat_id=user_id, msg_id=pay_msg_id)


async def delete_payment_message_by_id(bot: Bot, user_id: int, message_id: int) -> bool:
    deleted = await safe_delete_msg(bot, chat_id=user_id, msg_id=message_id)
    if (await asyncio.to_thread(db.get_last_payment_msg_id, user_id)) == message_id:
        (await asyncio.to_thread(db.set_last_payment_msg_id, user_id, None))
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
    is_admin = _is_admin(user_id)
    try:
        sent = await bot.send_message(
            chat_id=user_id,
            text=text,
            parse_mode="HTML",
            reply_markup=reply_markup,
            protect_content=False if is_admin else protect_content,
        )
        (await asyncio.to_thread(db.set_last_system_msg_id, user_id, sent.message_id))
        return sent.message_id
    except (TelegramForbiddenError, TelegramBadRequest):
        return None


# ======================== КЛАВИАТУРЫ ========================

def get_main_reply_keyboard(user_id: int) -> ReplyKeyboardMarkup:
    if _is_admin(user_id):
        return ReplyKeyboardMarkup(
            keyboard=[
                [KeyboardButton(text="📋 Каталог"), KeyboardButton(text="📑 Список анкет")],
                [KeyboardButton(text="➕ Добавить анкету"), KeyboardButton(text="✏️ Редактировать анкету")],
                [KeyboardButton(text="🗑 Удалить анкету"), KeyboardButton(text="📣 Рассылка")],
                [KeyboardButton(text="💳 Отправить карту"), KeyboardButton(text="⚙️ Шаблон карты")],
                [KeyboardButton(text="🎁 Донат"), KeyboardButton(text="⚙️ Шаблон доната")],
                [KeyboardButton(text="➕ Добавить клиента"), KeyboardButton(text="✅ Выдать полный доступ")],
                [KeyboardButton(text="⛔ Снять полный доступ"), KeyboardButton(text="🔓 Открыть 1 анкету")],
                [KeyboardButton(text="🔒 Закрыть 1 анкету"), KeyboardButton(text="👥 Пользователи")],
                [KeyboardButton(text="🕵️‍♂️ История ников"), KeyboardButton(text="📜 Журнал действий")],
                [KeyboardButton(text="🛠 Аудит анкет"), KeyboardButton(text="📊 Статус")],
                [KeyboardButton(text="💾 Бэкап БД"), KeyboardButton(text="📦 Бэкап фото в БД")],
                [KeyboardButton(text="🔄 Перехват прав"), KeyboardButton(text="🔙 Вернуть права")],
            ],
            resize_keyboard=True,
        )

    bottom_left_btn = (
        KeyboardButton(text="🎁 Донат")
        if _has_full_cached(user_id)
        else KeyboardButton(text="⭐️ Купить полный доступ")
    )

    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📋 Каталог"), KeyboardButton(text="🏙 Город")],
            [KeyboardButton(text="⭐️ Избранное"), KeyboardButton(text="🔎 Поиск по номеру")],
            [bottom_left_btn, KeyboardButton(text="✉️ Написать админу")],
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


def get_donate_input_keyboard() -> ReplyKeyboardMarkup:
    saved = get_saved_donate_template()
    rows: list[list[KeyboardButton]] = []
    if saved:
        rows.append([KeyboardButton(text="🎁 Отправить сохранённый донат")])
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
                InlineKeyboardButton(text="🔗 Изменить ТГ / ID", callback_data=f"edit_field:{profile_id}:tg_link"),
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
                InlineKeyboardButton(text="🛠 Аудит анкет", callback_data="stats:audit"),
            ],
        ]
    )


def format_profile_card_for_admin(profile: dict) -> str:
    pid = int(profile["id"])
    views_info = db.get_profile_views_summary(pid)
    uid_line = f"\n🆔 Telegram ID: <code>{profile['tg_user_id']}</code>" if profile.get("tg_user_id") else ""
    blob_tag = "✅ в БД" if profile.get("has_photo_blob") else "⚠️ только file_id"
    return (
        f"🛠 <b>Анкета #{pid}</b>\n"
        f"👤 Имя: <b>{profile.get('name') or '—'}</b>\n"
        f"📍 Город: <b>{profile.get('city') or '—'}</b>\n"
        f"🔗 ТГ: <code>{profile.get('tg_link') or '—'}</code>{uid_line}\n"
        f"🖼 Фото: <b>{blob_tag}</b>\n"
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


# ======================== КАРТОЧКА АНКЕТЫ, ИЗБРАННОЕ И ФИЛЬТР ПО ГОРОДУ ========================

def build_profile_keyboard_sync(
    profile: dict,
    user_id: int,
    can_view: bool,
    has_full: bool,
    is_fav: bool = False,
    filter_city: Optional[str] = None,
) -> InlineKeyboardMarkup:
    pid = int(profile["id"])

    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data=f"nav:prev:{pid}"),
            InlineKeyboardButton(text="🔎 Поиск", callback_data="search:prompt"),
            InlineKeyboardButton(text="Вперёд ➡️", callback_data=f"nav:next:{pid}"),
        ],
        [
            InlineKeyboardButton(
                text="⭐️ В избранном" if is_fav else "☆ В избранное",
                callback_data=f"fav:toggle:{pid}",
            ),
            InlineKeyboardButton(
                text=f"🏙 {filter_city} (сброс)" if filter_city else "🏙 Город",
                callback_data="city:reset" if filter_city else "city:menu",
            ),
        ],
    ]

    if can_view:
        tg_url = get_profile_contact_url_fast(profile)
        if tg_url:
            rows.append([
                InlineKeyboardButton(
                    text="📩 Написать девушке",
                    url=tg_url,
                )
            ])
        else:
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
        if not has_full:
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
            f"💳 Реквизиты для оплаты:\n\n"
            f"{copyable_block}\n\n"
            f"После перевода нажмите «Прислать чек / скриншот» или сразу отправьте фото/PDF чека в этот чат."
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
    (await asyncio.to_thread(db.set_last_payment_msg_id, user_id, sent.message_id))
    return sent.message_id


async def send_donate_to_user(bot: Bot, user_id: int, donate_text: str) -> int:
    await delete_payment_message_for_user(bot, user_id)
    await delete_previous_system_message(bot, user_id)
    copyable_block = format_copyable_card_text(donate_text)
    sent = await bot.send_message(
        chat_id=user_id,
        text=(
            f"🎁 Реквизиты для доната:\n\n"
            f"{copyable_block}\n\n"
            f"После перевода можете прикрепить чек или нажать «Я оплатил»."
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
    (await asyncio.to_thread(db.set_last_payment_msg_id, user_id, sent.message_id))
    return sent.message_id


def _pick_adjacent_profile_sync(
    current_id: Optional[int],
    direction: str,
    city: Optional[str],
) -> Optional[dict]:
    ids = _get_cached_catalog_ids(city=city)
    if not ids:
        return None
    if current_id is None or current_id not in ids:
        chosen_id = ids[0] if direction == "next" else ids[-1]
    else:
        idx = ids.index(current_id)
        chosen_id = ids[(idx + 1) % len(ids)] if direction == "next" else ids[(idx - 1) % len(ids)]
    return db.get_profile_by_id(chosen_id)


def _load_profile_render_context_sync(
    user_id: int,
    profile_id: int,
    filter_city: Optional[str],
    record_view: bool,
) -> tuple[int, bool, bool, str, bool]:
    ctx = db.record_profile_view_and_context(
        user_id=user_id,
        profile_id=profile_id,
        record_view=record_view,
    )
    ids = _get_cached_catalog_ids(city=filter_city)
    total = len(ids)
    pos_line = f"{ids.index(profile_id) + 1} из {total}" if total > 0 and profile_id in ids else ""
    return (
        int(ctx["views_count"]),
        bool(ctx["can_view"]),
        bool(ctx["has_full"]),
        pos_line,
        bool(ctx["is_fav"]),
    )


async def send_or_edit_profile(
    target: Message | CallbackQuery,
    bot: Bot,
    user_id: int,
    profile: Optional[dict],
    edit_existing: bool = False,
    replace_previous: bool = False,
) -> None:
    if isinstance(target, CallbackQuery):
        await safe_callback_answer(target)

    chat_id = target.message.chat.id if isinstance(target, CallbackQuery) and target.message else target.chat.id

    if not profile:
        await delete_previous_system_message(bot, user_id)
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

    _spawn_background(delete_previous_system_message(bot, user_id))

    profile_id = int(profile["id"])
    fast_state = await _aget_user_fast_state(user_id)
    filter_city = fast_state.get("filter_city")

    views_count, can_view, has_full, pos_line, is_fav = await asyncio.to_thread(
        _load_profile_render_context_sync,
        user_id,
        profile_id,
        filter_city,
        True,
    )

    kb = build_profile_keyboard_sync(
        profile=profile,
        user_id=user_id,
        can_view=can_view,
        has_full=has_full,
        is_fav=is_fav,
        filter_city=filter_city,
    )

    city_tag = f" [{filter_city}]" if filter_city else ""
    await log_client_activity(
        bot=bot,
        user_id=user_id,
        action_text=(
            f"👁 Анкета <b>#{profile_id}</b> "
            f"({html.escape(str(profile.get('name') or '—'))}, {html.escape(str(profile.get('city') or '—'))}{html.escape(city_tag)}) "
            f"#{views_count} | {'🔓' if can_view else '🔒'}"
        ),
        username=fast_state.get("username"),
        first_name=fast_state.get("first_name"),
    )

    cache_key = (profile_id, user_id, can_view, bool(is_fav))

    try:
        photo_media = await build_watermarked_media(
            bot=bot,
            file_id=profile["photo_file_id"],
            profile=profile,
            user_id=user_id,
            can_view=can_view,
            views_count=views_count,
            pos_line=pos_line,
            is_fav=is_fav,
        )
    except Exception:
        err_txt = f"⚠️ Фото анкеты <b>#{profile_id}</b> недоступно. Админу нужно заменить фото в анкете."
        if isinstance(target, CallbackQuery):
            await safe_callback_answer(target, "Фото анкеты недоступно, обратитесь к админу", show_alert=True)
        else:
            await send_single_system_message(bot, user_id, err_txt, reply_markup=get_main_reply_keyboard(user_id))
        return

    caption_text = _build_profile_caption(views_count=views_count, pos_line=pos_line)

    if isinstance(target, CallbackQuery) and edit_existing and target.message and target.message.photo:
        try:
            edited = await target.message.edit_media(
                media=InputMediaPhoto(media=photo_media, caption=caption_text, parse_mode="HTML"),
                reply_markup=kb,
            )
            if isinstance(edited, Message):
                _remember_sent_photo_file_id(cache_key, edited)
            (await asyncio.to_thread(db.set_last_catalog_msg_id, user_id, target.message.message_id))
            return
        except Exception:
            pass

    if replace_previous:
        await delete_previous_catalog_message(bot, user_id=user_id)

    with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
        sent = await bot.send_photo(
            chat_id=chat_id,
            photo=photo_media,
            caption=caption_text,
            parse_mode="HTML",
            reply_markup=kb,
            protect_content=True,
        )
        _remember_sent_photo_file_id(cache_key, sent)
        (await asyncio.to_thread(db.set_last_catalog_msg_id, user_id, sent.message_id))


async def refresh_user_active_profile_window(
    bot: Bot,
    user_id: int,
    priority_profile_id: Optional[int] = None,
) -> bool:
    _invalidate_user_fast_cache(user_id)
    win = (await asyncio.to_thread(db.get_user_window_state, user_id))
    cat_msg_id = win.get("last_catalog_msg_id")
    target_pid = priority_profile_id or win.get("last_viewed_profile_id")
    filter_city = win.get("filter_city")
    profile = (
        (await asyncio.to_thread(db.get_profile_by_id, int(target_pid)))
        if target_pid
        else (await asyncio.to_thread(_pick_adjacent_profile_sync, None, "next", city=filter_city))
    )
    if not profile:
        return False

    pid = int(profile["id"])
    views_count, can_view, has_full, pos_line, is_fav = await asyncio.to_thread(
        _load_profile_render_context_sync,
        user_id,
        pid,
        filter_city,
        False,
    )
    kb = build_profile_keyboard_sync(
        profile=profile,
        user_id=user_id,
        can_view=can_view,
        has_full=has_full,
        is_fav=is_fav,
        filter_city=filter_city,
    )
    cache_key = (pid, user_id, can_view, bool(is_fav))

    try:
        photo_media = await build_watermarked_media(
            bot=bot,
            file_id=profile["photo_file_id"],
            profile=profile,
            user_id=user_id,
            can_view=can_view,
            views_count=views_count,
            pos_line=pos_line,
            is_fav=is_fav,
        )
    except Exception:
        return False

    caption_text = _build_profile_caption(views_count=views_count, pos_line=pos_line)

    if cat_msg_id:
        try:
            edited = await bot.edit_message_media(
                chat_id=user_id,
                message_id=int(cat_msg_id),
                media=InputMediaPhoto(media=photo_media, caption=caption_text, parse_mode="HTML"),
                reply_markup=kb,
            )
            if isinstance(edited, Message):
                _remember_sent_photo_file_id(cache_key, edited)
            return True
        except Exception:
            await delete_previous_catalog_message(bot, user_id)

    try:
        sent = await bot.send_photo(
            chat_id=user_id,
            photo=photo_media,
            caption=caption_text,
            parse_mode="HTML",
            reply_markup=kb,
            protect_content=True,
        )
        _remember_sent_photo_file_id(cache_key, sent)
        (await asyncio.to_thread(db.set_last_catalog_msg_id, user_id, sent.message_id))
        return True
    except Exception:
        return False


async def _send_city_filter_menu(event: Message | CallbackQuery, bot: Bot, user_id: int) -> None:
    cities = (await asyncio.to_thread(db.get_cities_with_counts))
    current_city = (await asyncio.to_thread(db.get_user_filter_city, user_id))
    if not cities:
        await send_single_system_message(
            bot=bot,
            user_id=user_id,
            text="В каталоге пока нет анкет с указанным городом.",
            reply_markup=get_main_reply_keyboard(user_id),
            protect_content=True,
        )
        return

    rows: list[list[InlineKeyboardButton]] = []
    for idx, item in enumerate(cities[:20]):
        c_name = item["city"]
        cnt = item["cnt"]
        mark = "✅ " if current_city and current_city.lower() == c_name.lower() else ""
        btn = InlineKeyboardButton(text=f"{mark}{c_name} ({cnt})", callback_data=f"city:set:{idx}")
        if rows and len(rows[-1]) < 2:
            rows[-1].append(btn)
        else:
            rows.append([btn])

    if current_city:
        rows.append([InlineKeyboardButton(text="🔄 Сбросить фильтр (все города)", callback_data="city:reset")])

    active_txt = f"\nТекущий фильтр: <b>{html.escape(current_city)}</b>" if current_city else "\nСейчас показаны <b>все города</b>."
    await send_single_system_message(
        bot=bot,
        user_id=user_id,
        text=f"🏙 <b>Выберите город для листания каталога:</b>{active_txt}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        protect_content=True,
    )


async def _send_favorites_menu(bot: Bot, user_id: int) -> None:
    favs = (await asyncio.to_thread(db.get_user_favorites, user_id=user_id, limit=30))
    if not favs:
        await send_single_system_message(
            bot=bot,
            user_id=user_id,
            text="☆ <b>Избранное пока пусто.</b>\nНажмите «☆ В избранное» на карточке анкеты, чтобы сохранить её.",
            reply_markup=get_main_reply_keyboard(user_id),
            protect_content=True,
        )
        return

    lines = [f"⭐️ <b>Ваше избранное ({len(favs)}):</b>\n"]
    rows: list[list[InlineKeyboardButton]] = []
    for item in favs[:15]:
        pid = int(item["id"])
        lines.append(f"• <b>#{pid}</b> — {html.escape(str(item['name']))} ({html.escape(str(item['city']))})")
        btn = InlineKeyboardButton(text=f"#{pid} {item['name']}", callback_data=f"fav:open:{pid}")
        if rows and len(rows[-1]) < 2:
            rows[-1].append(btn)
        else:
            rows.append([btn])

    await send_single_system_message(
        bot=bot,
        user_id=user_id,
        text="\n".join(lines),
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        protect_content=True,
    )


async def notify_admins(
    bot: Bot,
    text: str,
    exclude_user_id: Optional[int] = None,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    topic_user_id: Optional[int] = None,
    topic_username: Optional[str] = None,
    topic_first_name: Optional[str] = None,
    photo_file_id: Optional[str] = None,
    document_file_id: Optional[str] = None,
    force_dm_if_no_topic: bool = True,
) -> None:
    sent_to_topic = False
    if topic_user_id:
        sent_to_topic = await send_to_user_topic(
            bot=bot,
            user_id=topic_user_id,
            text=text,
            reply_markup=reply_markup,
            photo_file_id=photo_file_id,
            document_file_id=document_file_id,
            username=topic_username,
            first_name=topic_first_name,
        )

    if sent_to_topic:
        return
    if topic_user_id and get_admin_forum_id() and not force_dm_if_no_topic:
        return

    for admin_id in get_notified_admin_ids():
        if exclude_user_id and admin_id == exclude_user_id:
            continue
        if admin_id == get_admin_forum_id():
            continue
        try:
            if photo_file_id:
                await bot.send_photo(
                    chat_id=admin_id,
                    photo=photo_file_id,
                    caption=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            elif document_file_id:
                await bot.send_document(
                    chat_id=admin_id,
                    document=document_file_id,
                    caption=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            else:
                await bot.send_message(
                    chat_id=admin_id,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
        except Exception as exc:
            logger.warning("Не удалось отправить уведомление админу %s: %s", admin_id, exc)
            if admin_id == PRIMARY_ADMIN_ID and BACKUP_ADMIN_ID and db.get_active_admin_id() != BACKUP_ADMIN_ID:
                (await asyncio.to_thread(db.failover_to_backup))
                _ADMIN_CACHE.clear()
                with contextlib.suppress(Exception):
                    await bot.send_message(
                        chat_id=BACKUP_ADMIN_ID,
                        text=f"⚠️ Основной админ недоступен, права переведены на резервного.\n\n{text}",
                        parse_mode="HTML",
                        reply_markup=reply_markup,
                    )


class ClientActionLogMiddleware(BaseMiddleware):
    CALLBACK_LABELS = {
        "send_receipt:start": "📎 Чек / скриншот",
        "pay_done_notify": "✅ Я оплатил",
        "search:prompt": "🔎 Поиск",
        "city:menu": "🏙 Выбор города",
        "city:reset": "🔄 Сброс города",
    }

    def _callback_label(self, data: str) -> Optional[str]:
        if data in self.CALLBACK_LABELS:
            return self.CALLBACK_LABELS[data]
        parts = data.split(":")
        if parts[0] == "fav" and len(parts) >= 3:
            if parts[1] == "toggle":
                return f"⭐️ Избранное #{parts[2]}"
            if parts[1] == "open":
                return f"⭐️ Открыл из избранного #{parts[2]}"
        if parts[0] == "city" and parts[1] == "set":
            return "🏙 Выбрал город"
        if parts[0] == "buy_contact":
            if len(parts) >= 3 and parts[1] == "one":
                return f"🔓 Запрос контакта #{parts[2]}"
            return "💳 Запрос покупки доступа"
        if parts[0] == "nav" and len(parts) >= 2:
            direction = "вперёд" if parts[1] == "next" else "назад" if parts[1] == "prev" else parts[1]
            cur = f" с #{parts[2]}" if len(parts) >= 3 and parts[2].isdigit() else ""
            return f"📋 Листает ({direction}{cur})"
        if parts[0] == "msg_admin":
            return "✉️ Связь с админом"
        if parts[0] == "vip_check":
            return "🔄 Проверка доступа"
        return None

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        user = data.get("event_from_user")
        bot: Optional[Bot] = data.get("bot") or getattr(event, "bot", None)
        label = None

        if user:
            await _aprefetch_access(int(user.id))

        if user and bot and not _is_admin(int(user.id)):
            if isinstance(event, CallbackQuery) and event.data:
                label = self._callback_label(event.data)
            elif isinstance(event, Message) and event.chat.type == "private" and event.text:
                txt = event.text.strip()
                msg_labels = {
                    "📋 Каталог": "📋 Каталог",
                    "🏙 Город": "🏙 Город",
                    "⭐️ Избранное": "⭐️ Избранное",
                    "🔎 Поиск по номеру": "🔎 Поиск по номеру",
                    "⭐️ Купить полный доступ": "⭐️ Купить полный доступ",
                    "💳 Купить доступ": "💳 Купить доступ",
                    "🎁 Донат": "🎁 Донат",
                    "✉️ Написать админу": "✉️ Написать админу",
                    "✉️ Написать администратору": "✉️ Написать админу",
                    "✉️ Связь с админом": "✉️ Связь с админом",
                    "❌ Отмена": "↩️ Отмена",
                }
                label = msg_labels.get(txt)

            if label:
                await log_client_activity(
                    bot=bot,
                    user_id=int(user.id),
                    action_text=html.escape(label),
                    username=getattr(user, "username", None),
                    first_name=getattr(user, "first_name", None),
                )

        return await handler(event, data)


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


dp = Dispatcher()
# ВАЖНО: антифлуд идёт ПЕРВЫМ, иначе спам-события сначала плодят логи/сообщения в форум и только потом отбрасываются
dp.message.middleware(AntiFloodMiddleware(rate_limit=0.55, burst_limit=8, ban_seconds=15.0))
dp.callback_query.middleware(AntiFloodMiddleware(rate_limit=0.35, burst_limit=10, ban_seconds=15.0))
dp.message.middleware(ClientActionLogMiddleware())
dp.callback_query.middleware(ClientActionLogMiddleware())


# ======================== ПРИВЯЗКА ФОРУМА И ДОСТУПОВ ========================

@dp.message(Command("set_forum"))
async def cmd_set_forum(message: Message, command: CommandObject) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    args = (command.args or "").strip()
    if args:
        try:
            fid = int(args)
        except ValueError:
            await message.answer("ID супергруппы должен быть числом (например: <code>-1005772900733</code>).", parse_mode="HTML")
            return
        (await asyncio.to_thread(db.set_admin_forum_id, fid))
        await message.answer(f"✅ Супергруппа с топиками привязана: <code>{fid}</code>", parse_mode="HTML")
        return

    if message.chat.type in {"group", "supergroup"}:
        (await asyncio.to_thread(db.set_admin_forum_id, message.chat.id))
        await message.answer(
            f"✅ Эта супергруппа привязана как форум для топиков клиентов: <code>{message.chat.id}</code>",
            parse_mode="HTML",
        )
        return

    cur_forum = get_admin_forum_id()
    await message.answer(
        f"🗂 <b>Настройки форума топиков</b>\n"
        f"Текущий ID группы: <code>{cur_forum or 'не задан'}</code>\n\n"
        f"Чтобы привязать: отправьте <code>/set_forum -1005772900733</code> или напишите <code>/set_forum</code> прямо в нужной супергруппе.",
        parse_mode="HTML",
    )


@dp.message(Command("set_vip_channel"))
async def cmd_set_vip_channel(message: Message, command: CommandObject) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    args = (command.args or "").strip().split()
    if not args:
        cur_id = get_vip_channel_id()
        await message.answer(
            f"🔐 <b>Проверка по каналу</b>\n"
            f"ID канала: <code>{cur_id or 'не задан (отключена)'}</code>\n\n"
            f"Задать ID: <code>/set_vip_channel -1001234567890</code> или <code>/set_vip_channel 0</code> для отключения.",
            parse_mode="HTML",
        )
        return

    try:
        ch_id = int(args[0])
    except ValueError:
        await message.answer("ID канала должен быть числом (например: <code>-1001234567890</code> или <code>0</code>).", parse_mode="HTML")
        return

    (await asyncio.to_thread(db.set_vip_channel_id, ch_id))
    _VIP_CHANNEL_ID_CACHE.clear()
    _VIP_MEMBER_CACHE.clear()
    kb = get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None
    await message.answer(
        f"✅ Настройка проверки по каналу обновлена: <code>{ch_id}</code>",
        parse_mode="HTML",
        reply_markup=kb,
    )


@dp.callback_query(F.data.startswith("vip_check:"))
async def cb_vip_recheck(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if not user or not callback.data:
        return
    start_arg = callback.data.split(":", maxsplit=1)[1].strip().lstrip("#")
    if not await is_user_in_vip_channel(bot=bot, user_id=user.id, force_recheck=True):
        await safe_callback_answer(callback, "Доступ пока не открыт.", show_alert=True)
        return

    await safe_callback_answer(callback, "Доступ подтверждён!")
    await delete_previous_system_message(bot, user.id)
    with contextlib.suppress(Exception):
        await bot.send_message(
            chat_id=user.id,
            text="✅ Доступ открыт. Главное меню активировано:",
            reply_markup=get_main_reply_keyboard(user.id),
            protect_content=True,
        )

    filter_city = (await asyncio.to_thread(db.get_user_filter_city, user.id))
    profile = (
        (await asyncio.to_thread(db.get_profile_by_id, int(start_arg)))
        if start_arg.isdigit()
        else (await asyncio.to_thread(_pick_adjacent_profile_sync, current_id=None, direction="next", city=filter_city))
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

    if message.chat.type in {"group", "supergroup"}:
        if _is_admin(message.from_user.id):
            await message.reply("Действие отменено.")
        return

    if _is_admin(message.from_user.id):
        await message.answer("Действие отменено.", reply_markup=get_main_reply_keyboard(message.from_user.id))
        return

    _spawn_background(delete_user_message_silently(message))
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return
    filter_city = (await asyncio.to_thread(db.get_user_filter_city, message.from_user.id))
    last_pid = (await asyncio.to_thread(db.get_last_viewed_profile_id, message.from_user.id))
    profile = (
        (await asyncio.to_thread(db.get_profile_by_id, last_pid))
        if last_pid
        else (await asyncio.to_thread(_pick_adjacent_profile_sync, None, "next", city=filter_city))
    )
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== СТАРТ, НАВИГАЦИЯ, ГОРОД И ИЗБРАННОЕ ========================

@dp.message(Command("start"))
async def cmd_start(message: Message, command: CommandObject, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    user = message.from_user
    if not user or message.chat.type != "private":
        return

    _spawn_background(delete_user_message_silently(message))
    _invalidate_user_fast_cache(user.id)

    is_new, profile_changed = (await asyncio.to_thread(db.upsert_user, user_id=user.id, username=user.username, first_name=user.first_name))
    args = (command.args or "").strip().lstrip("#")

    if not _is_admin(user.id):
        if profile_changed:
            await sync_user_topic_title_if_changed(
                bot=bot,
                user_id=user.id,
                username=user.username,
                first_name=user.first_name,
            )

        if is_new:
            nick = f"@{user.username}" if user.username else "без юзернейма"
            full_name = user.full_name or "—"
            has_full = _has_full_cached(user.id)
            prepaid_tag = " (⭐️ уже в VIP)" if has_full else (" (✅ уже в базе)" if _has_any_paid_access_cached(user.id) else "")
            start_tag = f"\nПараметр запуска: <code>#{html.escape(args)}</code>" if args else ""
            quick_rows: list[list[InlineKeyboardButton]] = []
            if has_full:
                quick_rows.append([
                    InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user.id}"),
                    InlineKeyboardButton(text="⛔ Снять доступ", callback_data=f"adm_revoke:{user.id}"),
                ])
            else:
                quick_rows.append([
                    InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{user.id}"),
                    InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{user.id}"),
                ])
                quick_rows.append([
                    InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user.id}"),
                ])
            quick_rows.append([InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user.id}")])
            quick_kb = InlineKeyboardMarkup(inline_keyboard=quick_rows)
            await notify_admins(
                bot,
                f"🆕 <b>Новый пользователь в боте{prepaid_tag}</b>\n"
                f"ID: <code>{user.id}</code>\n"
                f"Имя: {html.escape(full_name)}\n"
                f"Ник: {html.escape(nick)}{start_tag}",
                exclude_user_id=user.id,
                reply_markup=quick_kb,
                topic_user_id=user.id,
                topic_username=user.username,
                topic_first_name=user.first_name,
            )
        else:
            arg_info = f" по #{html.escape(args)}" if args else ""
            await log_client_activity(
                bot=bot,
                user_id=user.id,
                action_text=f"🚀 Старт{arg_info}",
                username=user.username,
                first_name=user.first_name,
            )

    if not await ensure_vip_access_or_deny(message, bot=bot, start_arg=args):
        return

    if _is_admin(user.id):
        await bot.send_message(
            chat_id=message.chat.id,
            text="Панель администратора активна:",
            reply_markup=get_main_reply_keyboard(user.id),
        )
    else:
        with contextlib.suppress(Exception):
            await bot.send_message(
                chat_id=user.id,
                text="✅ Главное меню активно:",
                reply_markup=get_main_reply_keyboard(user.id),
                protect_content=True,
            )

    if args.isdigit():
        profile = (await asyncio.to_thread(db.get_profile_by_id, int(args)))
        await send_or_edit_profile(
            message,
            bot=bot,
            user_id=user.id,
            profile=profile,
            edit_existing=False,
            replace_previous=True,
        )
        return

    filter_city = (await asyncio.to_thread(db.get_user_filter_city, user.id))
    first_profile = (await asyncio.to_thread(_pick_adjacent_profile_sync, current_id=None, direction="next", city=filter_city))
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
    if not message.from_user or message.chat.type != "private":
        return
    _spawn_background(delete_user_message_silently(message))
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return

    filter_city = (await asyncio.to_thread(db.get_user_filter_city, message.from_user.id))
    first_profile = (await asyncio.to_thread(_pick_adjacent_profile_sync, current_id=None, direction="next", city=filter_city))
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=first_profile,
        edit_existing=False,
        replace_previous=True,
    )


@dp.message(F.text == "🏙 Город")
async def btn_city_filter(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    if not message.from_user or message.chat.type != "private":
        return
    _spawn_background(delete_user_message_silently(message))
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return
    await _send_city_filter_menu(message, bot=bot, user_id=message.from_user.id)


@dp.callback_query(F.data == "city:menu")
async def cb_city_menu(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user:
        return
    await safe_callback_answer(callback)
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return
    await _send_city_filter_menu(callback, bot=bot, user_id=callback.from_user.id)


@dp.callback_query(F.data.startswith("city:set:"))
async def cb_city_set(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not callback.data:
        return
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return
    idx_str = callback.data.split(":", maxsplit=2)[2]
    cities = (await asyncio.to_thread(db.get_cities_with_counts))
    if not idx_str.isdigit() or int(idx_str) >= len(cities):
        await safe_callback_answer(callback, "Город не найден", show_alert=True)
        return
    chosen_city = cities[int(idx_str)]["city"]
    (await asyncio.to_thread(db.set_user_filter_city, callback.from_user.id, chosen_city))
    _invalidate_user_fast_cache(callback.from_user.id)
    await safe_callback_answer(callback, f"Город: {chosen_city}")
    first_in_city = (await asyncio.to_thread(_pick_adjacent_profile_sync, current_id=None, direction="next", city=chosen_city))
    await send_or_edit_profile(
        callback,
        bot=bot,
        user_id=callback.from_user.id,
        profile=first_in_city,
        edit_existing=False,
        replace_previous=True,
    )


@dp.callback_query(F.data == "city:reset")
async def cb_city_reset(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user:
        return
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return
    (await asyncio.to_thread(db.set_user_filter_city, callback.from_user.id, None))
    _invalidate_user_fast_cache(callback.from_user.id)
    await safe_callback_answer(callback, "Фильтр по городу сброшен")
    cur_pid = (await asyncio.to_thread(db.get_last_viewed_profile_id, callback.from_user.id))
    prof = (await asyncio.to_thread(db.get_profile_by_id, cur_pid)) if cur_pid else (await asyncio.to_thread(_pick_adjacent_profile_sync, None, "next", city=None))
    await send_or_edit_profile(
        callback,
        bot=bot,
        user_id=callback.from_user.id,
        profile=prof,
        edit_existing=True,
    )


@dp.message(F.text == "⭐️ Избранное")
async def btn_favorites(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    if not message.from_user or message.chat.type != "private":
        return
    _spawn_background(delete_user_message_silently(message))
    if not await ensure_vip_access_or_deny(message, bot=bot):
        return
    await _send_favorites_menu(bot=bot, user_id=message.from_user.id)


@dp.callback_query(F.data.startswith("fav:"))
async def cb_favorites_action(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not callback.data:
        return
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return
    parts = callback.data.split(":")
    if len(parts) != 3 or not parts[2].isdigit():
        await safe_callback_answer(callback)
        return
    action = parts[1]
    pid = int(parts[2])
    uid = callback.from_user.id

    if action == "toggle":
        added = (await asyncio.to_thread(db.toggle_favorite, user_id=uid, profile_id=pid))
        await safe_callback_answer(
            callback,
            "Добавлено в избранное" if added else "Удалено из избранного",
            show_alert=False,
        )
        prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
        if prof:
            await send_or_edit_profile(callback, bot=bot, user_id=uid, profile=prof, edit_existing=True)
    elif action == "open":
        prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
        await send_or_edit_profile(callback, bot=bot, user_id=uid, profile=prof, edit_existing=False, replace_previous=True)


@dp.callback_query(F.data.startswith("nav:"))
async def cb_navigate(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not callback.data:
        return
    await safe_callback_answer(callback)
    if not await ensure_vip_access_or_deny(callback, bot=bot):
        return

    parts = callback.data.split(":")
    if len(parts) != 3:
        return
    _, direction, current_id_str = parts
    current_id = int(current_id_str) if current_id_str.isdigit() else None
    fast_state = await _aget_user_fast_state(callback.from_user.id)
    filter_city = fast_state.get("filter_city")
    next_profile = await asyncio.to_thread(
        _pick_adjacent_profile_sync,
        current_id,
        direction,
        filter_city,
    )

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
        _spawn_background(delete_user_message_silently(event))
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
    _spawn_background(delete_user_message_silently(message))
    if not await ensure_vip_access_or_deny(message, bot=bot):
        await state.clear()
        return

    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await log_client_activity(
            bot=bot,
            user_id=message.from_user.id,
            action_text=f"🔎 Некорректный номер: <code>{html.escape(raw[:40])}</code>",
            username=message.from_user.username,
            first_name=message.from_user.first_name,
        )
        await send_single_system_message(
            bot=bot,
            user_id=message.from_user.id,
            text="Номер должен быть целым числом. Введите номер или нажмите «❌ Отмена».",
            reply_markup=get_cancel_keyboard(),
            protect_content=True,
        )
        return

    await state.clear()
    num = int(raw)
    await log_client_activity(
        bot=bot,
        user_id=message.from_user.id,
        action_text=f"🔎 Поиск <b>#{num}</b>",
        username=message.from_user.username,
        first_name=message.from_user.first_name,
    )
    profile = (await asyncio.to_thread(db.get_profile_by_id, num))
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
    _spawn_background(delete_user_message_silently(message))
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
    profile = (await asyncio.to_thread(db.get_profile_by_id, int(args)))
    await send_or_edit_profile(
        message,
        bot=bot,
        user_id=message.from_user.id,
        profile=profile,
        edit_existing=False,
        replace_previous=True,
    )


# ======================== ПОКУПКА КОНТАКТА, ДОНАТ ОТ КЛИЕНТА, ЧЕК И ПОЛНЫЙ ДОСТУП ========================

def _build_admin_payment_review_keyboard(
    user_id: int,
    last_pid: Optional[int],
    payment_msg_id: Optional[int] = None,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if not _has_full_cached(user_id):
        rows.append([InlineKeyboardButton(text="✅ Выдать полный доступ", callback_data=f"adm_grant:{user_id}")])
    if last_pid and not db.can_view_contact(user_id, last_pid):
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{last_pid}",
                callback_data=f"adm_contact_one:{user_id}:{last_pid}",
            )
        ])
    del_cb = f"adm_del_card:{user_id}:{payment_msg_id}" if payment_msg_id else f"adm_del_card:{user_id}"
    rows.append([
        InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user_id}"),
        InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user_id}"),
    ])
    if payment_msg_id:
        rows.append([InlineKeyboardButton(text="🗑 Удалить сообщение у клиента", callback_data=del_cb)])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def _forward_receipt_to_admins(message: Message, bot: Bot) -> bool:
    user = message.from_user
    if not user:
        return False

    _, profile_changed = (await asyncio.to_thread(db.upsert_user, user.id, user.username, user.first_name))
    _invalidate_user_fast_cache(user.id)
    if profile_changed:
        await sync_user_topic_title_if_changed(bot=bot, user_id=user.id, username=user.username, first_name=user.first_name)

    nick = f"@{user.username}" if user.username else "без юзернейма"
    last_pid = (await asyncio.to_thread(db.get_last_viewed_profile_id, user.id))
    pay_msg_id = (await asyncio.to_thread(db.get_last_payment_msg_id, user.id))
    review_kb = (await asyncio.to_thread(_build_admin_payment_review_keyboard, user.id, last_pid, payment_msg_id=pay_msg_id))
    caption_user = (message.caption or "").strip()
    extra_caption = f"\nКомментарий: {html.escape(caption_user)}" if caption_user else ""

    header = (
        f"🧾 <b>Чек / подтверждение оплаты от клиента</b>\n"
        f"ID: <code>{user.id}</code> ({nick})\n"
        f"Открытая анкета: <b>#{last_pid or '—'}</b>{extra_caption}"
    )

    if message.photo:
        file_id = message.photo[-1].file_id
        await notify_admins(
            bot,
            text=header,
            reply_markup=review_kb,
            topic_user_id=user.id,
            topic_username=user.username,
            topic_first_name=user.first_name,
            photo_file_id=file_id,
        )
        return True

    if message.document:
        file_id = message.document.file_id
        await notify_admins(
            bot,
            text=header,
            reply_markup=review_kb,
            topic_user_id=user.id,
            topic_username=user.username,
            topic_first_name=user.first_name,
            document_file_id=file_id,
        )
        return True

    return False


@dp.message(F.chat.type == "private", F.text == "🎁 Донат", ~F.from_user.id.func(db.can_manage_catalog_and_access))
async def client_request_donate(message: Message, bot: Bot) -> None:
    user = message.from_user
    if not user:
        return
    _spawn_background(delete_user_message_silently(message))

    _, profile_changed = (await asyncio.to_thread(db.upsert_user, user.id, user.username, user.first_name))
    _invalidate_user_fast_cache(user.id)
    if profile_changed:
        await sync_user_topic_title_if_changed(bot=bot, user_id=user.id, username=user.username, first_name=user.first_name)

    nick = f"@{user.username}" if user.username else "без юзернейма"
    full_name = user.full_name or "—"
    saved_donate = get_saved_donate_template()

    if saved_donate:
        msg_id = await send_donate_to_user(bot=bot, user_id=user.id, donate_text=saved_donate)
        manage_kb = _build_card_admin_keyboard(user_id=user.id, payment_msg_id=msg_id)
        await notify_admins(
            bot,
            f"🎁 <b>Клиент нажал «Донат» — реквизиты выданы автоматически</b>\n"
            f"ID: <code>{user.id}</code>\n"
            f"Имя: {html.escape(full_name)}\n"
            f"Ник: {html.escape(nick)}\n"
            f"Сообщение в чате клиента: <code>{msg_id}</code>",
            reply_markup=manage_kb,
            topic_user_id=user.id,
            topic_username=user.username,
            topic_first_name=user.first_name,
        )
        return

    req_kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🎁 Отправить донат", callback_data=f"adm_donate:{user.id}"),
                InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user.id}"),
            ]
        ]
    )
    await notify_admins(
        bot,
        f"🎁 <b>Запрос реквизитов для доната от VIP-клиента</b>\n"
        f"ID: <code>{user.id}</code>\n"
        f"Имя: {html.escape(full_name)}\n"
        f"Ник: {html.escape(nick)}",
        reply_markup=req_kb,
        topic_user_id=user.id,
        topic_username=user.username,
        topic_first_name=user.first_name,
    )
    has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
    user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="🎁 <b>Запрос на реквизиты для доната передан администратору!</b>\nОжидайте сообщение в этом чате.",
        reply_markup=user_kb,
        protect_content=True,
    )


@dp.message(F.text.in_({"⭐️ Купить полный доступ", "💳 Купить доступ"}))
@dp.callback_query(F.data.startswith("buy_contact:"))
async def user_request_contact_purchase(event: Message | CallbackQuery, bot: Bot) -> None:
    user = event.from_user
    if not user:
        return
    if isinstance(event, Message):
        _spawn_background(delete_user_message_silently(event))

    _, profile_changed = (await asyncio.to_thread(db.upsert_user, user.id, user.username, user.first_name))
    _invalidate_user_fast_cache(user.id)
    if profile_changed:
        await sync_user_topic_title_if_changed(bot=bot, user_id=user.id, username=user.username, first_name=user.first_name)

    mode = "full"
    profile_id: Optional[int] = None
    if isinstance(event, CallbackQuery) and event.data:
        parts = event.data.split(":")
        if len(parts) >= 2 and parts[1] in {"full", "one"}:
            mode = parts[1]
        if len(parts) == 3 and parts[2].isdigit():
            profile_id = int(parts[2])

    has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
    if _has_full_cached(user.id) or (has_access and mode == "full"):
        msg = "У вас уже есть VIP / полный доступ ко всем анкетам."
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, msg, show_alert=True)
        else:
            await send_single_system_message(bot, user.id, f"✅ {msg}", reply_markup=get_main_reply_keyboard(user.id))
        return

    if has_access and mode == "one" and profile_id and (await asyncio.to_thread(db.can_view_contact, user.id, profile_id)):
        msg = f"Контакт анкеты #{profile_id} у вас уже открыт!"
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, msg, show_alert=True)
        else:
            await send_single_system_message(bot, user.id, msg, reply_markup=get_main_reply_keyboard(user.id))
        return

    if isinstance(event, CallbackQuery):
        await safe_callback_answer(event, "Заявка отправлена")

    nick = f"@{user.username}" if user.username else "без юзернейма"
    full_name = user.full_name or "—"
    pay_msg_id = (await asyncio.to_thread(db.get_last_payment_msg_id, user.id))
    del_cb = f"adm_del_card:{user.id}:{pay_msg_id}" if pay_msg_id else f"adm_del_card:{user.id}"

    if mode == "one" and profile_id:
        prof = (await asyncio.to_thread(db.get_profile_by_id, profile_id))
        prof_desc = f"<b>#{profile_id} ({prof['name']}, {prof['city']})</b>" if prof else f"<b>#{profile_id}</b>"
        title = f"🔓 <b>Запрос на покупку КОНТАКТА анкеты {prof_desc}</b>"
    else:
        title = "⭐️ <b>Запрос на покупку ПОЛНОГО ДОСТУПА ко всем анкетам</b>"

    rows: list[list[InlineKeyboardButton]] = []
    if not _has_full_cached(user.id):
        rows.append([
            InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{user.id}"),
            InlineKeyboardButton(text="✅ Выдать полный доступ", callback_data=f"adm_grant:{user.id}"),
        ])
    if profile_id and not (await asyncio.to_thread(db.can_view_contact, user.id, profile_id)):
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{profile_id}",
                callback_data=f"adm_contact_one:{user.id}:{profile_id}",
            )
        ])
    rows.append([
        InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user.id}"),
        InlineKeyboardButton(text="💬 Написать", callback_data=f"adm_reply:{user.id}"),
    ])
    if pay_msg_id:
        rows.append([InlineKeyboardButton(text="🗑 Удалить сообщение у клиента", callback_data=del_cb)])

    await notify_admins(
        bot,
        f"{title}\n"
        f"ID: <code>{user.id}</code>\n"
        f"Имя: {html.escape(full_name)}\n"
        f"Ник: {html.escape(nick)}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
        topic_user_id=user.id,
        topic_username=user.username,
        topic_first_name=user.first_name,
    )

    reply_text = (
        "⏳ <b>Заявка на покупку доступа отправлена администратору!</b>\n"
        "Ожидайте реквизиты для оплаты. После одобрения доступ откроется автоматически."
    )
    user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text=reply_text,
        reply_markup=user_kb,
        protect_content=True,
    )


@dp.callback_query(F.data == "send_receipt:start")
async def cb_start_send_receipt(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = callback.from_user
    if not user:
        return
    await safe_callback_answer(callback)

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

    _spawn_background(delete_user_message_silently(message))

    if not message.photo and not message.document:
        await log_client_activity(
            bot=bot,
            user_id=user.id,
            action_text=f"🧾 Текст вместо чека: <code>{html.escape((message.text or '')[:80])}</code>",
            username=message.from_user.username,
            first_name=message.from_user.first_name,
        )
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
    has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
    user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="✅ <b>Чек отправлен администратору на проверку!</b>\nКак только оплата подтвердится, доступ откроется автоматически.",
        reply_markup=user_kb,
        protect_content=True,
    )


@dp.callback_query(F.data == "pay_done_notify")
async def user_paid_notify(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if not user:
        return
    await safe_callback_answer(callback, "Уведомление отправлено")
    nick = f"@{user.username}" if user.username else "без юзернейма"
    last_pid = (await asyncio.to_thread(db.get_last_viewed_profile_id, user.id))
    pay_msg_id = (await asyncio.to_thread(db.get_last_payment_msg_id, user.id))
    review_kb = (await asyncio.to_thread(_build_admin_payment_review_keyboard, user.id, last_pid, payment_msg_id=pay_msg_id))

    await notify_admins(
        bot,
        f"💸 <b>Пользователь нажал «Я оплатил»</b>\n"
        f"ID: <code>{user.id}</code> ({nick})\n"
        f"Последняя открытая анкета: <b>#{last_pid or '—'}</b>\n"
        f"Проверьте поступление и откройте доступ:",
        reply_markup=review_kb,
        topic_user_id=user.id,
        topic_username=user.username,
        topic_first_name=user.first_name,
    )
    has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
    user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="⏳ <b>Уведомление об оплате передано администратору.</b>\nПри желании можете также прикрепить скриншот чека прямо в этот чат.",
        reply_markup=user_kb,
        protect_content=True,
    )


# ======================== СВЯЗЬ С АДМИНОМ И ТОПИКИ ========================

@dp.message(F.text.in_({"✉️ Написать админу", "✉️ Написать администратору", "✉️ Связь с админом"}))
@dp.callback_query(F.data.startswith("msg_admin:"))
async def start_msg_admin(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = event.from_user
    if not user:
        return
    if isinstance(event, Message):
        _spawn_background(delete_user_message_silently(event))
    else:
        await safe_callback_answer(event)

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

    _spawn_background(delete_user_message_silently(message))

    _, profile_changed = (await asyncio.to_thread(db.upsert_user, message.from_user.id, message.from_user.username, message.from_user.first_name))
    _invalidate_user_fast_cache(message.from_user.id)
    if profile_changed:
        await sync_user_topic_title_if_changed(
            bot=bot,
            user_id=message.from_user.id,
            username=message.from_user.username,
            first_name=message.from_user.first_name,
        )

    nick = f"@{message.from_user.username}" if message.from_user.username else "без юзернейма"
    profile_id = data.get("profile_id") or (await asyncio.to_thread(db.get_last_viewed_profile_id, message.from_user.id))
    context_line = f"📋 Анкета: <b>#{profile_id}</b>\n" if profile_id else ""

    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                text="💬 Ответить",
                callback_data=f"adm_reply:{message.from_user.id}:{profile_id or 0}",
            ),
            InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{message.from_user.id}"),
        ]
    ]
    if not _has_full_cached(message.from_user.id):
        rows.append([
            InlineKeyboardButton(text="💳 Отправить карту", callback_data=f"adm_card:{message.from_user.id}"),
            InlineKeyboardButton(text="✅ Полный доступ", callback_data=f"adm_grant:{message.from_user.id}"),
        ])
    if profile_id and not (await asyncio.to_thread(db.can_view_contact, message.from_user.id, int(profile_id))):
        rows.append([
            InlineKeyboardButton(
                text=f"🔓 Открыть контакт #{profile_id}",
                callback_data=f"adm_contact_one:{message.from_user.id}:{profile_id}",
            )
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
            topic_user_id=message.from_user.id,
            topic_username=message.from_user.username,
            topic_first_name=message.from_user.first_name,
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

    has_access = await is_user_in_vip_channel(bot=bot, user_id=message.from_user.id)
    user_kb = get_main_reply_keyboard(message.from_user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=message.from_user.id,
        text="✅ Передано администратору. Ответ придёт прямо в этот бот.",
        reply_markup=user_kb,
        protect_content=True,
    )


@dp.callback_query(F.data.startswith("adm_reply:"))
async def cb_admin_reply_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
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
        cancel_kb = get_cancel_keyboard() if callback.message.chat.type == "private" else None
        await callback.message.answer(
            f"Введите текст ответа для пользователя <code>{target_id_str}</code>:",
            parse_mode="HTML",
            reply_markup=cancel_kb,
        )


@dp.message(AdminReplyFSM.text)
async def fsm_admin_reply_send(message: Message, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    await state.clear()
    if not message.from_user or not _is_admin(message.from_user.id) or not message.text:
        return
    target_id = int(data["target_user_id"])
    prof_id = int(data.get("profile_id") or 0)

    if _is_payment_card_message(message.text):
        msg_id = await send_card_to_user(bot=bot, user_id=target_id, card_text=message.text)
        await message.answer(
            f"✅ Реквизиты отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
        return

    header = f"💬 <b>Ответ администратора (Анкета #{prof_id}):</b>\n" if prof_id else "💬 <b>Ответ администратора:</b>\n"
    has_access = await is_user_in_vip_channel(bot=bot, user_id=target_id)
    target_kb = get_main_reply_keyboard(target_id) if has_access else get_no_access_reply_keyboard()

    try:
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text=f"{header}{html.escape(message.text)}",
            reply_markup=target_kb,
            protect_content=True,
        )
        await message.answer(
            f"✅ Ответ отправлен пользователю <code>{target_id}</code>.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
    except Exception as exc:
        await message.answer(
            f"Не удалось отправить сообщение: {exc}",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )


@dp.message(Command("reply"))
async def cmd_admin_reply(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    args = (command.args or "").strip().split(maxsplit=1)
    if len(args) < 2 or not args[0].isdigit():
        await message.answer("Формат: <code>/reply user_id текст ответа</code>", parse_mode="HTML")
        return
    target_id = int(args[0])
    raw_text = args[1]
    if _is_payment_card_message(raw_text):
        msg_id = await send_card_to_user(bot=bot, user_id=target_id, card_text=raw_text)
        await message.answer(f"✅ Реквизиты отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).", parse_mode="HTML")
        return

    reply_text = html.escape(raw_text)
    has_access = await is_user_in_vip_channel(bot=bot, user_id=target_id)
    target_kb = get_main_reply_keyboard(target_id) if has_access else get_no_access_reply_keyboard()
    try:
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text=f"💬 <b>Ответ администратора:</b>\n{reply_text}",
            reply_markup=target_kb,
            protect_content=True,
        )
        await message.answer(f"✅ Ответ отправлен пользователю <code>{target_id}</code>.", parse_mode="HTML")
    except Exception as exc:
        await message.answer(f"Не удалось отправить сообщение: {exc}")


@dp.callback_query(F.data.startswith(("adm_topic_close:", "adm_topic_open:")))
async def cb_admin_toggle_topic(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    action, uid_str = callback.data.split(":", maxsplit=1)
    if not uid_str.isdigit():
        return
    uid = int(uid_str)
    topic_info = (await asyncio.to_thread(db.get_any_user_topic, uid))
    if not topic_info:
        await safe_callback_answer(callback, "Топик клиента не найден", show_alert=True)
        return
    forum_id, thread_id = topic_info
    try:
        if action == "adm_topic_close":
            await bot.close_forum_topic(chat_id=forum_id, message_thread_id=thread_id)
            await safe_callback_answer(callback, "Топик закрыт")
            if callback.message:
                await callback.message.answer(
                    f"🔒 Топик клиента <code>{uid}</code> закрыт.",
                    parse_mode="HTML",
                    reply_markup=_build_topic_header_keyboard(user_id=uid, is_closed=True),
                )
        else:
            await bot.reopen_forum_topic(chat_id=forum_id, message_thread_id=thread_id)
            await safe_callback_answer(callback, "Топик открыт")
            if callback.message:
                await callback.message.answer(
                    f"🔓 Топик клиента <code>{uid}</code> снова открыт.",
                    parse_mode="HTML",
                    reply_markup=_build_topic_header_keyboard(user_id=uid, is_closed=False),
                )
    except Exception as exc:
        await safe_callback_answer(callback, f"Ошибка: {exc}", show_alert=True)


@dp.message(F.chat.type == "supergroup", F.message_thread_id)
async def handle_forum_topic_admin_message(message: Message, bot: Bot) -> None:
    if not message.from_user or message.from_user.is_bot:
        return
    if not _is_admin(message.from_user.id):
        return

    forum_id = get_admin_forum_id()
    if not forum_id or message.chat.id != forum_id:
        return

    thread_id = int(message.message_thread_id)
    target_user_id = (await asyncio.to_thread(db.get_user_id_by_thread, forum_id=forum_id, thread_id=thread_id))
    if not target_user_id:
        return

    if message.text and message.text.startswith("/"):
        return

    has_access = await is_user_in_vip_channel(bot=bot, user_id=target_user_id)
    target_kb = get_main_reply_keyboard(target_user_id) if has_access else get_no_access_reply_keyboard()

    try:
        if message.text:
            if _is_payment_card_message(message.text):
                msg_id = await send_card_to_user(bot=bot, user_id=target_user_id, card_text=message.text)
                manage_kb = _build_card_admin_keyboard(user_id=target_user_id, payment_msg_id=msg_id)
                await message.reply(
                    f"✅ Реквизиты отправлены клиенту (msg_id: <code>{msg_id}</code>).",
                    parse_mode="HTML",
                    reply_markup=manage_kb,
                )
                return

            await send_single_system_message(
                bot=bot,
                user_id=target_user_id,
                text=f"💬 <b>Сообщение от администратора:</b>\n{html.escape(message.text)}",
                reply_markup=target_kb,
                protect_content=True,
            )
            await message.reply("✅ Отправлено клиенту.")
        elif message.photo:
            await delete_previous_system_message(bot, target_user_id)
            cap = (
                f"💬 <b>Сообщение от администратора:</b>\n{html.escape(message.caption)}"
                if message.caption
                else "💬 <b>Сообщение от администратора:</b>"
            )
            sent = await bot.send_photo(
                chat_id=target_user_id,
                photo=message.photo[-1].file_id,
                caption=cap,
                parse_mode="HTML",
                protect_content=True,
                reply_markup=target_kb,
            )
            (await asyncio.to_thread(db.set_last_system_msg_id, target_user_id, sent.message_id))
            await message.reply("✅ Фото отправлено клиенту.")
        elif message.document:
            await delete_previous_system_message(bot, target_user_id)
            cap = (
                f"💬 <b>Сообщение от администратора:</b>\n{html.escape(message.caption)}"
                if message.caption
                else "💬 <b>Сообщение от администратора:</b>"
            )
            sent = await bot.send_document(
                chat_id=target_user_id,
                document=message.document.file_id,
                caption=cap,
                parse_mode="HTML",
                protect_content=True,
                reply_markup=target_kb,
            )
            (await asyncio.to_thread(db.set_last_system_msg_id, target_user_id, sent.message_id))
            await message.reply("✅ Файл отправлен клиенту.")
    except Exception as exc:
        await message.reply(f"⚠️ Не удалось доставить клиенту: {exc}")

# ======================== АДМИНКА: КАРТЫ, ДОНАТЫ, КЛИЕНТЫ И ДОСТУПЫ ========================

@dp.message(F.text == "⚙️ Шаблон карты")
async def btn_card_template(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(CardTemplateFSM.text)
    current = db.get_saved_card_template()
    cur_block = (
        f"Текущий сохранённый шаблон:\n<blockquote>{html.escape(current)}</blockquote>\n\n"
        if current
        else "Сохранённый шаблон пока не задан.\n\n"
    )
    await message.answer(
        f"⚙️ <b>Настройка шаблона карты</b>\n\n"
        f"{cur_block}"
        f"Отправьте новые реквизиты карты (можно одним сообщением с банком и ФИО получателя) или нажмите «❌ Отмена»:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(CardTemplateFSM.text)
async def fsm_save_card_template(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    if not raw:
        await message.answer("Отправьте текст с реквизитами карты или нажмите «❌ Отмена»:")
        return
    (await asyncio.to_thread(db.set_saved_card_template, raw))
    await state.clear()
    await message.answer(
        f"✅ Шаблон карты сохранён:\n\n{format_copyable_card_text(raw)}",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "⚙️ Шаблон доната")
async def btn_donate_template(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(DonateTemplateFSM.text)
    current = get_saved_donate_template()
    cur_block = (
        f"Текущие реквизиты для доната:\n<blockquote>{html.escape(current)}</blockquote>\n\n"
        if current
        else "Шаблон доната пока не задан.\n\n"
    )
    await message.answer(
        f"🎁 <b>Настройка реквизитов для доната</b>\n\n"
        f"{cur_block}"
        f"Отправьте реквизиты (карта, банка, криптокошелёк или текст для доната), которые будут уходить VIP-клиентам при нажатии кнопки «🎁 Донат»:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(DonateTemplateFSM.text)
async def fsm_save_donate_template(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    if not raw:
        await message.answer("Отправьте текст с реквизитами для доната или нажмите «❌ Отмена»:")
        return
    (await asyncio.to_thread(set_saved_donate_template, raw))
    await state.clear()
    await message.answer(
        f"✅ Шаблон доната сохранён:\n\n{format_copyable_card_text(raw)}",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "🎁 Донат", F.from_user.id.func(db.can_manage_catalog_and_access))
@dp.callback_query(F.data.startswith("adm_donate:"))
async def start_send_donate(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = event.from_user
    if not user or not _is_admin(user.id):
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, "Недостаточно прав", show_alert=True)
        return

    if isinstance(event, CallbackQuery) and event.data:
        await safe_callback_answer(event)
        target_id = int(event.data.split(":", maxsplit=1)[1])
        saved_donate = get_saved_donate_template()
        if saved_donate:
            msg_id = await send_donate_to_user(bot=bot, user_id=target_id, donate_text=saved_donate)
            manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
            if event.message:
                await event.message.answer(
                    f"✅ Реквизиты для доната отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).",
                    parse_mode="HTML",
                    reply_markup=manage_kb,
                )
            return

        await state.set_state(SendDonateFSM.donate_text)
        await state.update_data(target_user_id=target_id)
        if event.message:
            cancel_kb = get_donate_input_keyboard() if event.message.chat.type == "private" else None
            await event.message.answer(
                f"🎁 Введите реквизиты для доната пользователю <code>{target_id}</code>:",
                parse_mode="HTML",
                reply_markup=cancel_kb,
            )
        return

    await state.set_state(SendDonateFSM.user_id)
    if isinstance(event, Message):
        await event.answer(
            "Введите <b>Telegram ID</b> или <b>@username</b> клиента для отправки реквизитов доната:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(SendDonateFSM.user_id)
async def fsm_send_donate_uid(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return

    saved_donate = get_saved_donate_template()
    if saved_donate:
        await state.clear()
        msg_id = await send_donate_to_user(bot=bot, user_id=target_id, donate_text=saved_donate)
        manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
        tag = f" (@{uname})" if uname else ""
        await message.answer(
            f"✅ Сохранённые реквизиты для доната отправлены <code>{target_id}</code>{tag} (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        await message.answer("Управление сообщением клиента:", reply_markup=manage_kb)
        return

    await state.update_data(target_user_id=target_id)
    await state.set_state(SendDonateFSM.donate_text)
    await message.answer(
        f"Введите текст/реквизиты для доната пользователю <code>{target_id}</code>:",
        parse_mode="HTML",
        reply_markup=get_donate_input_keyboard(),
    )


@dp.message(SendDonateFSM.donate_text)
async def fsm_send_donate_text(message: Message, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    await state.clear()
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    target_id = int(data["target_user_id"])
    raw = (message.text or "").strip()
    donate_text = get_saved_donate_template() if raw == "🎁 Отправить сохранённый донат" else raw
    if not donate_text:
        await message.answer(
            "Текст доната пуст.",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
        return

    try:
        msg_id = await send_donate_to_user(bot=bot, user_id=target_id, donate_text=donate_text)
        manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
        await message.answer(
            f"✅ Реквизиты для доната отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
        await message.answer("Управление сообщением клиента:", reply_markup=manage_kb)
    except Exception as exc:
        await message.answer(
            f"Не удалось отправить: {exc}",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )


@dp.message(F.text == "💳 Отправить карту")
@dp.callback_query(F.data.startswith("adm_card:"))
async def start_send_card(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = event.from_user
    if not user or not _is_admin(user.id):
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, "Недостаточно прав", show_alert=True)
        return

    if isinstance(event, CallbackQuery) and event.data:
        await safe_callback_answer(event)
        target_id = int(event.data.split(":", maxsplit=1)[1])
        saved_card = db.get_saved_card_template()
        if saved_card:
            msg_id = await send_card_to_user(bot=bot, user_id=target_id, card_text=saved_card)
            manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
            if event.message:
                await event.message.answer(
                    f"✅ Сохранённые реквизиты карты отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).",
                    parse_mode="HTML",
                    reply_markup=manage_kb,
                )
            return

        await state.set_state(SendCardFSM.card_text)
        await state.update_data(target_user_id=target_id)
        if event.message:
            cancel_kb = get_card_input_keyboard() if event.message.chat.type == "private" else None
            await event.message.answer(
                f"Введите реквизиты карты для пользователя <code>{target_id}</code>:",
                parse_mode="HTML",
                reply_markup=cancel_kb,
            )
        return

    await state.set_state(SendCardFSM.user_id)
    if isinstance(event, Message):
        await event.answer(
            "Введите <b>Telegram ID</b> или <b>@username</b> клиента для отправки карты:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(SendCardFSM.user_id)
async def fsm_send_card_uid(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return

    saved_card = db.get_saved_card_template()
    if saved_card:
        await state.clear()
        msg_id = await send_card_to_user(bot=bot, user_id=target_id, card_text=saved_card)
        manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
        tag = f" (@{uname})" if uname else ""
        await message.answer(
            f"✅ Сохранённые реквизиты карты отправлены клиенту <code>{target_id}</code>{tag} (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        await message.answer("Управление сообщением клиента:", reply_markup=manage_kb)
        return

    await state.update_data(target_user_id=target_id)
    await state.set_state(SendCardFSM.card_text)
    await message.answer(
        f"Введите номер карты / реквизиты для <code>{target_id}</code>:",
        parse_mode="HTML",
        reply_markup=get_card_input_keyboard(),
    )


@dp.message(SendCardFSM.card_text)
async def fsm_send_card_text(message: Message, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    await state.clear()
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    target_id = int(data["target_user_id"])
    raw = (message.text or "").strip()
    card_text = db.get_saved_card_template() if raw == "📋 Отправить сохранённую карту" else raw
    if not card_text:
        await message.answer(
            "Текст карты пуст.",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
        return

    try:
        msg_id = await send_card_to_user(bot=bot, user_id=target_id, card_text=card_text)
        manage_kb = _build_card_admin_keyboard(user_id=target_id, payment_msg_id=msg_id)
        await message.answer(
            f"✅ Реквизиты отправлены пользователю <code>{target_id}</code> (msg_id: <code>{msg_id}</code>).",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )
        await message.answer("Управление сообщением клиента:", reply_markup=manage_kb)
    except Exception as exc:
        await message.answer(
            f"Не удалось отправить карту: {exc}",
            reply_markup=get_main_reply_keyboard(message.from_user.id) if message.chat.type == "private" else None,
        )


@dp.callback_query(F.data.startswith("adm_del_card:"))
async def cb_admin_delete_card_message(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    parts = callback.data.split(":")
    if len(parts) < 2 or not parts[1].isdigit():
        await safe_callback_answer(callback)
        return
    target_id = int(parts[1])
    specific_msg_id = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else None

    if specific_msg_id:
        deleted = await delete_payment_message_by_id(bot=bot, user_id=target_id, message_id=specific_msg_id)
    else:
        deleted = await delete_payment_message_for_user(bot=bot, user_id=target_id)

    await safe_callback_answer(
        callback,
        "Сообщение удалено у клиента" if deleted else "Сообщение уже удалено или недоступно",
        show_alert=not deleted,
    )
    if callback.message:
        status_txt = (
            f"🗑 Сообщение с реквизитами удалено у клиента <code>{target_id}</code>."
            if deleted
            else f"ℹ️ Сообщение у клиента <code>{target_id}</code> уже было удалено ранее."
        )
        await callback.message.answer(status_txt, parse_mode="HTML")


async def _grant_full_access_and_notify(bot: Bot, target_id: int, granted_by: int) -> None:
    (await asyncio.to_thread(db.grant_full_access, user_id=target_id, granted_by=granted_by))
    _invalidate_user_fast_cache(target_id)
    await clear_user_ephemeral_messages(bot=bot, user_id=target_id, clear_system=True, clear_payment=True)

    with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
        await bot.send_message(
            chat_id=target_id,
            text="✅ Главное меню активировано:",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )

    refreshed = await refresh_user_active_profile_window(bot=bot, user_id=target_id)
    if not refreshed:
        filter_city = (await asyncio.to_thread(db.get_user_filter_city, target_id))
        first_prof = (await asyncio.to_thread(_pick_adjacent_profile_sync, None, "next", city=filter_city))
        if first_prof:
            await send_or_edit_profile(
                await bot.send_message(
                    chat_id=target_id,
                    text="⭐️ <b>Полный доступ ко всем анкетам активирован!</b>",
                    parse_mode="HTML",
                    protect_content=True,
                ),
                bot=bot,
                user_id=target_id,
                profile=first_prof,
                edit_existing=False,
                replace_previous=True,
            )
            return

    await send_single_system_message(
        bot=bot,
        user_id=target_id,
        text="⭐️ <b>Полный доступ ко всем анкетам активирован!</b>\nКнопка «📩 Написать девушке» уже открыта на карточке.",
        reply_markup=get_main_reply_keyboard(target_id),
        protect_content=True,
    )


async def _grant_single_contact_and_notify(
    bot: Bot,
    target_id: int,
    profile_id: int,
    granted_by: int,
) -> Optional[dict]:
    prof = (await asyncio.to_thread(db.get_profile_by_id, profile_id))
    if not prof:
        return None
    (await asyncio.to_thread(db.grant_profile_contact, user_id=target_id, profile_id=profile_id, granted_by=granted_by))
    _invalidate_user_fast_cache(target_id)
    await clear_user_ephemeral_messages(bot=bot, user_id=target_id, clear_system=True, clear_payment=True)

    with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
        await bot.send_message(
            chat_id=target_id,
            text="✅ Главное меню активировано:",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )

    await refresh_user_active_profile_window(
        bot=bot,
        user_id=target_id,
        priority_profile_id=profile_id,
    )

    tg_url = get_profile_contact_url_fast(prof)
    kb = (
        InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📩 Написать девушке", url=tg_url)]])
        if tg_url
        else None
    )
    await send_single_system_message(
        bot=bot,
        user_id=target_id,
        text=f"✅ <b>Контакт анкеты #{profile_id} ({html.escape(str(prof['name']))}, {html.escape(str(prof['city']))}) открыт!</b>",
        reply_markup=kb,
        protect_content=True,
    )
    return prof


@dp.callback_query(F.data.startswith("adm_grant:"))
async def cb_admin_grant_full(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    target_id = int(callback.data.split(":", maxsplit=1)[1])
    await _grant_full_access_and_notify(bot=bot, target_id=target_id, granted_by=callback.from_user.id)
    await safe_callback_answer(callback, "Полный доступ выдан")
    if callback.message:
        await callback.message.answer(
            f"✅ Пользователю <code>{target_id}</code> выдан <b>полный доступ</b> (карточка клиента обновлена).",
            parse_mode="HTML",
        )


@dp.callback_query(F.data.startswith("adm_revoke:"))
async def cb_admin_revoke_full(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    target_id = int(callback.data.split(":", maxsplit=1)[1])
    (await asyncio.to_thread(db.revoke_full_access, user_id=target_id))
    _invalidate_user_fast_cache(target_id)
    await clear_user_ephemeral_messages(bot=bot, user_id=target_id, clear_system=True, clear_payment=True)

    still_has_vip = await is_user_in_vip_channel(bot=bot, user_id=target_id, force_recheck=True)
    if still_has_vip:
        with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
            await bot.send_message(
                chat_id=target_id,
                text="ℹ️ Меню обновлено:",
                reply_markup=get_main_reply_keyboard(target_id),
                protect_content=True,
            )
        await refresh_user_active_profile_window(bot=bot, user_id=target_id)
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text="⛔ Полный доступ к контактам анкет отозван администратором.",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )
    else:
        await delete_previous_catalog_message(bot=bot, user_id=target_id)
        with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
            await bot.send_message(
                chat_id=target_id,
                text="🔒 Доступ к каталогу закрыт:",
                reply_markup=get_no_access_reply_keyboard(),
                protect_content=True,
            )
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text="⛔ Доступ к каталогу закрыт администратором. Для продления нажмите «💳 Купить доступ».",
            reply_markup=get_no_access_inline_keyboard(),
            protect_content=True,
        )

    await safe_callback_answer(callback, "Полный доступ снят")
    if callback.message:
        await callback.message.answer(
            f"⛔ У пользователя <code>{target_id}</code> снят <b>полный доступ</b>.",
            parse_mode="HTML",
        )


@dp.callback_query(F.data.startswith("adm_contact_one:"))
async def cb_admin_grant_single_contact(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    parts = callback.data.split(":")
    if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
        return
    target_id = int(parts[1])
    profile_id = int(parts[2])
    prof = await _grant_single_contact_and_notify(
        bot=bot,
        target_id=target_id,
        profile_id=profile_id,
        granted_by=callback.from_user.id,
    )
    if not prof:
        await safe_callback_answer(callback, "Анкета не найдена", show_alert=True)
        return

    await safe_callback_answer(callback, f"Контакт #{profile_id} открыт")
    if callback.message:
        await callback.message.answer(
            f"🔓 Пользователю <code>{target_id}</code> открыт контакт анкеты <b>#{profile_id}</b> (карточка обновлена).",
            parse_mode="HTML",
        )


@dp.message(F.text == "➕ Добавить клиента")
async def btn_add_prepaid_client(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(AccessManageFSM.add_prepaid_client)
    await message.answer(
        "➕ <b>Добавление предоплаченного клиента</b>\n\n"
        "Введите <b>Telegram ID</b> или <b>@username</b> клиента (можно через пробел указать комментарий, например: <code>123456789 Оплата VIP</code> или <code>@username оплатил</code>).\n"
        "Клиент сразу получит полный доступ и сможет войти в каталог при первом запуске бота:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.add_prepaid_client)
async def fsm_add_prepaid_client(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    parts = (message.text or "").strip().split(maxsplit=1)
    if not parts:
        await message.answer("Введите числовой Telegram ID или @username клиента:")
        return

    raw_ident = parts[0]
    note = parts[1].strip() if len(parts) > 1 else "Оплата до запуска бота"
    target_id, uname, first_name = await resolve_user_identifier(bot=bot, raw_token=raw_ident)
    if not target_id:
        await message.answer(
            f"❌ Не удалось найти клиента <code>{html.escape(raw_ident)}</code>.\n"
            f"Если человек ещё не писал в бота и у него скрыт username, введите его числовой <b>Telegram ID</b>.",
            parse_mode="HTML",
        )
        return

    await state.clear()
    (await asyncio.to_thread(db.upsert_user, user_id=target_id, username=uname, first_name=first_name))
    _invalidate_user_fast_cache(target_id)
    await _grant_full_access_and_notify(bot=bot, target_id=target_id, granted_by=message.from_user.id)
    await sync_user_topic_title_if_changed(bot=bot, user_id=target_id, username=uname, first_name=first_name)

    nick_line = f" (@{uname})" if uname else ""
    await message.answer(
        f"✅ Клиент <code>{target_id}</code>{nick_line} добавлен в базу с <b>полным доступом</b>.\n"
        f"Примечание: <i>{html.escape(note)}</i>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "✅ Выдать полный доступ")
async def btn_grant_full(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(AccessManageFSM.grant_full_user_id)
    await message.answer(
        "Введите <b>Telegram ID</b> или <b>@username</b> для выдачи полного доступа:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.grant_full_user_id)
async def fsm_grant_full(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return
    await state.clear()
    await _grant_full_access_and_notify(bot=bot, target_id=target_id, granted_by=message.from_user.id)
    tag = f" (@{uname})" if uname else ""
    await message.answer(
        f"✅ Полный доступ выдан: <code>{target_id}</code>{tag}.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "⛔ Снять полный доступ")
async def btn_revoke_full(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(AccessManageFSM.revoke_full_user_id)
    await message.answer(
        "Введите <b>Telegram ID</b> или <b>@username</b> для снятия полного доступа:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.revoke_full_user_id)
async def fsm_revoke_full(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return
    await state.clear()
    (await asyncio.to_thread(db.revoke_full_access, user_id=target_id))
    _invalidate_user_fast_cache(target_id)
    await clear_user_ephemeral_messages(bot=bot, user_id=target_id, clear_system=True, clear_payment=True)

    still_has_vip = await is_user_in_vip_channel(bot=bot, user_id=target_id, force_recheck=True)
    if still_has_vip:
        with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
            await bot.send_message(
                chat_id=target_id,
                text="ℹ️ Меню обновлено:",
                reply_markup=get_main_reply_keyboard(target_id),
                protect_content=True,
            )
        await refresh_user_active_profile_window(bot=bot, user_id=target_id)
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text="⛔ Полный доступ к контактам анкет отозван администратором.",
            reply_markup=get_main_reply_keyboard(target_id),
            protect_content=True,
        )
    else:
        await delete_previous_catalog_message(bot=bot, user_id=target_id)
        with contextlib.suppress(TelegramForbiddenError, TelegramBadRequest):
            await bot.send_message(
                chat_id=target_id,
                text="🔒 Доступ к каталогу закрыт:",
                reply_markup=get_no_access_reply_keyboard(),
                protect_content=True,
            )
        await send_single_system_message(
            bot=bot,
            user_id=target_id,
            text="⛔ Доступ к каталогу закрыт администратором. Для продления нажмите «💳 Купить доступ».",
            reply_markup=get_no_access_inline_keyboard(),
            protect_content=True,
        )

    tag = f" (@{uname})" if uname else ""
    await message.answer(
        f"⛔ Полный доступ снят: <code>{target_id}</code>{tag}.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "🔓 Открыть 1 анкету")
async def btn_grant_single(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(AccessManageFSM.grant_single)
    await message.answer(
        "Введите через пробел: <code>user_id</code> (или <code>@username</code>) и <code>номер_анкеты</code>\nПример: <code>123456789 5</code>",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.grant_single)
async def fsm_grant_single(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    parts = (message.text or "").strip().split()
    if len(parts) != 2 or not parts[1].lstrip("#").isdigit():
        await message.answer("Нужны два значения через пробел: <code>user_id</code> (или <code>@username</code>) и <code>номер_анкеты</code>", parse_mode="HTML")
        return
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=parts[0])
    if not target_id:
        await message.answer(f"Клиент <code>{html.escape(parts[0])}</code> не найден.", parse_mode="HTML")
        return
    await state.clear()
    profile_id = int(parts[1].lstrip("#"))
    prof = await _grant_single_contact_and_notify(
        bot=bot,
        target_id=target_id,
        profile_id=profile_id,
        granted_by=message.from_user.id,
    )
    if not prof:
        await message.answer(
            f"Анкета #{profile_id} не найдена.",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return
    tag = f" (@{uname})" if uname else ""
    await message.answer(
        f"🔓 Пользователю <code>{target_id}</code>{tag} открыт контакт анкеты <b>#{profile_id}</b>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "🔒 Закрыть 1 анкету")
async def btn_revoke_single(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(AccessManageFSM.revoke_single)
    await message.answer(
        "Введите через пробел: <code>user_id</code> (или <code>@username</code>) и <code>номер_анкеты</code>\nПример: <code>123456789 5</code>",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(AccessManageFSM.revoke_single)
async def fsm_revoke_single(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    parts = (message.text or "").strip().split()
    if len(parts) != 2 or not parts[1].lstrip("#").isdigit():
        await message.answer("Нужны два значения через пробел: <code>user_id</code> (или <code>@username</code>) и <code>номер_анкеты</code>", parse_mode="HTML")
        return
    target_id, uname, _ = await resolve_user_identifier(bot=bot, raw_token=parts[0])
    if not target_id:
        await message.answer(f"Клиент <code>{html.escape(parts[0])}</code> не найден.", parse_mode="HTML")
        return
    await state.clear()
    profile_id = int(parts[1].lstrip("#"))
    (await asyncio.to_thread(db.revoke_profile_contact, user_id=target_id, profile_id=profile_id))
    _invalidate_user_fast_cache(target_id)
    await refresh_user_active_profile_window(bot=bot, user_id=target_id, priority_profile_id=profile_id)
    tag = f" (@{uname})" if uname else ""
    await message.answer(
        f"🔒 У пользователя <code>{target_id}</code>{tag} закрыт контакт анкеты <b>#{profile_id}</b>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


# ======================== ДОБАВЛЕНИЕ, РЕДАКТИРОВАНИЕ И АУДИТ АНКЕТ ========================

@dp.message(F.text == "➕ Добавить анкету")
@dp.callback_query(F.data == "add_more:start")
async def start_add_profile(event: Message | CallbackQuery, state: FSMContext) -> None:
    user = event.from_user
    if not user or not _is_admin(user.id):
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, "Недостаточно прав", show_alert=True)
        return
    if isinstance(event, CallbackQuery):
        await safe_callback_answer(event)

    next_id = (await asyncio.to_thread(db.get_next_profile_id))
    await state.set_state(AddProfileFSM.number)
    target_msg = event.message if isinstance(event, CallbackQuery) else event
    if target_msg:
        await target_msg.answer(
            f"1️⃣ Введите <b>номер анкеты</b> (свободный следующий: <code>{next_id}</code>) или отправьте <code>auto</code>:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(AddProfileFSM.number)
async def fsm_add_number(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#").lower()
    if raw == "auto":
        chosen_id = (await asyncio.to_thread(db.get_next_profile_id))
    elif raw.isdigit() and int(raw) > 0:
        chosen_id = int(raw)
        if (await asyncio.to_thread(db.get_profile_by_id, chosen_id)):
            await message.answer(f"Номер <b>#{chosen_id}</b> уже занят. Введите другой номер или <code>auto</code>:", parse_mode="HTML")
            return
    else:
        await message.answer("Введите положительное число или слово <code>auto</code>:", parse_mode="HTML")
        return

    await state.update_data(profile_id=chosen_id)
    await state.set_state(AddProfileFSM.photo)
    await message.answer(f"2️⃣ Отправьте <b>фото</b> для анкеты <b>#{chosen_id}</b>:", parse_mode="HTML")


@dp.message(AddProfileFSM.photo)
async def fsm_add_photo(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    if not message.photo:
        await message.answer("Нужно отправить именно <b>фотографию</b> (не документом). Попробуйте ещё раз:", parse_mode="HTML")
        return
    file_id = message.photo[-1].file_id
    compressed_bytes = await download_and_compress_tg_photo(bot=bot, file_id=file_id)
    await state.update_data(photo_file_id=file_id, photo_bytes=compressed_bytes)
    await state.set_state(AddProfileFSM.name)
    await message.answer("3️⃣ Введите <b>имя</b> девушки:", parse_mode="HTML")


@dp.message(AddProfileFSM.name)
async def fsm_add_name(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    name = (message.text or "").strip()
    if not name:
        await message.answer("Имя не может быть пустым. Введите имя:")
        return
    await state.update_data(name=name)
    await state.set_state(AddProfileFSM.city)
    await message.answer("4️⃣ Введите <b>город</b>:", parse_mode="HTML")


@dp.message(AddProfileFSM.city)
async def fsm_add_city(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    city = (message.text or "").strip()
    if not city:
        await message.answer("Город не может быть пустым. Введите город:")
        return
    await state.update_data(city=city)
    await state.set_state(AddProfileFSM.tg_link)
    await message.answer(
        "5️⃣ Введите <b>@username</b>, ссылку <b>https://t.me/...</b> или числовой <b>Telegram ID</b> девушки:",
        parse_mode="HTML",
    )


@dp.message(AddProfileFSM.tg_link)
async def fsm_add_tg_link(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw_link = (message.text or "").strip()
    if not _is_valid_profile_contact_input(raw_link):
        await message.answer(
            "Некорректный контакт. Введите <code>@username</code>, ссылку <code>https://t.me/...</code> или числовой <code>Telegram ID</code>:",
            parse_mode="HTML",
        )
        return

    data = await state.get_data()
    await state.clear()

    profile_id = int(data["profile_id"])
    photo_bytes: Optional[bytes] = data.get("photo_bytes")
    try:
        (await asyncio.to_thread(db.add_profile, 
            profile_id=profile_id,
            photo_file_id=data["photo_file_id"],
            name=data["name"],
            city=data["city"],
            tg_link=raw_link,
            photo_bytes=photo_bytes,
        ))
    except Exception as exc:
        await message.answer(
            f"Ошибка при сохранении анкеты: {exc}",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    invalidate_profile_cache(profile_id)
    if photo_bytes:
        _SOURCE_PHOTO_CACHE[profile_id] = photo_bytes

    saved_prof = (await asyncio.to_thread(db.get_profile_by_id, profile_id))
    uid_info = f"\n🆔 Telegram ID: <code>{saved_prof['tg_user_id']}</code>" if saved_prof and saved_prof.get("tg_user_id") else ""
    blob_info = "✅ сохранено в БД" if photo_bytes else "⚠️ только Telegram file_id"

    await message.answer(
        f"✅ Анкета <b>#{profile_id}</b> добавлена и сразу появилась в каталоге!\n"
        f"👤 Имя: <b>{data['name']}</b>\n"
        f"📍 Город: <b>{data['city']}</b>\n"
        f"🔗 Контакт: <code>{saved_prof['tg_link'] if saved_prof else normalize_tg_link(raw_link)}</code>{uid_info}\n"
        f"🖼 Фото: <b>{blob_info}</b>",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    await message.answer(
        "Быстрые действия с анкетой:",
        reply_markup=build_after_add_keyboard(profile_id),
    )


@dp.message(F.text == "✏️ Редактировать анкету")
async def btn_edit_profile(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(EditProfileFSM.profile_id)
    await message.answer(
        "Введите <b>номер анкеты</b>, которую хотите отредактировать:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(EditProfileFSM.profile_id)
async def fsm_edit_profile_id(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Номер анкеты должен быть числом:")
        return
    pid = int(raw)
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    if not prof:
        await message.answer(f"Анкета <b>#{pid}</b> не найдена. Введите другой номер:", parse_mode="HTML")
        return

    await state.clear()
    await message.answer_photo(
        photo=(await asyncio.to_thread(_build_photo_input_from_profile, prof)),
        caption=(await asyncio.to_thread(format_profile_card_for_admin, prof)),
        parse_mode="HTML",
        reply_markup=build_edit_fields_keyboard(pid),
    )
    await message.answer("Панель администратора:", reply_markup=get_main_reply_keyboard(message.from_user.id))


@dp.callback_query(F.data.startswith("edit_open:"))
async def cb_edit_open(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    await state.clear()
    pid = int(callback.data.split(":", maxsplit=1)[1])
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    if not prof or not callback.message:
        return
    await callback.message.answer_photo(
        photo=(await asyncio.to_thread(_build_photo_input_from_profile, prof)),
        caption=(await asyncio.to_thread(format_profile_card_for_admin, prof)),
        parse_mode="HTML",
        reply_markup=build_edit_fields_keyboard(pid),
    )


@dp.callback_query(F.data.startswith("edit_field:"))
async def cb_edit_field_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    _, pid_str, field = callback.data.split(":", maxsplit=2)
    pid = int(pid_str)
    await state.update_data(edit_profile_id=pid)

    prompts = {
        "photo": (EditProfileFSM.photo, f"🖼 Отправьте новое <b>фото</b> для анкеты <b>#{pid}</b>:"),
        "name": (EditProfileFSM.name, f"👤 Введите новое <b>имя</b> для анкеты <b>#{pid}</b>:"),
        "city": (EditProfileFSM.city, f"📍 Введите новый <b>город</b> для анкеты <b>#{pid}</b>:"),
        "tg_link": (EditProfileFSM.tg_link, f"🔗 Введите новый <b>@username</b>, ссылку <b>https://t.me/...</b> или <b>Telegram ID</b> для анкеты <b>#{pid}</b>:"),
    }
    if field not in prompts:
        return
    target_state, text = prompts[field]
    await state.set_state(target_state)
    if callback.message:
        await callback.message.answer(text, parse_mode="HTML", reply_markup=get_cancel_keyboard())


@dp.message(EditProfileFSM.photo)
async def fsm_edit_photo_save(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    if not message.photo:
        await message.answer("Отправьте именно фотографию (не документом):")
        return
    data = await state.get_data()
    await state.clear()
    pid = int(data["edit_profile_id"])
    new_fid = message.photo[-1].file_id
    compressed_bytes = await download_and_compress_tg_photo(bot=bot, file_id=new_fid)
    (await asyncio.to_thread(db.update_profile, pid, photo_file_id=new_fid, photo_bytes=compressed_bytes))
    invalidate_profile_cache(pid)
    if compressed_bytes:
        _SOURCE_PHOTO_CACHE[pid] = compressed_bytes
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    await message.answer(
        f"✅ Фото анкеты <b>#{pid}</b> обновлено и сохранено в БД.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if prof:
        await message.answer((await asyncio.to_thread(format_profile_card_for_admin, prof)), parse_mode="HTML", reply_markup=build_edit_fields_keyboard(pid))


@dp.message(EditProfileFSM.name)
async def fsm_edit_name_save(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    val = (message.text or "").strip()
    if not val:
        await message.answer("Имя не может быть пустым:")
        return
    data = await state.get_data()
    await state.clear()
    pid = int(data["edit_profile_id"])
    (await asyncio.to_thread(db.update_profile, pid, name=val))
    invalidate_profile_cache(pid)
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    await message.answer(
        f"✅ Имя анкеты <b>#{pid}</b> обновлено.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if prof:
        await message.answer((await asyncio.to_thread(format_profile_card_for_admin, prof)), parse_mode="HTML", reply_markup=build_edit_fields_keyboard(pid))


@dp.message(EditProfileFSM.city)
async def fsm_edit_city_save(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    val = (message.text or "").strip()
    if not val:
        await message.answer("Город не может быть пустым:")
        return
    data = await state.get_data()
    await state.clear()
    pid = int(data["edit_profile_id"])
    (await asyncio.to_thread(db.update_profile, pid, city=val))
    invalidate_profile_cache(pid)
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    await message.answer(
        f"✅ Город анкеты <b>#{pid}</b> обновлён.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if prof:
        await message.answer((await asyncio.to_thread(format_profile_card_for_admin, prof)), parse_mode="HTML", reply_markup=build_edit_fields_keyboard(pid))


@dp.message(EditProfileFSM.tg_link)
async def fsm_edit_link_save(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    val = (message.text or "").strip()
    if not _is_valid_profile_contact_input(val):
        await message.answer("Некорректный контакт. Введите <code>@username</code>, ссылку <code>https://t.me/...</code> или числовой <code>Telegram ID</code>:", parse_mode="HTML")
        return
    data = await state.get_data()
    await state.clear()
    pid = int(data["edit_profile_id"])
    (await asyncio.to_thread(db.update_profile, pid, tg_link=val))
    invalidate_profile_cache(pid)
    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    await message.answer(
        f"✅ Контакт анкеты <b>#{pid}</b> обновлён.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    if prof:
        await message.answer((await asyncio.to_thread(format_profile_card_for_admin, prof)), parse_mode="HTML", reply_markup=build_edit_fields_keyboard(pid))


@dp.callback_query(F.data.startswith("edit_done:"))
async def cb_edit_done(callback: CallbackQuery) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id):
        return
    await safe_callback_answer(callback, "Сохранено")
    if callback.message:
        await callback.message.answer(
            "✔ Редактирование завершено.",
            reply_markup=get_main_reply_keyboard(callback.from_user.id),
        )


@dp.message(F.text == "🗑 Удалить анкету")
async def btn_delete_profile(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(DeleteProfileFSM.profile_id)
    await message.answer("Введите <b>номер анкеты</b> для удаления:", parse_mode="HTML", reply_markup=get_cancel_keyboard())


@dp.message(DeleteProfileFSM.profile_id)
async def fsm_delete_profile(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Введите числовой номер анкеты:")
        return
    pid = int(raw)
    await state.clear()
    if (await asyncio.to_thread(db.delete_profile, pid)):
        invalidate_profile_cache(pid)
        await message.answer(
            f"🗑 Анкета <b>#{pid}</b> удалена из базы и каталога.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
    else:
        await message.answer(
            f"Анкета <b>#{pid}</b> не найдена.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )


@dp.callback_query(F.data.startswith("del_ask:"))
async def cb_delete_ask(callback: CallbackQuery) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        return
    await safe_callback_answer(callback)
    pid = int(callback.data.split(":", maxsplit=1)[1])
    if callback.message:
        await callback.message.answer(
            f"Точно удалить анкету <b>#{pid}</b>?",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(text="✅ Да, удалить", callback_data=f"del_yes:{pid}"),
                        InlineKeyboardButton(text="❌ Нет", callback_data="del_no"),
                    ]
                ]
            ),
        )


@dp.callback_query(F.data.startswith("del_yes:"))
async def cb_delete_confirm(callback: CallbackQuery) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        return
    pid = int(callback.data.split(":", maxsplit=1)[1])
    if (await asyncio.to_thread(db.delete_profile, pid)):
        invalidate_profile_cache(pid)
        await safe_callback_answer(callback, f"Анкета #{pid} удалена")
        if callback.message:
            await callback.message.answer(f"🗑 Анкета <b>#{pid}</b> удалена.", parse_mode="HTML")
    else:
        await safe_callback_answer(callback, "Анкета уже удалена")


@dp.callback_query(F.data == "del_no")
async def cb_delete_cancel(callback: CallbackQuery) -> None:
    await safe_callback_answer(callback, "Отменено")


async def _run_profiles_audit_report(bot: Bot) -> str:
    profiles = (await asyncio.to_thread(db.list_profiles, limit=2000))
    if not profiles:
        return "В каталоге пока нет анкет."

    missing_photo: list[str] = []
    missing_contact: list[str] = []
    no_blob_count = 0

    for p in profiles:
        pid = int(p["id"])
        name = html.escape(str(p.get("name") or "—"))
        city = html.escape(str(p.get("city") or "—"))
        tg_link = (p.get("tg_link") or "").strip()
        has_blob = bool(p.get("has_photo_blob"))

        if not has_blob:
            no_blob_count += 1
            fid = (p.get("photo_file_id") or "").strip()
            photo_ok = False
            if fid:
                try:
                    await bot.get_file(fid)
                    photo_ok = True
                except Exception:
                    photo_ok = False
            if not photo_ok:
                missing_photo.append(f"• <b>#{pid}</b> — {name} ({city})")

        if not tg_link or tg_link == "https://t.me/":
            missing_contact.append(f"• <b>#{pid}</b> — {name} ({city})")

    lines = [
        f"🛠 <b>Аудит анкет (проверено: {len(profiles)})</b>\n",
        f"🖼 Фото без резервной копии в БД: <b>{no_blob_count}</b>",
    ]
    if missing_photo:
        lines.append(f"\n⚠️ <b>Битые / недоступные фото ({len(missing_photo)}):</b>")
        lines.extend(missing_photo[:40])
        if len(missing_photo) > 40:
            lines.append(f"… и ещё {len(missing_photo) - 40}")
    else:
        lines.append("✅ Все фото доступны.")

    if missing_contact:
        lines.append(f"\n⚠️ <b>Анкеты без контакта ТГ ({len(missing_contact)}):</b>")
        lines.extend(missing_contact[:40])
    else:
        lines.append("✅ У всех анкет указан контакт ТГ.")

    return "\n".join(lines)


@dp.message(F.text == "🛠 Аудит анкет")
async def btn_audit_profiles(message: Message, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await message.answer("⏳ Проверяю фото и контакты всех анкет...")
    report = await _run_profiles_audit_report(bot=bot)
    await message.answer(report, parse_mode="HTML")


@dp.message(F.text == "📦 Бэкап фото в БД")
async def btn_backup_all_photos_to_db(message: Message, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    missing = (await asyncio.to_thread(db.get_profiles_without_photo_blob))
    if not missing:
        await message.answer("✅ У всех анкет в базе уже есть резервная копия фото!")
        return

    await message.answer(f"⏳ Скачиваю и сжимаю фото в БД для <b>{len(missing)}</b> анкет...", parse_mode="HTML")
    saved_ok = 0
    failed_ids: list[int] = []
    for item in missing:
        pid = int(item["id"])
        fid = item["photo_file_id"]
        compressed = await download_and_compress_tg_photo(bot=bot, file_id=fid)
        if compressed:
            (await asyncio.to_thread(db.update_profile, pid, photo_bytes=compressed))
            _SOURCE_PHOTO_CACHE[pid] = compressed
            saved_ok += 1
        else:
            failed_ids.append(pid)

    fail_line = f"\n⚠️ Не удалось скачать (устарел file_id): <code>{failed_ids}</code>" if failed_ids else ""
    await message.answer(
        f"📦 <b>Резервирование фото завершено</b>\n"
        f"✅ Сохранено в БД: <b>{saved_ok}</b> из <b>{len(missing)}</b>{fail_line}",
        parse_mode="HTML",
    )


# ======================== СПИСОК АНКЕТ, ПОЛЬЗОВАТЕЛИ, ИСТОРИЯ НИКОВ, ЖУРНАЛ И РАССЫЛКА ========================

@dp.message(F.text == "📑 Список анкет")
async def btn_list_profiles(message: Message) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    profiles = (await asyncio.to_thread(db.list_profiles, limit=200))
    if not profiles:
        await message.answer("В каталоге пока нет анкет.")
        return

    lines = [f"📑 <b>Анкеты в каталоге ({len(profiles)}):</b>\n"]
    for p in profiles:
        views_cnt = int(p.get("views_count") or 0)
        blob_mark = "🖼" if p.get("has_photo_blob") else "⚠️"
        lines.append(
            f"{blob_mark} <b>#{p['id']}</b> — {html.escape(str(p['name']))} ({html.escape(str(p['city']))}) | 👁 <b>{views_cnt}</b>"
        )
        if len("\n".join(lines)) > 3400:
            await message.answer("\n".join(lines), parse_mode="HTML")
            lines = []
    if lines:
        await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(F.text == "👥 Пользователи")
async def btn_list_users(message: Message) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    users = (await asyncio.to_thread(db.list_users_with_access, limit=80))
    if not users:
        await message.answer("Пользователей пока нет.")
        return
    lines = ["👥 <b>Пользователи и доступы:</b>\n"]
    for u in users:
        uid = u["user_id"]
        uname = f"@{u['username']}" if u.get("username") else "—"
        fname = html.escape(u.get("first_name") or "—")
        full_tag = "⭐️ ПОЛНЫЙ ДОСТУП" if u.get("has_full_access") else f"контактов: {u.get('single_contacts_count', 0)}"
        views_cnt = int(u.get("views_count") or 0)
        lines.append(f"• <code>{uid}</code> | {fname} ({uname}) — <b>{full_tag}</b> | 👁 {views_cnt}")
        if len("\n".join(lines)) > 3400:
            await message.answer("\n".join(lines), parse_mode="HTML")
            lines = []
    if lines:
        await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(F.text == "🕵️‍♂️ История ников")
@dp.callback_query(F.data.startswith("adm_hist:"))
async def start_user_history_lookup(event: Message | CallbackQuery, state: FSMContext, bot: Bot) -> None:
    user = event.from_user
    if not user or not _is_admin(user.id):
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, "Недостаточно прав", show_alert=True)
        return

    if isinstance(event, CallbackQuery) and event.data:
        await safe_callback_answer(event)
        target_id = int(event.data.split(":", maxsplit=1)[1])
        report = (await asyncio.to_thread(_format_user_history_report, target_id))
        if event.message:
            await event.message.answer(report, parse_mode="HTML")
        return

    await state.set_state(UserHistoryFSM.user_id)
    if isinstance(event, Message):
        await event.answer(
            "🕵️‍♂️ Введите <b>Telegram ID</b> или <b>@username</b> клиента, чтобы посмотреть историю его ников и имён:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


def _format_user_history_report(target_id: int) -> str:
    uinfo = db.get_user_info(target_id)
    history = db.get_user_identity_history(target_id, limit=50)
    cur_uname = f"@{uinfo['username']}" if uinfo and uinfo.get("username") else "без юзернейма"
    cur_fname = html.escape(uinfo.get("first_name") or "—") if uinfo else "—"

    lines = [
        f"🕵️‍♂️ <b>История ников и имён клиента</b> <code>{target_id}</code>\n"
        f"Текущий профиль: <b>{cur_fname}</b> ({html.escape(cur_uname)})\n"
    ]
    if not history:
        lines.append("Записей в истории изменений пока нет.")
    else:
        for row in history:
            un = f"@{row['username']}" if row.get("username") else "без юзернейма"
            fn = html.escape(row.get("first_name") or "—")
            lines.append(f"• <code>{row['changed_at']}</code> — <b>{fn}</b> ({html.escape(un)})")
    return "\n".join(lines)


@dp.message(UserHistoryFSM.user_id)
async def fsm_user_history_lookup(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, _, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return
    await state.clear()
    await message.answer(
        (await asyncio.to_thread(_format_user_history_report, target_id)),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


def _format_user_activity_report(target_id: int) -> str:
    uinfo = db.get_user_info(target_id)
    logs = db.get_user_activity_logs(target_id, limit=40)
    cur_uname = f"@{uinfo['username']}" if uinfo and uinfo.get("username") else "без юзернейма"
    cur_fname = html.escape(uinfo.get("first_name") or "—") if uinfo else "—"

    lines = [
        f"📜 <b>Журнал действий клиента</b> <code>{target_id}</code>\n"
        f"Профиль: <b>{cur_fname}</b> ({html.escape(cur_uname)})\n"
    ]
    if not logs:
        lines.append("Действий пока не зафиксировано.")
    else:
        for row in logs:
            lines.append(f"• <code>{row['created_at']}</code> — {html.escape(row['action'])}")
    return "\n".join(lines)


@dp.message(F.text == "📜 Журнал действий")
@dp.callback_query(F.data.startswith("adm_act:"))
async def start_user_activity_lookup(event: Message | CallbackQuery, state: FSMContext) -> None:
    user = event.from_user
    if not user or not _is_admin(user.id):
        if isinstance(event, CallbackQuery):
            await safe_callback_answer(event, "Недостаточно прав", show_alert=True)
        return

    if isinstance(event, CallbackQuery) and event.data:
        await safe_callback_answer(event)
        target_id = int(event.data.split(":", maxsplit=1)[1])
        report = (await asyncio.to_thread(_format_user_activity_report, target_id))
        if event.message:
            await event.message.answer(report, parse_mode="HTML")
        return

    await state.set_state(UserActivityFSM.user_id)
    if isinstance(event, Message):
        await event.answer(
            "📜 Введите <b>Telegram ID</b> или <b>@username</b> клиента, чтобы посмотреть его действия:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )


@dp.message(UserActivityFSM.user_id)
async def fsm_user_activity_lookup(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    target_id, _, _ = await resolve_user_identifier(bot=bot, raw_token=raw)
    if not target_id:
        await message.answer(
            f"Клиент <code>{html.escape(raw)}</code> не найден. Введите числовой ID или @username:",
            parse_mode="HTML",
        )
        return
    await state.clear()
    await message.answer(
        (await asyncio.to_thread(_format_user_activity_report, target_id)),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "📣 Рассылка")
async def btn_broadcast_start(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    await state.set_state(BroadcastFSM.audience)
    await message.answer(
        "📣 <b>Рассылка клиентам</b>\n\nВыберите аудиторию для отправки:",
        parse_mode="HTML",
        reply_markup=get_broadcast_audience_keyboard(),
    )


@dp.message(BroadcastFSM.audience)
async def fsm_broadcast_audience(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    txt = (message.text or "").strip()
    if txt == "🟢 Только с доступом":
        only_access = True
    elif txt == "🌐 Всем пользователям":
        only_access = False
    else:
        await message.answer("Выберите кнопку на клавиатуре или нажмите «❌ Отмена»:")
        return

    recipients = (await asyncio.to_thread(db.get_broadcast_recipient_ids, only_with_access=only_access))
    if not recipients:
        await state.clear()
        await message.answer(
            "В выбранной аудитории пока нет получателей.",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    await state.update_data(only_access=only_access, recipient_count=len(recipients))
    await state.set_state(BroadcastFSM.text)
    await message.answer(
        f"Получателей: <b>{len(recipients)}</b>.\n\n"
        f"Отправьте <b>текст</b> или <b>фото с подписью</b> для рассылки:",
        parse_mode="HTML",
        reply_markup=get_cancel_keyboard(),
    )


@dp.message(BroadcastFSM.text)
async def fsm_broadcast_content(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    if not message.text and not message.photo:
        await message.answer("Отправьте текстовое сообщение или фотографию с подписью:")
        return

    data = await state.get_data()
    count = int(data.get("recipient_count") or 0)
    await state.update_data(
        broadcast_text=message.text or message.caption or "",
        broadcast_photo_id=message.photo[-1].file_id if message.photo else None,
    )
    await state.set_state(BroadcastFSM.confirm)
    await message.answer(
        f"⚠️ Подтвердите отправку рассылки для <b>{count}</b> получателей:",
        parse_mode="HTML",
        reply_markup=get_broadcast_confirm_keyboard(),
    )


@dp.message(BroadcastFSM.confirm)
async def fsm_broadcast_execute(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    if (message.text or "").strip() != "🚀 Отправить рассылку":
        await message.answer("Нажмите «🚀 Отправить рассылку» или «❌ Отмена»:")
        return

    data = await state.get_data()
    await state.clear()
    only_access = bool(data.get("only_access"))
    b_text = str(data.get("broadcast_text") or "")
    b_photo = data.get("broadcast_photo_id")

    recipients = (await asyncio.to_thread(db.get_broadcast_recipient_ids, only_with_access=only_access))
    await message.answer(
        f"⏳ Начинаю отправку для <b>{len(recipients)}</b> получателей...",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )

    sent_ok = 0
    failed = 0
    for uid in recipients:
        try:
            if b_photo:
                await bot.send_photo(
                    chat_id=uid,
                    photo=b_photo,
                    caption=html.escape(b_text) if b_text else None,
                    parse_mode="HTML",
                    protect_content=True,
                )
            else:
                await bot.send_message(
                    chat_id=uid,
                    text=html.escape(b_text),
                    parse_mode="HTML",
                    protect_content=True,
                )
            sent_ok += 1
        except TelegramRetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 0.5)
            try:
                if b_photo:
                    await bot.send_photo(chat_id=uid, photo=b_photo, caption=html.escape(b_text) if b_text else None, parse_mode="HTML", protect_content=True)
                else:
                    await bot.send_message(chat_id=uid, text=html.escape(b_text), parse_mode="HTML", protect_content=True)
                sent_ok += 1
            except Exception:
                failed += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    await message.answer(
        f"✅ <b>Рассылка завершена!</b>\n"
        f"Доставлено: <b>{sent_ok}</b>\n"
        f"Не доставлено (заблокировали бота / недоступны): <b>{failed}</b>",
        parse_mode="HTML",
    )


# ======================== СТАТИСТИКА, БЭКАП И ПЕРЕХВАТ ПРАВ ========================

@dp.message(F.text == "📊 Статус")
async def btn_status(message: Message) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    st = (await asyncio.to_thread(db.get_stats))
    vip_ch = get_vip_channel_id()
    forum_id = get_admin_forum_id()
    await message.answer(
        f"📊 <b>Статус и сводка системы</b>\n\n"
        f"👑 Активный админ: <code>{st['active_admin_id']}</code>\n"
        f"🛡 Резервный админ: <code>{st['backup_admin_id'] or 'не задан'}</code>\n"
        f"🔐 Проверка по каналу: <code>{vip_ch or 'отключена (только через бота)'}</code>\n"
        f"🗂 Форум топиков: <code>{forum_id or 'не привязан'}</code>\n"
        f"📋 Анкет в каталоге: <b>{st['profiles']}</b> (фото в БД: <b>{st['profiles_with_blob']}</b>)\n"
        f"👥 Пользователей в БД: <b>{st['users']}</b>\n"
        f"⭐️ С полным доступом: <b>{st['full_access_users']}</b>\n"
        f"👁 Всего просмотров анкет: <b>{st['total_views']}</b> (уникальных зрителей: <b>{st['unique_viewers']}</b>)\n"
        f"📈 За 24 часа: <b>{st['views_24h']}</b> просм. | За 7 дней: <b>{st['views_7d']}</b> просм.",
        parse_mode="HTML",
        reply_markup=build_stats_keyboard(),
    )


@dp.callback_query(F.data.startswith("stats:"))
async def cb_stats_sections(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    if not callback.from_user or not _is_admin(callback.from_user.id) or not callback.data:
        await safe_callback_answer(callback, "Недостаточно прав", show_alert=True)
        return
    await safe_callback_answer(callback)
    if not callback.message:
        return

    parts = callback.data.split(":")
    section = parts[1]

    if section == "by_profile":
        page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
        per_page = 15
        rows = (await asyncio.to_thread(db.get_profiles_views_report, limit=per_page, offset=page * per_page))
        if not rows:
            await callback.message.answer("Больше анкет на этой странице нет.")
            return
        lines = [f"📊 <b>Просмотры по анкетам (стр. {page + 1}):</b>\n"]
        for r in rows:
            lines.append(
                f"• <b>#{r['id']}</b> {html.escape(str(r['name']))} ({html.escape(str(r['city']))}) — "
                f"<b>{r['total_views']}</b> просм. (уник.: <b>{r['unique_users']}</b>)"
            )
        nav_btns: list[InlineKeyboardButton] = []
        if page > 0:
            nav_btns.append(InlineKeyboardButton(text="⬅️ Пред.", callback_data=f"stats:by_profile:{page - 1}"))
        if len(rows) == per_page:
            nav_btns.append(InlineKeyboardButton(text="След. ➡️", callback_data=f"stats:by_profile:{page + 1}"))
        kb = InlineKeyboardMarkup(inline_keyboard=[nav_btns]) if nav_btns else None
        await callback.message.answer("\n".join(lines), parse_mode="HTML", reply_markup=kb)

    elif section == "top":
        top_rows = (await asyncio.to_thread(db.get_top_profiles, limit=10))
        if not top_rows:
            await callback.message.answer("Анкет пока нет.")
            return
        lines = ["🔥 <b>Топ-10 самых просматриваемых анкет:</b>\n"]
        for idx, r in enumerate(top_rows, start=1):
            lines.append(
                f"{idx}. <b>#{r['id']}</b> {html.escape(str(r['name']))} ({html.escape(str(r['city']))}) — "
                f"<b>{r['total_views']}</b> просм. (уник.: <b>{r['unique_users']}</b>)"
            )
        await callback.message.answer("\n".join(lines), parse_mode="HTML")

    elif section == "unviewed":
        unviewed = (await asyncio.to_thread(db.get_unviewed_profiles, limit=50))
        if not unviewed:
            await callback.message.answer("✅ Все анкеты из каталога уже просматривались хотя бы раз!")
            return
        lines = [f"💤 <b>Непросмотренные анкеты ({len(unviewed)}):</b>\n"]
        for r in unviewed:
            lines.append(f"• <b>#{r['id']}</b> — {html.escape(str(r['name']))} ({html.escape(str(r['city']))})")
        await callback.message.answer("\n".join(lines), parse_mode="HTML")

    elif section == "activity":
        st = (await asyncio.to_thread(db.get_stats))
        await callback.message.answer(
            f"📅 <b>Активность просмотров:</b>\n\n"
            f"• За последние 24 часа: <b>{st['views_24h']}</b> просмотров\n"
            f"• За последние 7 дней: <b>{st['views_7d']}</b> просмотров\n"
            f"• За всё время: <b>{st['total_views']}</b> просмотров от <b>{st['unique_viewers']}</b> уникальных клиентов",
            parse_mode="HTML",
        )

    elif section == "viewers":
        await state.set_state(ProfileViewersFSM.profile_id)
        await callback.message.answer(
            "👁 Введите <b>номер анкеты</b>, чтобы посмотреть, кто и сколько раз её открывал:",
            parse_mode="HTML",
            reply_markup=get_cancel_keyboard(),
        )

    elif section == "audit":
        await callback.message.answer("⏳ Проверяю фото и контакты всех анкет...")
        report = await _run_profiles_audit_report(bot=bot)
        await callback.message.answer(report, parse_mode="HTML")


@dp.message(ProfileViewersFSM.profile_id)
async def fsm_profile_viewers_report(message: Message, state: FSMContext) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().lstrip("#")
    if not raw.isdigit():
        await message.answer("Номер анкеты должен быть целым числом:")
        return
    pid = int(raw)
    await state.clear()

    prof = (await asyncio.to_thread(db.get_profile_by_id, pid))
    if not prof:
        await message.answer(
            f"Анкета <b>#{pid}</b> не найдена.",
            parse_mode="HTML",
            reply_markup=get_main_reply_keyboard(message.from_user.id),
        )
        return

    summary = (await asyncio.to_thread(db.get_profile_views_summary, pid))
    viewers = (await asyncio.to_thread(db.get_profile_viewers_list, pid, limit=30))
    lines = [
        f"👁 <b>Просмотры анкеты #{pid} ({html.escape(str(prof['name']))}, {html.escape(str(prof['city']))})</b>\n"
        f"Всего открытий: <b>{summary['total_views']}</b> | Уникальных зрителей: <b>{summary['unique_users']}</b>\n"
    ]
    if not viewers:
        lines.append("Эту анкету пока никто не открывал.")
    else:
        for v in viewers:
            uname = f"@{v['username']}" if v.get("username") else "без ников"
            fname = html.escape(v.get("first_name") or "—")
            lines.append(
                f"• <code>{v['user_id']}</code> | {fname} ({uname}) — <b>{v['views_count']}</b> раз (посл.: {v['last_viewed_at']})"
            )
    await message.answer(
        "\n".join(lines),
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )


@dp.message(F.text == "💾 Бэкап БД")
async def btn_manual_backup(message: Message) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    path = await asyncio.to_thread(db.create_backup, BACKUP_DIR)
    await message.answer_document(
        document=FSInputFile(path),
        caption=f"💾 Резервная копия БД создана: <code>{os.path.basename(path)}</code>",
        parse_mode="HTML",
    )


@dp.message(F.text == "🔄 Перехват прав")
@dp.message(Command("takeover"))
async def cmd_takeover(message: Message, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    _ADMIN_CACHE.clear()
    if not (await asyncio.to_thread(db.takeover_admin, message.from_user.id)):
        await message.answer("Перехват недоступен для вашего ID.")
        return
    await message.answer(
        f"🛡 Права активного администратора переведены на <code>{message.from_user.id}</code>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    await notify_admins(
        bot,
        f"🔄 Администратор <code>{message.from_user.id}</code> выполнил перехват прав управления.",
        exclude_user_id=message.from_user.id,
        force_dm_if_no_topic=True,
    )


@dp.message(F.text == "🔙 Вернуть права")
@dp.message(Command("restore_admin"))
async def cmd_restore_admin(message: Message, bot: Bot) -> None:
    if not message.from_user or not _is_admin(message.from_user.id):
        return
    _ADMIN_CACHE.clear()
    if not (await asyncio.to_thread(db.restore_primary_admin)):
        await message.answer("Основной администратор не задан в PRIMARY_ADMIN_ID.")
        return
    await message.answer(
        f"✅ Права активного администратора возвращены основному ID: <code>{PRIMARY_ADMIN_ID}</code>.",
        parse_mode="HTML",
        reply_markup=get_main_reply_keyboard(message.from_user.id),
    )
    await notify_admins(
        bot,
        f"🔙 Права активного администратора возвращены основному ID <code>{PRIMARY_ADMIN_ID}</code>.",
        exclude_user_id=message.from_user.id,
        force_dm_if_no_topic=True,
    )


# ======================== ПЕРЕХВАТ ЛЮБЫХ СООБЩЕНИЙ КЛИЕНТА В ТОПИК ========================

@dp.message(F.chat.type == "private")
async def fallback_user_message_logger(message: Message, bot: Bot) -> None:
    user = message.from_user
    if not user or _is_admin(user.id):
        return

    _spawn_background(delete_user_message_silently(message))

    _, profile_changed = (await asyncio.to_thread(db.upsert_user, user_id=user.id, username=user.username, first_name=user.first_name))
    _invalidate_user_fast_cache(user.id)
    if profile_changed:
        await sync_user_topic_title_if_changed(
            bot=bot,
            user_id=user.id,
            username=user.username,
            first_name=user.first_name,
        )

    if message.photo or message.document:
        await _forward_receipt_to_admins(message=message, bot=bot)
        has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
        user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
        await send_single_system_message(
            bot=bot,
            user_id=user.id,
            text="✅ Файл / скриншот передан администратору на проверку.",
            reply_markup=user_kb,
            protect_content=True,
        )
        return

    nick = f"@{user.username}" if user.username else "без юзернейма"
    last_pid = (await asyncio.to_thread(db.get_last_viewed_profile_id, user.id))
    raw_txt = (message.text or message.caption or "<медиа / стикер>").strip()
    reply_kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="💬 Ответить",
                    callback_data=f"adm_reply:{user.id}:{last_pid or 0}",
                ),
                InlineKeyboardButton(text="🎁 Донат", callback_data=f"adm_donate:{user.id}"),
            ]
        ]
    )
    await notify_admins(
        bot,
        f"💬 <b>Сообщение от клиента в чат бота</b>\n"
        f"От: <code>{user.id}</code> ({nick})\n"
        f"Открытая анкета: <b>#{last_pid or '—'}</b>\n"
        f"Текст: {html.escape(raw_txt)}",
        reply_markup=reply_kb,
        topic_user_id=user.id,
        topic_username=user.username,
        topic_first_name=user.first_name,
    )

    has_access = await is_user_in_vip_channel(bot=bot, user_id=user.id)
    user_kb = get_main_reply_keyboard(user.id) if has_access else get_no_access_reply_keyboard()
    await send_single_system_message(
        bot=bot,
        user_id=user.id,
        text="✅ Ваше сообщение передано администратору.",
        reply_markup=user_kb,
        protect_content=True,
    )


# ======================== ГЛОБАЛЬНЫЙ ОБРАБОТЧИК ОШИБОК И ЗАПУСК ========================

@dp.error()
async def global_error_handler(event: ErrorEvent) -> bool:
    exc = event.exception
    if isinstance(exc, TelegramBadRequest) and (
        "query is too old" in str(exc) or "message is not modified" in str(exc)
    ):
        return True
    logger.exception("Необработанная ошибка при обработке апдейта: %s", exc)
    return True


async def background_settings_refresh_loop() -> None:
    """Раз в 10с одним запросом обновляет настройки (админ, VIP-канал, форум, шаблоны) в кэше БД."""
    while True:
        try:
            await asyncio.to_thread(db.refresh_hot_settings)
        except Exception as exc:
            logger.warning("Не удалось обновить настройки из БД: %s", exc)
        await asyncio.sleep(10.0)


async def main() -> None:
    # Дефолтный пул asyncio = min(32, CPU+4) потоков (на 1 vCPU это 5). Рендер фото и запросы БД
    # делят его, поэтому раньше рендер мог занять все потоки и «подвесить» БД-вызовы.
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=32, thread_name_prefix="bot"))
    bot = Bot(token=BOT_TOKEN)
    await bot.delete_webhook(drop_pending_updates=True)

    if ENV_VIP_CHANNEL_ID and not db.get_vip_channel_id(0):
        (await asyncio.to_thread(db.set_vip_channel_id, ENV_VIP_CHANNEL_ID))
    if ENV_ADMIN_FORUM_ID and not db.get_admin_forum_id(0):
        (await asyncio.to_thread(db.set_admin_forum_id, ENV_ADMIN_FORUM_ID))

    _spawn_background(background_backup_loop(bot))
    _spawn_background(background_settings_refresh_loop())
    logger.info(
        "Бот запущен. Активный админ: %s | VIP-канал: %s | Форум топиков: %s",
        db.get_active_admin_id(),
        get_vip_channel_id() or "отключен",
        get_admin_forum_id() or "не задан",
    )
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    asyncio.run(main())