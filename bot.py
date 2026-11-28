import asyncio
import os
from typing import Optional

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from dotenv import load_dotenv

from db import Database

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "catalog.db").strip()
PRIMARY_ADMIN_ID = int(os.getenv("PRIMARY_ADMIN_ID", "0") or "0")
BACKUP_ADMIN_ID = int(os.getenv("BACKUP_ADMIN_ID", "0") or "0")
ADMIN_CONTACT_URL = os.getenv("ADMIN_CONTACT_URL", "").strip()

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN в окружении / .env")

db = Database(
    db_path=DB_PATH,
    primary_admin_id=PRIMARY_ADMIN_ID,
    backup_admin_id=BACKUP_ADMIN_ID,
)


class AddProfileFSM(StatesGroup):
    photo = State()
    bio = State()
    contact = State()
    target_user_id = State()


class SearchByNumberFSM(StatesGroup):
    number = State()


class MessageToAdminFSM(StatesGroup):
    text = State()


def get_notified_admin_ids() -> list[int]:
    """Кому слать уведомления о новых юзерах и сообщениях: активному админу и при необходимости резервному."""
    ids: list[int] = []
    active_id = db.get_active_admin_id()
    if active_id:
        ids.append(active_id)
    if PRIMARY_ADMIN_ID and PRIMARY_ADMIN_ID not in ids:
        ids.append(PRIMARY_ADMIN_ID)
    if BACKUP_ADMIN_ID and BACKUP_ADMIN_ID not in ids:
        ids.append(BACKUP_ADMIN_ID)
    return ids


def build_profile_keyboard(profile: dict) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data=f"nav:prev:{profile['id']}"),
            InlineKeyboardButton(text="🔎 По номеру", callback_data="search:prompt"),
            InlineKeyboardButton(text="Вперёд ➡️", callback_data=f"nav:next:{profile['id']}"),
        ]
    ]

    link = profile.get("tg_link") or ADMIN_CONTACT_URL
    btn_text = "📩 Написать по анкете" if profile.get("tg_link") else "💬 Связаться с админом"
    if link:
        rows.append([InlineKeyboardButton(text=btn_text, url=link)])

    return InlineKeyboardMarkup(inline_keyboard=rows)


def format_profile_caption(profile: dict, user_views_count: int) -> str:
    header = f"<b>Анкета #{profile['id']}</b>"
    bio = profile.get("bio") or ""
    link_line = (
        f"Ссылка: {profile['tg_link']}"
        if profile.get("tg_link")
        else "Ссылка не указана — свяжитесь с администратором."
    )
    return f"{header}\n\n{bio}\n\n{link_line}\n\n<i>Ваших просмотров: {user_views_count}</i>"


async def send_or_edit_profile(
    target: Message | CallbackQuery,
    bot: Bot,
    user_id: int,
    profile: Optional[dict],
    edit_existing: bool = False,
) -> None:
    if not profile:
        text = "Анкеты по этому запросу не найдены."
        if isinstance(target, CallbackQuery):
            await target.answer(text, show_alert=True)
        else:
            await target.answer(text)
        return

    views_count = db.log_view(user_id=user_id, profile_id=int(profile["id"]))
    caption = format_profile_caption(profile, views_count)
    kb = build_profile_keyboard(profile)

    if isinstance(target, CallbackQuery) and edit_existing and target.message:
        try:
            from aiogram.types import InputMediaPhoto

            await target.message.edit_media(
                media=InputMediaPhoto(media=profile["photo_file_id"], caption=caption, parse_mode="HTML"),
                reply_markup=kb,
            )
            await target.answer()
            return
        except Exception:
            # Если редактирование медиа невозможно (например, старое сообщение), шлём новое защищённое
            pass

    chat_id = target.message.chat.id if isinstance(target, CallbackQuery) and target.message else target.chat.id
    await bot.send_photo(
        chat_id=chat_id,
        photo=profile["photo_file_id"],
        caption=caption,
        parse_mode="HTML",
        reply_markup=kb,
        protect_content=True,
    )
    if isinstance(target, CallbackQuery):
        await target.answer()


async def notify_admins(bot: Bot, text: str, exclude_user_id: Optional[int] = None) -> None:
    for admin_id in get_notified_admin_ids():
        if exclude_user_id and admin_id == exclude_user_id:
            continue
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode="HTML")
        except Exception:
            # Если основной админ отвалился и Telegram вернул ошибку — автоматически переключаемся на резервного
            if admin_id == PRIMARY_ADMIN_ID and BACKUP_ADMIN_ID and db.get_active_admin_id() != BACKUP_ADMIN_ID:
                db.failover_to_backup()
                try:
                    await bot.send_message(
                        chat_id=BACKUP_ADMIN_ID,
                        text=f"⚠️ Основной админ недоступен, права переведены на резервного.\n\n{text}",
                        parse_mode="HTML",
                    )
                except Exception:
                    pass


dp = Dispatcher()


@dp.message(Command("start"))
async def cmd_start(message: Message, bot: Bot) -> None:
    user = message.from_user
    if not user:
        return

    is_new = db.upsert_user(user_id=user.id, username=user.username, first_name=user.first_name)
    if is_new:
        nick = f"@{user.username}" if user.username else "без юзернейма"
        full_name = user.full_name or "—"
        await notify_admins(
            bot,
            f"🆕 <b>Новый пользователь в боте</b>\n"
            f"ID: <code>{user.id}</code>\n"
            f"Имя: {full_name}\n"
            f"Ник: {nick}",
            exclude_user_id=user.id,
        )

    if not db.has_access(user.id):
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="✉️ Написать администратору", callback_data="msg_admin:start")]
            ]
        )
        await message.answer(
            "Доступ закрыт. Обратитесь к администратору для получения доступа.",
            reply_markup=kb,
        )
        return

    first_profile = db.get_adjacent_profile(current_id=None, direction="next")
    await send_or_edit_profile(message, bot=bot, user_id=user.id, profile=first_profile, edit_existing=False)


@dp.message(Command("help"))
async def cmd_help(message: Message) -> None:
    if not message.from_user:
        return
    if not db.has_access(message.from_user.id):
        await message.answer("Доступ закрыт. Используйте /start.")
        return

    lines = [
        "<b>Команды каталога:</b>",
        "/start — открыть каталог",
        "/id &lt;номер&gt; — открыть анкету по номеру",
        "/msg &lt;текст&gt; — написать администратору",
    ]
    if db.is_any_admin(message.from_user.id):
        active_id = db.get_active_admin_id()
        lines.extend(
            [
                "",
                "<b>Администрирование:</b>",
                f"Текущий главный админ: <code>{active_id}</code>",
                "/add_profile — добавить анкету",
                "/grant &lt;user_id&gt; — выдать доступ",
                "/revoke &lt;user_id&gt; — снять доступ",
                "/users — список пользователей",
                "/reply &lt;user_id&gt; &lt;текст&gt; — ответить пользователю",
                "/failover — перебросить главные права на резервного админа",
                "/restore — вернуть главные права на основного админа",
            ]
        )
    await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(Command("id"))
async def cmd_profile_by_id(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user:
        return
    if not db.has_access(message.from_user.id):
        await message.answer("Доступ закрыт.")
        return

    args = (command.args or "").strip()
    if not args.isdigit():
        await message.answer("Укажите номер анкеты: <code>/id 12</code>", parse_mode="HTML")
        return

    profile = db.get_profile_by_id(int(args))
    await send_or_edit_profile(message, bot=bot, user_id=message.from_user.id, profile=profile, edit_existing=False)


@dp.callback_query(F.data.startswith("nav:"))
async def cb_navigate(callback: CallbackQuery, bot: Bot) -> None:
    if not callback.from_user:
        return
    if not db.has_access(callback.from_user.id):
        await callback.answer("Доступ закрыт", show_alert=True)
        return

    _, direction, current_id_str = callback.data.split(":", maxsplit=2)
    current_id = int(current_id_str) if current_id_str.isdigit() else None
    next_profile = db.get_adjacent_profile(current_id=current_id, direction=direction)

    if not next_profile:
        await callback.answer("Больше анкет в этом направлении нет", show_alert=False)
        return

    await send_or_edit_profile(
        callback,
        bot=bot,
        user_id=callback.from_user.id,
        profile=next_profile,
        edit_existing=True,
    )


@dp.callback_query(F.data == "search:prompt")
async def cb_search_prompt(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not db.has_access(callback.from_user.id):
        await callback.answer("Доступ закрыт", show_alert=True)
        return
    await state.set_state(SearchByNumberFSM.number)
    await callback.message.answer("Введите номер анкеты:")
    await callback.answer()


@dp.message(SearchByNumberFSM.number)
async def fsm_search_number(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    if not message.from_user or not db.has_access(message.from_user.id):
        return
    raw = (message.text or "").strip()
    if not raw.isdigit():
        await message.answer("Номер должен быть целым числом.")
        return
    profile = db.get_profile_by_id(int(raw))
    await send_or_edit_profile(message, bot=bot, user_id=message.from_user.id, profile=profile, edit_existing=False)


# --- Связь пользователя с админом и ответы из админки ---


@dp.callback_query(F.data == "msg_admin:start")
async def cb_msg_admin_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user:
        return
    await state.set_state(MessageToAdminFSM.text)
    await callback.message.answer("Напишите сообщение для администратора одним текстом:")
    await callback.answer()


@dp.message(MessageToAdminFSM.text)
async def fsm_msg_admin_send(message: Message, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    if not message.from_user or not message.text:
        return
    db.upsert_user(message.from_user.id, message.from_user.username, message.from_user.first_name)
    nick = f"@{message.from_user.username}" if message.from_user.username else "без юзернейма"
    await notify_admins(
        bot,
        f"✉️ <b>Сообщение от пользователя</b>\n"
        f"От: <code>{message.from_user.id}</code> ({nick})\n"
        f"Текст: {message.text}\n\n"
        f"Ответить: <code>/reply {message.from_user.id} ваш_ответ</code>",
    )
    await message.answer("Сообщение отправлено администратору.")


@dp.message(Command("msg"))
async def cmd_msg_admin(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user:
        return
    text = (command.args or "").strip()
    if not text:
        await message.answer("Формат: <code>/msg ваш текст</code>", parse_mode="HTML")
        return
    db.upsert_user(message.from_user.id, message.from_user.username, message.from_user.first_name)
    nick = f"@{message.from_user.username}" if message.from_user.username else "без юзернейма"
    await notify_admins(
        bot,
        f"✉️ <b>Сообщение от пользователя</b>\n"
        f"От: <code>{message.from_user.id}</code> ({nick})\n"
        f"Текст: {text}\n\n"
        f"Ответить: <code>/reply {message.from_user.id} ваш_ответ</code>",
    )
    await message.answer("Сообщение отправлено.")


@dp.message(Command("reply"))
async def cmd_admin_reply(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    args = (command.args or "").strip().split(maxsplit=1)
    if len(args) < 2 or not args[0].isdigit():
        await message.answer("Формат: <code>/reply user_id текст ответа</code>", parse_mode="HTML")
        return
    target_id = int(args[0])
    reply_text = args[1]
    try:
        await bot.send_message(chat_id=target_id, text=f"💬 <b>Ответ администратора:</b>\n{reply_text}", parse_mode="HTML")
        await message.answer(f"Ответ отправлен пользователю <code>{target_id}</code>.", parse_mode="HTML")
    except Exception as exc:
        await message.answer(f"Не удалось отправить сообщение: {exc}")


# --- Админка: доступы, перехват прав, добавление анкет ---


@dp.message(Command("grant"))
async def cmd_grant(message: Message, command: CommandObject) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        return
    raw = (command.args or "").strip()
    if not raw.isdigit():
        await message.answer("Формат: <code>/grant user_id</code>", parse_mode="HTML")
        return
    uid = int(raw)
    db.set_access(uid, True)
    await message.answer(f"✅ Доступ выдан пользователю <code>{uid}</code>.", parse_mode="HTML")


@dp.message(Command("revoke"))
async def cmd_revoke(message: Message, command: CommandObject) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        return
    raw = (command.args or "").strip()
    if not raw.isdigit():
        await message.answer("Формат: <code>/revoke user_id</code>", parse_mode="HTML")
        return
    uid = int(raw)
    db.set_access(uid, False)
    await message.answer(f"⛔ Доступ снят с пользователя <code>{uid}</code>.", parse_mode="HTML")


@dp.message(Command("users"))
async def cmd_users(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    users = db.list_users(limit=30)
    if not users:
        await message.answer("Пользователей пока нет.")
        return
    lines = ["<b>Последние пользователи:</b>"]
    for u in users:
        acc = "✅" if u["has_access"] else "⛔"
        nick = f"@{u['username']}" if u["username"] else "—"
        lines.append(f"{acc} <code>{u['user_id']}</code> | {nick} | просмотров: {u['views_count']}")
    await message.answer("\n".join(lines), parse_mode="HTML")


@dp.message(Command("failover"))
async def cmd_failover(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    new_active = db.failover_to_backup()
    await message.answer(f"🔄 Права переведены на резервного админа: <code>{new_active}</code>.", parse_mode="HTML")


@dp.message(Command("restore"))
async def cmd_restore(message: Message) -> None:
    if not message.from_user or not db.is_any_admin(message.from_user.id):
        return
    restored = db.restore_primary_admin()
    await message.answer(f"🔄 Главные права возвращены основному админу: <code>{restored}</code>.", parse_mode="HTML")


@dp.message(Command("add_profile"))
async def cmd_add_profile(message: Message, state: FSMContext) -> None:
    if not message.from_user or not db.can_manage_catalog_and_access(message.from_user.id):
        return
    await state.set_state(AddProfileFSM.photo)
    await message.answer("Отправьте фото анкеты (без скачивания на диск сохранится только file_id):")


@dp.message(AddProfileFSM.photo, F.photo)
async def fsm_add_photo(message: Message, state: FSMContext) -> None:
    file_id = message.photo[-1].file_id
    await state.update_data(photo_file_id=file_id)
    await state.set_state(AddProfileFSM.bio)
    await message.answer("Введите текст анкеты:")


@dp.message(AddProfileFSM.photo)
async def fsm_add_photo_invalid(message: Message) -> None:
    await message.answer("Нужно отправить именно фото.")


@dp.message(AddProfileFSM.bio)
async def fsm_add_bio(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    if not text:
        await message.answer("Текст анкеты не может быть пустым.")
        return
    await state.update_data(bio=text)
    await state.set_state(AddProfileFSM.contact)
    await message.answer(
        "Введите @username, ссылку https://t.me/... или '-' (если ссылка не нужна, будет кнопка на админа):"
    )


@dp.message(AddProfileFSM.contact)
async def fsm_add_contact(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    tg_username: Optional[str] = None
    tg_link: Optional[str] = None

    if raw and raw != "-":
        if raw.startswith("http://") or raw.startswith("https://"):
            tg_link = raw
            tail = raw.rstrip("/").split("/")[-1]
            if tail and not tail.startswith("+"):
                tg_username = tail
        else:
            tg_username = raw.lstrip("@")
            tg_link = f"https://t.me/{tg_username}"

    await state.update_data(tg_username=tg_username, tg_link=tg_link)
    await state.set_state(AddProfileFSM.target_user_id)
    await message.answer(
        "Введите числовой Telegram user_id для автообновления ника воркером (или '-' если не требуется):"
    )


@dp.message(AddProfileFSM.target_user_id)
async def fsm_add_target_id(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    target_uid: Optional[int] = None
    if raw and raw != "-":
        if not raw.isdigit():
            await message.answer("Введите числовой user_id или '-'.")
            return
        target_uid = int(raw)

    data = await state.get_data()
    await state.clear()

    profile_id = db.add_profile(
        photo_file_id=data["photo_file_id"],
        bio=data["bio"],
        tg_username=data.get("tg_username"),
        tg_link=data.get("tg_link"),
        target_user_id=target_uid,
    )
    await message.answer(f"✅ Анкета <b>#{profile_id}</b> добавлена в каталог.", parse_mode="HTML")


async def main() -> None:
    bot = Bot(token=BOT_TOKEN)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
