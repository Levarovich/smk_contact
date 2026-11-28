import asyncio
import os
from typing import Optional

from aiogram import Bot
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.tl.types import User

from db import Database

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "catalog.db").strip()
PRIMARY_ADMIN_ID = int(os.getenv("PRIMARY_ADMIN_ID", "0") or "0")
BACKUP_ADMIN_ID = int(os.getenv("BACKUP_ADMIN_ID", "0") or "0")

TG_API_ID = int(os.getenv("TG_API_ID", "0") or "0")
TG_API_HASH = os.getenv("TG_API_HASH", "").strip()
TELETHON_SESSION = os.getenv("TELETHON_SESSION", "worker_session").strip()
CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", "300") or "300")

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN")
if not TG_API_ID or not TG_API_HASH:
    raise RuntimeError("Не заданы TG_API_ID или TG_API_HASH для Telethon")

db = Database(
    db_path=DB_PATH,
    primary_admin_id=PRIMARY_ADMIN_ID,
    backup_admin_id=BACKUP_ADMIN_ID,
)


async def notify_admins_via_bot(bot: Bot, text: str) -> None:
    recipients: list[int] = []
    active_id = db.get_active_admin_id()
    for uid in (active_id, PRIMARY_ADMIN_ID, BACKUP_ADMIN_ID):
        if uid and uid not in recipients:
            recipients.append(uid)

    for uid in recipients:
        try:
            await bot.send_message(chat_id=uid, text=text, parse_mode="HTML")
        except Exception:
            pass


async def fetch_current_username(client: TelegramClient, target_user_id: int) -> tuple[bool, Optional[str]]:
    """
    Возвращает (ok, username).
    ok=False — если не удалось получить сущность (например, аккаунт удалён/недоступен).
    """
    try:
        entity = await client.get_entity(target_user_id)
        if isinstance(entity, User):
            return True, entity.username
        return False, None
    except Exception:
        return False, None


async def check_once(client: TelegramClient, bot: Bot) -> None:
    profiles = db.get_profiles_for_username_watch()
    for prof in profiles:
        profile_id = int(prof["id"])
        target_uid = int(prof["target_user_id"])
        old_username = (prof.get("tg_username") or "").lstrip("@").strip() or None

        ok, new_username = await fetch_current_username(client, target_uid)
        if not ok:
            continue

        clean_new = (new_username or "").lstrip("@").strip() or None
        if clean_new != old_username:
            new_link = db.update_profile_username(profile_id=profile_id, new_username=clean_new)
            old_str = f"@{old_username}" if old_username else "—"
            new_str = f"@{clean_new}" if clean_new else "без юзернейма (ссылка сброшена на админа)"
            link_str = new_link or "нет (fallback на админа)"

            await notify_admins_via_bot(
                bot,
                f"🔁 <b>Обновлён юзернейм в анкете #{profile_id}</b>\n"
                f"Target ID: <code>{target_uid}</code>\n"
                f"Было: {old_str}\n"
                f"Стало: {new_str}\n"
                f"Новая ссылка: {link_str}",
            )
        await asyncio.sleep(1.5)


async def run_worker() -> None:
    bot = Bot(token=BOT_TOKEN)
    client = TelegramClient(TELETHON_SESSION, TG_API_ID, TG_API_HASH)
    await client.start()
    try:
        while True:
            await check_once(client, bot)
            await asyncio.sleep(max(30, CHECK_INTERVAL_SEC))
    finally:
        await client.disconnect()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(run_worker())
