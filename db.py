import os
import sqlite3
from datetime import datetime, timedelta
from typing import Optional

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    psycopg2 = None  # type: ignore[assignment]

# ======================== НАСТРОЙКИ ПОДКЛЮЧЕНИЯ ========================

DEFAULT_DATABASE_URL = (
    "postgresql://neondb_owner:npg_Ti8AsbeD3OwJ@"
    "ep-small-cloud-bg35bs7p-pooler.c-9.eu-central-1.aws.neon.tech/neondb?sslmode=require"
)


def normalize_tg_link(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    if val.startswith("tg://"):
        return val
    if val.startswith("http://"):
        return "https://" + val[len("http://"):]
    if val.startswith("https://"):
        return val
    if val.startswith("t.me/"):
        return "https://" + val
    val = val.lstrip("@")
    return f"https://t.me/{val}"


class Database:
    def __init__(
        self,
        db_path: str = "catalog.db",
        primary_admin_id: int = 0,
        backup_admin_id: int = 0,
    ) -> None:
        self.db_path = db_path
        self.database_url = (os.getenv("DATABASE_URL") or DEFAULT_DATABASE_URL).strip()
        if self.database_url.startswith("postgres://"):
            self.database_url = "postgresql://" + self.database_url[len("postgres://"):]

        self.use_pg = bool(self.database_url)
        if self.use_pg and psycopg2 is None:
            raise RuntimeError("Задан DATABASE_URL, но не установлен psycopg2-binary в requirements.txt")

        self.primary_admin_id = int(primary_admin_id or 0)
        self.backup_admin_id = int(backup_admin_id or 0)
        self._init_db()

    def _connect(self):
        if self.use_pg:
            return psycopg2.connect(self.database_url, cursor_factory=psycopg2.extras.RealDictCursor)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _q(self, sql: str) -> str:
        """Адаптирует плейсхолдеры '?' под '%s' для PostgreSQL."""
        return sql.replace("?", "%s") if self.use_pg else sql

    def _exec(self, conn, sql: str, params: tuple = ()):
        cur = conn.cursor()
        cur.execute(self._q(sql), params)
        return cur

    def _fetchone(self, conn, sql: str, params: tuple = ()) -> Optional[dict]:
        cur = self._exec(conn, sql, params)
        row = cur.fetchone()
        return dict(row) if row else None

    def _fetchall(self, conn, sql: str, params: tuple = ()) -> list[dict]:
        cur = self._exec(conn, sql, params)
        return [dict(r) for r in cur.fetchall()]

    def _init_db(self) -> None:
        conn = self._connect()
        try:
            id_serial = "SERIAL PRIMARY KEY" if self.use_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
            bigint_type = "BIGINT" if self.use_pg else "INTEGER"

            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS users (
                    user_id {bigint_type} PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    has_access INTEGER DEFAULT 0,
                    views_count INTEGER DEFAULT 0,
                    last_catalog_msg_id {bigint_type},
                    last_system_msg_id {bigint_type},
                    last_payment_msg_id {bigint_type},
                    last_viewed_profile_id INTEGER,
                    created_at TEXT,
                    last_seen_at TEXT
                )
            """)
            self._exec(conn, """
                CREATE TABLE IF NOT EXISTS pending_vip_usernames (
                    username TEXT PRIMARY KEY,
                    full_access INTEGER DEFAULT 1,
                    profile_ids TEXT DEFAULT '',
                    added_at TEXT
                )
            """)
            self._exec(conn, """
                CREATE TABLE IF NOT EXISTS profiles (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    city TEXT NOT NULL,
                    tg_link TEXT NOT NULL,
                    photo_file_id TEXT NOT NULL,
                    created_at TEXT
                )
            """)
            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS profile_contacts_access (
                    user_id {bigint_type} NOT NULL,
                    profile_id INTEGER NOT NULL,
                    granted_at TEXT,
                    PRIMARY KEY (user_id, profile_id)
                )
            """)
            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS views_log (
                    id {id_serial},
                    user_id {bigint_type} NOT NULL,
                    profile_id INTEGER NOT NULL,
                    viewed_at TEXT NOT NULL
                )
            """)
            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS username_history (
                    id {id_serial},
                    user_id {bigint_type} NOT NULL,
                    old_username TEXT,
                    new_username TEXT,
                    old_name TEXT,
                    new_name TEXT,
                    changed_at TEXT NOT NULL
                )
            """)
            self._exec(conn, """
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            """)

            if self.primary_admin_id:
                if self.use_pg:
                    self._exec(
                        conn,
                        "INSERT INTO settings (key, value) VALUES ('active_admin_id', ?) ON CONFLICT (key) DO NOTHING",
                        (str(self.primary_admin_id),),
                    )
                else:
                    self._exec(
                        conn,
                        "INSERT OR IGNORE INTO settings (key, value) VALUES ('active_admin_id', ?)",
                        (str(self.primary_admin_id),),
                    )
            conn.commit()
        finally:
            conn.close()

    # --- Управление правами админов и VIP-каналом ---

    def get_active_admin_id(self) -> int:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'active_admin_id'")
            if row and str(row["value"]).isdigit():
                return int(row["value"])
        finally:
            conn.close()
        return self.primary_admin_id

    def is_any_admin(self, user_id: int) -> bool:
        if not user_id:
            return False
        admins = {self.primary_admin_id, self.backup_admin_id, self.get_active_admin_id()}
        admins.discard(0)
        return user_id in admins

    def can_manage_catalog_and_access(self, user_id: int) -> bool:
        if not user_id:
            return False
        active = self.get_active_admin_id()
        if active:
            return user_id == active or user_id == self.primary_admin_id
        return self.is_any_admin(user_id)

    def _upsert_setting(self, conn, key: str, value: str) -> None:
        if self.use_pg:
            self._exec(
                conn,
                "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                (key, value),
            )
        else:
            self._exec(conn, "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))

    def failover_to_backup(self) -> int:
        target = self.backup_admin_id or self.primary_admin_id
        conn = self._connect()
        try:
            self._upsert_setting(conn, "active_admin_id", str(target))
            conn.commit()
        finally:
            conn.close()
        return target

    def restore_primary_admin(self) -> int:
        target = self.primary_admin_id or self.backup_admin_id
        conn = self._connect()
        try:
            self._upsert_setting(conn, "active_admin_id", str(target))
            conn.commit()
        finally:
            conn.close()
        return target

    def get_vip_channel_id(self, default_id: int = 0) -> int:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'vip_channel_id'")
            if row and row["value"]:
                try:
                    return int(row["value"])
                except ValueError:
                    pass
        finally:
            conn.close()
        return default_id

    def set_vip_channel_id(self, channel_id: int) -> None:
        conn = self._connect()
        try:
            self._upsert_setting(conn, "vip_channel_id", str(channel_id))
            conn.commit()
        finally:
            conn.close()

    def get_vip_channel_url(self, default_url: str = "") -> str:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'vip_channel_url'")
            if row and row["value"]:
                return str(row["value"]).strip()
        finally:
            conn.close()
        return default_url

    def set_vip_channel_url(self, url: str) -> None:
        conn = self._connect()
        try:
            self._upsert_setting(conn, "vip_channel_url", url.strip())
            conn.commit()
        finally:
            conn.close()

    # --- Шаблон карты и служебные message_id для одного окна ---

    def get_saved_card_template(self) -> Optional[str]:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'card_template'")
            return row["value"] if row and row["value"] else None
        finally:
            conn.close()

    def set_saved_card_template(self, text: str) -> None:
        conn = self._connect()
        try:
            self._upsert_setting(conn, "card_template", text)
            conn.commit()
        finally:
            conn.close()

    def get_user_window_state(self, user_id: int) -> dict:
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                """SELECT last_catalog_msg_id, last_system_msg_id, last_payment_msg_id, last_viewed_profile_id
                   FROM users WHERE user_id = ?""",
                (user_id,),
            )
            if not row:
                return {
                    "last_catalog_msg_id": None,
                    "last_system_msg_id": None,
                    "last_payment_msg_id": None,
                    "last_viewed_profile_id": None,
                }
            return row
        finally:
            conn.close()

    def get_last_catalog_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT last_catalog_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_catalog_msg_id"]) if row and row["last_catalog_msg_id"] else None
        finally:
            conn.close()

    def set_last_catalog_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._connect()
        try:
            self._exec(conn, "UPDATE users SET last_catalog_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        finally:
            conn.close()

    def get_last_system_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT last_system_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_system_msg_id"]) if row and row["last_system_msg_id"] else None
        finally:
            conn.close()

    def set_last_system_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._connect()
        try:
            self._exec(conn, "UPDATE users SET last_system_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        finally:
            conn.close()

    def get_last_payment_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT last_payment_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_payment_msg_id"]) if row and row["last_payment_msg_id"] else None
        finally:
            conn.close()

    def set_last_payment_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._connect()
        try:
            self._exec(conn, "UPDATE users SET last_payment_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        finally:
            conn.close()

    def get_last_viewed_profile_id(self, user_id: int) -> Optional[int]:
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT last_viewed_profile_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_viewed_profile_id"]) if row and row["last_viewed_profile_id"] else None
        finally:
            conn.close()

    def set_last_viewed_profile_id(self, user_id: int, profile_id: Optional[int]) -> None:
        conn = self._connect()
        try:
            self._exec(conn, "UPDATE users SET last_viewed_profile_id = ? WHERE user_id = ?", (profile_id, user_id))
            conn.commit()
        finally:
            conn.close()

    # --- Пользователи, предзагрузка купивших и история смены ников ---

    def find_user_id_by_username(self, username: str) -> Optional[int]:
        clean = (username or "").strip().lstrip("@").lower()
        if not clean:
            return None
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT user_id FROM users WHERE LOWER(username) = ? LIMIT 1",
                (clean,),
            )
            return int(row["user_id"]) if row else None
        finally:
            conn.close()

    def add_pending_vip_username(
        self,
        username: str,
        full_access: bool = True,
        profile_id: Optional[int] = None,
    ) -> None:
        clean = (username or "").strip().lstrip("@").lower()
        if not clean:
            return
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT full_access, profile_ids FROM pending_vip_usernames WHERE username = ?",
                (clean,),
            )
            cur_full = int(row["full_access"]) if row else 0
            cur_pids = {
                int(x)
                for x in (row["profile_ids"] or "").split(",")
                if x.strip().isdigit()
            } if row else set()

            if full_access:
                cur_full = 1
            if profile_id is not None:
                cur_pids.add(int(profile_id))

            pids_str = ",".join(str(x) for x in sorted(cur_pids))
            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO pending_vip_usernames (username, full_access, profile_ids, added_at)
                       VALUES (?, ?, ?, ?)
                       ON CONFLICT (username) DO UPDATE SET
                       full_access = EXCLUDED.full_access,
                       profile_ids = EXCLUDED.profile_ids,
                       added_at = EXCLUDED.added_at""",
                    (clean, cur_full, pids_str, now),
                )
            else:
                self._exec(
                    conn,
                    """INSERT OR REPLACE INTO pending_vip_usernames (username, full_access, profile_ids, added_at)
                       VALUES (?, ?, ?, ?)""",
                    (clean, cur_full, pids_str, now),
                )
            conn.commit()
        finally:
            conn.close()

    def get_pending_vip_list(self) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                "SELECT username, full_access, profile_ids, added_at FROM pending_vip_usernames ORDER BY added_at DESC",
            )
        finally:
            conn.close()

    def _grant_contact_in_tx(self, conn, user_id: int, profile_id: int, now: str) -> None:
        if self.use_pg:
            self._exec(
                conn,
                """INSERT INTO profile_contacts_access (user_id, profile_id, granted_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT (user_id, profile_id) DO UPDATE SET granted_at = EXCLUDED.granted_at""",
                (user_id, profile_id, now),
            )
        else:
            self._exec(
                conn,
                "INSERT OR REPLACE INTO profile_contacts_access (user_id, profile_id, granted_at) VALUES (?, ?, ?)",
                (user_id, profile_id, now),
            )

    def upsert_user(self, user_id: int, username: Optional[str], first_name: Optional[str]) -> bool:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_un = (username or "").strip().lstrip("@") or None
        clean_fn = (first_name or "").strip() or None

        conn = self._connect()
        try:
            pending = None
            if clean_un:
                pending = self._fetchone(
                    conn,
                    "SELECT full_access, profile_ids FROM pending_vip_usernames WHERE username = ?",
                    (clean_un.lower(),),
                )

            row = self._fetchone(
                conn,
                "SELECT username, first_name, has_access FROM users WHERE user_id = ?",
                (user_id,),
            )

            if row is None:
                initial_access = 1 if (pending and int(pending["full_access"]) == 1) else 0
                self._exec(
                    conn,
                    """INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                       VALUES (?, ?, ?, ?, 0, ?, ?)""",
                    (user_id, clean_un, clean_fn, initial_access, now, now),
                )
                is_new = True
            else:
                old_un = (row["username"] or "").strip() or None
                old_fn = (row["first_name"] or "").strip() or None
                if old_un != clean_un or old_fn != clean_fn:
                    self._exec(
                        conn,
                        """INSERT INTO username_history (user_id, old_username, new_username, old_name, new_name, changed_at)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (user_id, old_un, clean_un, old_fn, clean_fn, now),
                    )
                new_access = 1 if (int(row["has_access"] or 0) == 1 or (pending and int(pending["full_access"]) == 1)) else 0
                self._exec(
                    conn,
                    "UPDATE users SET username = ?, first_name = ?, has_access = ?, last_seen_at = ? WHERE user_id = ?",
                    (clean_un, clean_fn, new_access, now, user_id),
                )
                is_new = False

            if pending and clean_un:
                for pid_str in (pending["profile_ids"] or "").split(","):
                    if pid_str.strip().isdigit():
                        self._grant_contact_in_tx(conn, user_id, int(pid_str.strip()), now)
                self._exec(conn, "DELETE FROM pending_vip_usernames WHERE username = ?", (clean_un.lower(),))

            conn.commit()
            return is_new
        finally:
            conn.close()

    def register_prepaid_user(
        self,
        user_id: int,
        username: Optional[str] = None,
        first_name: Optional[str] = None,
        full_access: bool = True,
        profile_id: Optional[int] = None,
    ) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_un = (username or "").strip().lstrip("@") or None
        clean_fn = (first_name or "").strip() or None
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT username, first_name, has_access FROM users WHERE user_id = ?",
                (user_id,),
            )
            if row is None:
                self._exec(
                    conn,
                    """INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                       VALUES (?, ?, ?, ?, 0, ?, ?)""",
                    (user_id, clean_un, clean_fn, 1 if full_access else 0, now, now),
                )
            else:
                final_un = clean_un or row["username"]
                final_fn = clean_fn or row["first_name"]
                final_acc = 1 if (full_access or int(row["has_access"] or 0) == 1) else 0
                self._exec(
                    conn,
                    "UPDATE users SET username = ?, first_name = ?, has_access = ? WHERE user_id = ?",
                    (final_un, final_fn, final_acc, user_id),
                )
            if profile_id is not None:
                self._grant_contact_in_tx(conn, user_id, int(profile_id), now)
            if clean_un:
                self._exec(conn, "DELETE FROM pending_vip_usernames WHERE username = ?", (clean_un.lower(),))
            conn.commit()
        finally:
            conn.close()

    def get_users_for_username_watch(self) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(conn, "SELECT user_id, username, first_name FROM users")
        finally:
            conn.close()

    def log_user_identity_change(
        self,
        user_id: int,
        old_un: Optional[str],
        new_un: Optional[str],
        old_fn: Optional[str],
        new_fn: Optional[str],
    ) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._connect()
        try:
            self._exec(
                conn,
                """INSERT INTO username_history (user_id, old_username, new_username, old_name, new_name, changed_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (user_id, old_un, new_un, old_fn, new_fn, now),
            )
            self._exec(
                conn,
                "UPDATE users SET username = ?, first_name = ? WHERE user_id = ?",
                (new_un, new_fn, user_id),
            )
            conn.commit()
        finally:
            conn.close()

    def get_username_history(self, user_id: int, limit: int = 20) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                """SELECT old_username, new_username, old_name, new_name, changed_at
                   FROM username_history WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )
        finally:
            conn.close()

    def list_users(self, limit: int = 30) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                """SELECT u.user_id, u.username, u.first_name, u.has_access, u.views_count,
                          (SELECT COUNT(*) FROM profile_contacts_access pca WHERE pca.user_id = u.user_id) AS single_cnt
                   FROM users u
                   ORDER BY u.last_seen_at DESC LIMIT ?""",
                (limit,),
            )
        finally:
            conn.close()

    def get_broadcast_recipients(self, only_with_access: bool = True) -> list[int]:
        conn = self._connect()
        try:
            if only_with_access:
                rows = self._fetchall(
                    conn,
                    """SELECT DISTINCT user_id FROM users
                       WHERE has_access = 1
                          OR user_id IN (SELECT DISTINCT user_id FROM profile_contacts_access)""",
                )
            else:
                rows = self._fetchall(conn, "SELECT user_id FROM users")
            return [int(r["user_id"]) for r in rows]
        finally:
            conn.close()

    # --- Доступы (полный доступ ко всем или точечный к анкете #ID) ---

    def has_full_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True
        conn = self._connect()
        try:
            row = self._fetchone(conn, "SELECT has_access FROM users WHERE user_id = ?", (user_id,))
            return bool(row and row["has_access"] == 1)
        finally:
            conn.close()

    def has_any_paid_access(self, user_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ? LIMIT 1",
                (user_id,),
            )
            return row is not None
        finally:
            conn.close()

    def can_view_contact(self, user_id: int, profile_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return row is not None
        finally:
            conn.close()

    def _ensure_user_exists_in_tx(self, conn, user_id: int, has_access: int, now: str) -> None:
        if self.use_pg:
            self._exec(
                conn,
                "INSERT INTO users (user_id, has_access, created_at, last_seen_at) VALUES (?, ?, ?, ?) ON CONFLICT (user_id) DO NOTHING",
                (user_id, has_access, now, now),
            )
        else:
            self._exec(
                conn,
                "INSERT OR IGNORE INTO users (user_id, has_access, created_at, last_seen_at) VALUES (?, ?, ?, ?)",
                (user_id, has_access, now, now),
            )

    def set_full_access(self, user_id: int, granted: bool) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        val = 1 if granted else 0
        conn = self._connect()
        try:
            self._ensure_user_exists_in_tx(conn, user_id, val, now)
            self._exec(conn, "UPDATE users SET has_access = ? WHERE user_id = ?", (val, user_id))
            conn.commit()
        finally:
            conn.close()

    def grant_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._connect()
        try:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            self._grant_contact_in_tx(conn, user_id, profile_id, now)
            conn.commit()
        finally:
            conn.close()

    def revoke_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        conn = self._connect()
        try:
            self._exec(
                conn,
                "DELETE FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            conn.commit()
        finally:
            conn.close()

    # --- Анкеты (Номер, Имя, Город, ТГ-ссылка, Фото) ---

    def add_profile(self, profile_id: int, name: str, city: str, tg_link: str, photo_file_id: str) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_link = normalize_tg_link(tg_link)
        conn = self._connect()
        try:
            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO profiles (id, name, city, tg_link, photo_file_id, created_at)
                       VALUES (?, ?, ?, ?, ?, ?)
                       ON CONFLICT (id) DO UPDATE SET
                       name = EXCLUDED.name,
                       city = EXCLUDED.city,
                       tg_link = EXCLUDED.tg_link,
                       photo_file_id = EXCLUDED.photo_file_id,
                       created_at = EXCLUDED.created_at""",
                    (profile_id, name.strip(), city.strip(), clean_link, photo_file_id, now),
                )
            else:
                self._exec(
                    conn,
                    """INSERT OR REPLACE INTO profiles (id, name, city, tg_link, photo_file_id, created_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (profile_id, name.strip(), city.strip(), clean_link, photo_file_id, now),
                )
            conn.commit()
        finally:
            conn.close()
        return profile_id

    def update_profile(
        self,
        profile_id: int,
        name: Optional[str] = None,
        city: Optional[str] = None,
        tg_link: Optional[str] = None,
        photo_file_id: Optional[str] = None,
    ) -> None:
        conn = self._connect()
        try:
            if name is not None:
                self._exec(conn, "UPDATE profiles SET name = ? WHERE id = ?", (name.strip(), profile_id))
            if city is not None:
                self._exec(conn, "UPDATE profiles SET city = ? WHERE id = ?", (city.strip(), profile_id))
            if tg_link is not None:
                self._exec(conn, "UPDATE profiles SET tg_link = ? WHERE id = ?", (normalize_tg_link(tg_link), profile_id))
            if photo_file_id is not None:
                self._exec(conn, "UPDATE profiles SET photo_file_id = ? WHERE id = ?", (photo_file_id, profile_id))
            conn.commit()
        finally:
            conn.close()

    def delete_profile(self, profile_id: int) -> bool:
        conn = self._connect()
        try:
            cur = self._exec(conn, "DELETE FROM profiles WHERE id = ?", (profile_id,))
            conn.commit()
            return cur.rowcount > 0
        finally:
            conn.close()

    def get_profile_by_id(self, profile_id: int) -> Optional[dict]:
        conn = self._connect()
        try:
            return self._fetchone(
                conn,
                "SELECT id, name, city, tg_link, photo_file_id, created_at FROM profiles WHERE id = ?",
                (profile_id,),
            )
        finally:
            conn.close()

    def get_adjacent_profile(self, current_id: Optional[int], direction: str = "next") -> Optional[dict]:
        conn = self._connect()
        try:
            rows = self._fetchall(conn, "SELECT id FROM profiles ORDER BY id ASC")
            ids = [int(r["id"]) for r in rows]
            if not ids:
                return None
            if current_id is None or current_id not in ids:
                chosen_id = ids[0] if direction == "next" else ids[-1]
            else:
                idx = ids.index(current_id)
                chosen_id = ids[(idx + 1) % len(ids)] if direction == "next" else ids[(idx - 1) % len(ids)]
        finally:
            conn.close()
        return self.get_profile_by_id(chosen_id)

    def list_profiles_compact(self, limit: int = 15, offset: int = 0) -> tuple[list[dict], int]:
        conn = self._connect()
        try:
            total_row = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles")
            total = int(total_row["c"]) if total_row else 0
            rows = self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city, p.tg_link,
                          (SELECT COUNT(*) FROM views_log v WHERE v.profile_id = p.id) AS views_total
                   FROM profiles p
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            )
            return rows, total
        finally:
            conn.close()

    # --- Просмотры, аналитика, бэкап и полный сброс ---

    def log_view(self, user_id: int, profile_id: int) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._connect()
        try:
            self._exec(
                conn,
                "INSERT INTO views_log (user_id, profile_id, viewed_at) VALUES (?, ?, ?)",
                (user_id, profile_id, now),
            )
            self._exec(
                conn,
                "UPDATE users SET views_count = COALESCE(views_count, 0) + 1, last_seen_at = ? WHERE user_id = ?",
                (now, user_id),
            )
            row = self._fetchone(
                conn,
                "SELECT COUNT(*) AS c FROM views_log WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            conn.commit()
            return int(row["c"]) if row else 1
        finally:
            conn.close()

    def get_user_profile_views_count(self, user_id: int, profile_id: int) -> int:
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT COUNT(*) AS c FROM views_log WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return int(row["c"]) if row else 0
        finally:
            conn.close()

    def get_profile_views_summary(self, profile_id: int) -> dict:
        conn = self._connect()
        try:
            row = self._fetchone(
                conn,
                "SELECT COUNT(*) AS total_views, COUNT(DISTINCT user_id) AS unique_users FROM views_log WHERE profile_id = ?",
                (profile_id,),
            )
            return {
                "total_views": int(row["total_views"]) if row else 0,
                "unique_users": int(row["unique_users"]) if row else 0,
            }
        finally:
            conn.close()

    def get_all_profiles_views_counts(self, limit: int = 20, offset: int = 0) -> tuple[list[dict], int]:
        conn = self._connect()
        try:
            total_row = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles")
            total = int(total_row["c"]) if total_row else 0
            rows = self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city,
                          COUNT(v.id) AS total_views,
                          COUNT(DISTINCT v.user_id) AS unique_users
                   FROM profiles p
                   LEFT JOIN views_log v ON v.profile_id = p.id
                   GROUP BY p.id, p.name, p.city
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            )
            return rows, total
        finally:
            conn.close()

    def get_top_profiles(self, limit: int = 10) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city,
                          COUNT(v.id) AS total_views,
                          COUNT(DISTINCT v.user_id) AS unique_users
                   FROM profiles p
                   JOIN views_log v ON v.profile_id = p.id
                   GROUP BY p.id, p.name, p.city
                   ORDER BY total_views DESC
                   LIMIT ?""",
                (limit,),
            )
        finally:
            conn.close()

    def get_unviewed_profiles(self, limit: int = 25) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city
                   FROM profiles p
                   LEFT JOIN views_log v ON v.profile_id = p.id
                   WHERE v.id IS NULL
                   ORDER BY p.id ASC
                   LIMIT ?""",
                (limit,),
            )
        finally:
            conn.close()

    def get_profile_viewers(self, profile_id: int, limit: int = 25) -> list[dict]:
        conn = self._connect()
        try:
            return self._fetchall(
                conn,
                """SELECT v.user_id, u.username, u.first_name, COUNT(*) AS cnt
                   FROM views_log v
                   LEFT JOIN users u ON u.user_id = v.user_id
                   WHERE v.profile_id = ?
                   GROUP BY v.user_id, u.username, u.first_name
                   ORDER BY cnt DESC
                   LIMIT ?""",
                (profile_id, limit),
            )
        finally:
            conn.close()

    def get_activity_report(self, days: int = 1) -> dict:
        since = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        conn = self._connect()
        try:
            r_act = self._fetchone(
                conn, "SELECT COUNT(DISTINCT user_id) AS c FROM views_log WHERE viewed_at >= ?", (since,)
            )
            r_views = self._fetchone(conn, "SELECT COUNT(*) AS c FROM views_log WHERE viewed_at >= ?", (since,))
            r_new = self._fetchone(conn, "SELECT COUNT(*) AS c FROM users WHERE created_at >= ?", (since,))
            top_active = self._fetchall(
                conn,
                """SELECT v.user_id, u.username, u.first_name, COUNT(*) AS cnt
                   FROM views_log v
                   LEFT JOIN users u ON u.user_id = v.user_id
                   WHERE v.viewed_at >= ?
                   GROUP BY v.user_id, u.username, u.first_name
                   ORDER BY cnt DESC LIMIT 7""",
                (since,),
            )
            return {
                "active_users": int(r_act["c"]) if r_act else 0,
                "views_period": int(r_views["c"]) if r_views else 0,
                "new_users": int(r_new["c"]) if r_new else 0,
                "top_active": top_active,
            }
        finally:
            conn.close()

    def get_stats(self) -> dict:
        conn = self._connect()
        try:
            p = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles")
            u = self._fetchone(conn, "SELECT COUNT(*) AS c FROM users")
            uf = self._fetchone(conn, "SELECT COUNT(*) AS c FROM users WHERE has_access = 1")
            su = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profile_contacts_access")
            pv = self._fetchone(conn, "SELECT COUNT(*) AS c FROM pending_vip_usernames")
            vt = self._fetchone(conn, "SELECT COUNT(*) AS c FROM views_log")
            return {
                "profiles_total": int(p["c"]) if p else 0,
                "users_total": int(u["c"]) if u else 0,
                "users_full": int(uf["c"]) if uf else 0,
                "single_unlocks": int(su["c"]) if su else 0,
                "pending_vip": int(pv["c"]) if pv else 0,
                "views_total": int(vt["c"]) if vt else 0,
            }
        finally:
            conn.close()

    def create_backup(self, backup_dir: str = "backups") -> str:
        """Создаёт SQLite-снапшот (работает и для Postgres, и для SQLite — кнопка '💾 Бэкап БД' продолжит слать .db)."""
        os.makedirs(backup_dir, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        dst = os.path.join(backup_dir, f"catalog_{ts}.db")

        if not self.use_pg:
            with self._connect() as src_conn:
                dst_conn = sqlite3.connect(dst)
                try:
                    src_conn.backup(dst_conn)
                finally:
                    dst_conn.close()
            return dst

        pg_conn = self._connect()
        lite_conn = sqlite3.connect(dst)
        try:
            lite_conn.executescript("""
                CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, has_access INTEGER, views_count INTEGER, last_catalog_msg_id INTEGER, last_system_msg_id INTEGER, last_payment_msg_id INTEGER, last_viewed_profile_id INTEGER, created_at TEXT, last_seen_at TEXT);
                CREATE TABLE pending_vip_usernames (username TEXT PRIMARY KEY, full_access INTEGER, profile_ids TEXT, added_at TEXT);
                CREATE TABLE profiles (id INTEGER PRIMARY KEY, name TEXT, city TEXT, tg_link TEXT, photo_file_id TEXT, created_at TEXT);
                CREATE TABLE profile_contacts_access (user_id INTEGER, profile_id INTEGER, granted_at TEXT, PRIMARY KEY (user_id, profile_id));
                CREATE TABLE views_log (id INTEGER PRIMARY KEY, user_id INTEGER, profile_id INTEGER, viewed_at TEXT);
                CREATE TABLE username_history (id INTEGER PRIMARY KEY, user_id INTEGER, old_username TEXT, new_username TEXT, old_name TEXT, new_name TEXT, changed_at TEXT);
                CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
            """)
            for tbl in ["users", "pending_vip_usernames", "profiles", "profile_contacts_access", "views_log", "username_history", "settings"]:
                rows = self._fetchall(pg_conn, f"SELECT * FROM {tbl}")
                if rows:
                    cols = list(rows[0].keys())
                    placeholders = ", ".join(["?"] * len(cols))
                    lite_conn.executemany(
                        f"INSERT INTO {tbl} ({', '.join(cols)}) VALUES ({placeholders})",
                        [tuple(r[c] for c in cols) for r in rows],
                    )
            lite_conn.commit()
        finally:
            lite_conn.close()
            pg_conn.close()
        return dst

    def reset_all_data(self) -> None:
        conn = self._connect()
        try:
            for tbl in [
                "views_log",
                "profile_contacts_access",
                "username_history",
                "pending_vip_usernames",
                "profiles",
                "users",
            ]:
                self._exec(conn, f"DELETE FROM {tbl}")
            self._exec(
                conn,
                "DELETE FROM settings WHERE key NOT IN ('active_admin_id', 'vip_channel_id', 'vip_channel_url')",
            )
            conn.commit()
        finally:
            conn.close()
