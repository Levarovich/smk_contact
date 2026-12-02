import os
import sqlite3
from datetime import datetime, timedelta
from typing import Optional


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
        self.primary_admin_id = int(primary_admin_id or 0)
        self.backup_admin_id = int(backup_admin_id or 0)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    has_access INTEGER DEFAULT 0,
                    views_count INTEGER DEFAULT 0,
                    last_catalog_msg_id INTEGER,
                    last_system_msg_id INTEGER,
                    last_payment_msg_id INTEGER,
                    last_viewed_profile_id INTEGER,
                    created_at TEXT,
                    last_seen_at TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pending_vip_usernames (
                    username TEXT PRIMARY KEY,
                    full_access INTEGER DEFAULT 1,
                    profile_ids TEXT DEFAULT '',
                    added_at TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS profiles (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    city TEXT NOT NULL,
                    tg_link TEXT NOT NULL,
                    photo_file_id TEXT NOT NULL,
                    created_at TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS profile_contacts_access (
                    user_id INTEGER NOT NULL,
                    profile_id INTEGER NOT NULL,
                    granted_at TEXT,
                    PRIMARY KEY (user_id, profile_id)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS views_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    profile_id INTEGER NOT NULL,
                    viewed_at TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS username_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    old_username TEXT,
                    new_username TEXT,
                    old_name TEXT,
                    new_name TEXT,
                    changed_at TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            """)

            user_cols = {r["name"] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
            for col_def in [
                ("first_name", "TEXT"),
                ("has_access", "INTEGER DEFAULT 0"),
                ("views_count", "INTEGER DEFAULT 0"),
                ("last_catalog_msg_id", "INTEGER"),
                ("last_system_msg_id", "INTEGER"),
                ("last_payment_msg_id", "INTEGER"),
                ("last_viewed_profile_id", "INTEGER"),
                ("created_at", "TEXT"),
                ("last_seen_at", "TEXT"),
            ]:
                if col_def[0] not in user_cols:
                    conn.execute(f"ALTER TABLE users ADD COLUMN {col_def[0]} {col_def[1]}")

            prof_cols = {r["name"] for r in conn.execute("PRAGMA table_info(profiles)").fetchall()}
            if "name" not in prof_cols:
                conn.execute("ALTER TABLE profiles ADD COLUMN name TEXT DEFAULT 'Анкета'")
            if "city" not in prof_cols:
                conn.execute("ALTER TABLE profiles ADD COLUMN city TEXT DEFAULT '—'")
            if "tg_link" not in prof_cols:
                conn.execute("ALTER TABLE profiles ADD COLUMN tg_link TEXT DEFAULT ''")

            if self.primary_admin_id:
                conn.execute(
                    "INSERT OR IGNORE INTO settings (key, value) VALUES ('active_admin_id', ?)",
                    (str(self.primary_admin_id),),
                )
            conn.commit()

    # --- Управление правами админов и VIP-каналом ---

    def get_active_admin_id(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key = 'active_admin_id'").fetchone()
            if row and str(row["value"]).isdigit():
                return int(row["value"])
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

    def failover_to_backup(self) -> int:
        target = self.backup_admin_id or self.primary_admin_id
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('active_admin_id', ?)",
                (str(target),),
            )
            conn.commit()
        return target

    def restore_primary_admin(self) -> int:
        target = self.primary_admin_id or self.backup_admin_id
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('active_admin_id', ?)",
                (str(target),),
            )
            conn.commit()
        return target

    def get_vip_channel_id(self, default_id: int = 0) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key = 'vip_channel_id'").fetchone()
            if row and row["value"]:
                try:
                    return int(row["value"])
                except ValueError:
                    pass
        return default_id

    def set_vip_channel_id(self, channel_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('vip_channel_id', ?)",
                (str(channel_id),),
            )
            conn.commit()

    def get_vip_channel_url(self, default_url: str = "") -> str:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key = 'vip_channel_url'").fetchone()
            if row and row["value"]:
                return str(row["value"]).strip()
        return default_url

    def set_vip_channel_url(self, url: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('vip_channel_url', ?)",
                (url.strip(),),
            )
            conn.commit()

    # --- Шаблон карты и служебные message_id для одного окна ---

    def get_saved_card_template(self) -> Optional[str]:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key = 'card_template'").fetchone()
            return row["value"] if row and row["value"] else None

    def set_saved_card_template(self, text: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('card_template', ?)",
                (text,),
            )
            conn.commit()

    def get_user_window_state(self, user_id: int) -> dict:
        with self._connect() as conn:
            row = conn.execute(
                """SELECT last_catalog_msg_id, last_system_msg_id, last_payment_msg_id, last_viewed_profile_id
                   FROM users WHERE user_id = ?""",
                (user_id,),
            ).fetchone()
            if not row:
                return {
                    "last_catalog_msg_id": None,
                    "last_system_msg_id": None,
                    "last_payment_msg_id": None,
                    "last_viewed_profile_id": None,
                }
            return dict(row)

    def get_last_catalog_msg_id(self, user_id: int) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute("SELECT last_catalog_msg_id FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return int(row["last_catalog_msg_id"]) if row and row["last_catalog_msg_id"] else None

    def set_last_catalog_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE users SET last_catalog_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

    def get_last_system_msg_id(self, user_id: int) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute("SELECT last_system_msg_id FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return int(row["last_system_msg_id"]) if row and row["last_system_msg_id"] else None

    def set_last_system_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE users SET last_system_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

    def get_last_payment_msg_id(self, user_id: int) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute("SELECT last_payment_msg_id FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return int(row["last_payment_msg_id"]) if row and row["last_payment_msg_id"] else None

    def set_last_payment_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE users SET last_payment_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

    def get_last_viewed_profile_id(self, user_id: int) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute("SELECT last_viewed_profile_id FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return int(row["last_viewed_profile_id"]) if row and row["last_viewed_profile_id"] else None

    def set_last_viewed_profile_id(self, user_id: int, profile_id: Optional[int]) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE users SET last_viewed_profile_id = ? WHERE user_id = ?", (profile_id, user_id))
            conn.commit()

    # --- Пользователи, предзагрузка купивших и история смены ников ---

    def find_user_id_by_username(self, username: str) -> Optional[int]:
        clean = (username or "").strip().lstrip("@").lower()
        if not clean:
            return None
        with self._connect() as conn:
            row = conn.execute(
                "SELECT user_id FROM users WHERE LOWER(username) = ? LIMIT 1",
                (clean,),
            ).fetchone()
            return int(row["user_id"]) if row else None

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
        with self._connect() as conn:
            row = conn.execute(
                "SELECT full_access, profile_ids FROM pending_vip_usernames WHERE username = ?",
                (clean,),
            ).fetchone()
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
            conn.execute(
                """INSERT OR REPLACE INTO pending_vip_usernames (username, full_access, profile_ids, added_at)
                   VALUES (?, ?, ?, ?)""",
                (clean, cur_full, pids_str, now),
            )
            conn.commit()

    def get_pending_vip_list(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT username, full_access, profile_ids, added_at FROM pending_vip_usernames ORDER BY added_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def upsert_user(self, user_id: int, username: Optional[str], first_name: Optional[str]) -> bool:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_un = (username or "").strip().lstrip("@") or None
        clean_fn = (first_name or "").strip() or None

        with self._connect() as conn:
            pending = None
            if clean_un:
                pending = conn.execute(
                    "SELECT full_access, profile_ids FROM pending_vip_usernames WHERE username = ?",
                    (clean_un.lower(),),
                ).fetchone()

            row = conn.execute(
                "SELECT username, first_name, has_access FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()

            if row is None:
                initial_access = 1 if (pending and int(pending["full_access"]) == 1) else 0
                conn.execute(
                    """INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                       VALUES (?, ?, ?, ?, 0, ?, ?)""",
                    (user_id, clean_un, clean_fn, initial_access, now, now),
                )
                is_new = True
            else:
                old_un = (row["username"] or "").strip() or None
                old_fn = (row["first_name"] or "").strip() or None
                if old_un != clean_un or old_fn != clean_fn:
                    conn.execute(
                        """INSERT INTO username_history (user_id, old_username, new_username, old_name, new_name, changed_at)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (user_id, old_un, clean_un, old_fn, clean_fn, now),
                    )
                new_access = 1 if (int(row["has_access"] or 0) == 1 or (pending and int(pending["full_access"]) == 1)) else 0
                conn.execute(
                    "UPDATE users SET username = ?, first_name = ?, has_access = ?, last_seen_at = ? WHERE user_id = ?",
                    (clean_un, clean_fn, new_access, now, user_id),
                )
                is_new = False

            if pending and clean_un:
                for pid_str in (pending["profile_ids"] or "").split(","):
                    if pid_str.strip().isdigit():
                        conn.execute(
                            "INSERT OR REPLACE INTO profile_contacts_access (user_id, profile_id, granted_at) VALUES (?, ?, ?)",
                            (user_id, int(pid_str.strip()), now),
                        )
                conn.execute("DELETE FROM pending_vip_usernames WHERE username = ?", (clean_un.lower(),))

            conn.commit()
            return is_new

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
        with self._connect() as conn:
            row = conn.execute(
                "SELECT username, first_name, has_access FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            if row is None:
                conn.execute(
                    """INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                       VALUES (?, ?, ?, ?, 0, ?, ?)""",
                    (user_id, clean_un, clean_fn, 1 if full_access else 0, now, now),
                )
            else:
                final_un = clean_un or row["username"]
                final_fn = clean_fn or row["first_name"]
                final_acc = 1 if (full_access or int(row["has_access"] or 0) == 1) else 0
                conn.execute(
                    "UPDATE users SET username = ?, first_name = ?, has_access = ? WHERE user_id = ?",
                    (final_un, final_fn, final_acc, user_id),
                )
            if profile_id is not None:
                conn.execute(
                    "INSERT OR REPLACE INTO profile_contacts_access (user_id, profile_id, granted_at) VALUES (?, ?, ?)",
                    (user_id, int(profile_id), now),
                )
            if clean_un:
                conn.execute("DELETE FROM pending_vip_usernames WHERE username = ?", (clean_un.lower(),))
            conn.commit()

    def get_users_for_username_watch(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT user_id, username, first_name FROM users").fetchall()
            return [dict(r) for r in rows]

    def log_user_identity_change(
        self,
        user_id: int,
        old_un: Optional[str],
        new_un: Optional[str],
        old_fn: Optional[str],
        new_fn: Optional[str],
    ) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        with self._connect() as conn:
            conn.execute(
                """INSERT INTO username_history (user_id, old_username, new_username, old_name, new_name, changed_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (user_id, old_un, new_un, old_fn, new_fn, now),
            )
            conn.execute(
                "UPDATE users SET username = ?, first_name = ? WHERE user_id = ?",
                (new_un, new_fn, user_id),
            )
            conn.commit()

    def get_username_history(self, user_id: int, limit: int = 20) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT old_username, new_username, old_name, new_name, changed_at
                   FROM username_history WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def list_users(self, limit: int = 30) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT u.user_id, u.username, u.first_name, u.has_access, u.views_count,
                          (SELECT COUNT(*) FROM profile_contacts_access pca WHERE pca.user_id = u.user_id) AS single_cnt
                   FROM users u
                   ORDER BY u.last_seen_at DESC LIMIT ?""",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_broadcast_recipients(self, only_with_access: bool = True) -> list[int]:
        with self._connect() as conn:
            if only_with_access:
                rows = conn.execute(
                    """SELECT DISTINCT user_id FROM users
                       WHERE has_access = 1
                          OR user_id IN (SELECT DISTINCT user_id FROM profile_contacts_access)"""
                ).fetchall()
            else:
                rows = conn.execute("SELECT user_id FROM users").fetchall()
            return [int(r["user_id"]) for r in rows]

    # --- Доступы (полный доступ ко всем или точечный к анкете #ID) ---

    def has_full_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True
        with self._connect() as conn:
            row = conn.execute("SELECT has_access FROM users WHERE user_id = ?", (user_id,)).fetchone()
            return bool(row and row["has_access"] == 1)

    def has_any_paid_access(self, user_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM profile_contacts_access WHERE user_id = ? LIMIT 1",
                (user_id,),
            ).fetchone()
            return row is not None

    def can_view_contact(self, user_id: int, profile_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            ).fetchone()
            return row is not None

    def set_full_access(self, user_id: int, granted: bool) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        val = 1 if granted else 0
        with self._connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO users (user_id, has_access, created_at, last_seen_at) VALUES (?, ?, ?, ?)",
                (user_id, val, now, now),
            )
            conn.execute("UPDATE users SET has_access = ? WHERE user_id = ?", (val, user_id))
            conn.commit()

    def grant_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        with self._connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO users (user_id, has_access, created_at, last_seen_at) VALUES (?, 0, ?, ?)",
                (user_id, now, now),
            )
            conn.execute(
                "INSERT OR REPLACE INTO profile_contacts_access (user_id, profile_id, granted_at) VALUES (?, ?, ?)",
                (user_id, profile_id, now),
            )
            conn.commit()

    def revoke_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                "DELETE FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            conn.commit()

    # --- Анкеты (Номер, Имя, Город, ТГ-ссылка, Фото) ---

    def add_profile(self, profile_id: int, name: str, city: str, tg_link: str, photo_file_id: str) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_link = normalize_tg_link(tg_link)
        with self._connect() as conn:
            cols_info = conn.execute("PRAGMA table_info(profiles)").fetchall()
            values_map: dict[str, object] = {
                "id": profile_id,
                "name": name.strip(),
                "city": city.strip(),
                "tg_link": clean_link,
                "photo_file_id": photo_file_id,
                "created_at": now,
            }
            for col in cols_info:
                cname = col["name"]
                if cname not in values_map and col["notnull"] == 1 and col["dflt_value"] is None:
                    values_map[cname] = ""

            cols = ", ".join(values_map.keys())
            placeholders = ", ".join(["?"] * len(values_map))
            conn.execute(
                f"INSERT OR REPLACE INTO profiles ({cols}) VALUES ({placeholders})",
                tuple(values_map.values()),
            )
            conn.commit()
        return profile_id

    def update_profile(
        self,
        profile_id: int,
        name: Optional[str] = None,
        city: Optional[str] = None,
        tg_link: Optional[str] = None,
        photo_file_id: Optional[str] = None,
    ) -> None:
        with self._connect() as conn:
            if name is not None:
                conn.execute("UPDATE profiles SET name = ? WHERE id = ?", (name.strip(), profile_id))
            if city is not None:
                conn.execute("UPDATE profiles SET city = ? WHERE id = ?", (city.strip(), profile_id))
            if tg_link is not None:
                conn.execute("UPDATE profiles SET tg_link = ? WHERE id = ?", (normalize_tg_link(tg_link), profile_id))
            if photo_file_id is not None:
                conn.execute("UPDATE profiles SET photo_file_id = ? WHERE id = ?", (photo_file_id, profile_id))
            conn.commit()

    def delete_profile(self, profile_id: int) -> bool:
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM profiles WHERE id = ?", (profile_id,))
            conn.commit()
            return cur.rowcount > 0

    def get_profile_by_id(self, profile_id: int) -> Optional[dict]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT id, name, city, tg_link, photo_file_id, created_at FROM profiles WHERE id = ?",
                (profile_id,),
            ).fetchone()
            return dict(row) if row else None

    def get_adjacent_profile(self, current_id: Optional[int], direction: str = "next") -> Optional[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT id FROM profiles ORDER BY id ASC").fetchall()
            ids = [int(r["id"]) for r in rows]
            if not ids:
                return None
            if current_id is None or current_id not in ids:
                chosen_id = ids[0] if direction == "next" else ids[-1]
            else:
                idx = ids.index(current_id)
                chosen_id = ids[(idx + 1) % len(ids)] if direction == "next" else ids[(idx - 1) % len(ids)]
            return self.get_profile_by_id(chosen_id)

    def list_profiles_compact(self, limit: int = 15, offset: int = 0) -> tuple[list[dict], int]:
        with self._connect() as conn:
            total = int(conn.execute("SELECT COUNT(*) AS c FROM profiles").fetchone()["c"])
            rows = conn.execute(
                """SELECT p.id, p.name, p.city, p.tg_link,
                          (SELECT COUNT(*) FROM views_log v WHERE v.profile_id = p.id) AS views_total
                   FROM profiles p
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            ).fetchall()
            return [dict(r) for r in rows], total

    # --- Просмотры, аналитика, бэкап и полный сброс ---

    def log_view(self, user_id: int, profile_id: int) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO views_log (user_id, profile_id, viewed_at) VALUES (?, ?, ?)",
                (user_id, profile_id, now),
            )
            conn.execute(
                "UPDATE users SET views_count = COALESCE(views_count, 0) + 1, last_seen_at = ? WHERE user_id = ?",
                (now, user_id),
            )
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM views_log WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            ).fetchone()
            conn.commit()
            return int(row["c"]) if row else 1

    def get_user_profile_views_count(self, user_id: int, profile_id: int) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM views_log WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            ).fetchone()
            return int(row["c"]) if row else 0

    def get_profile_views_summary(self, profile_id: int) -> dict:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS total_views, COUNT(DISTINCT user_id) AS unique_users FROM views_log WHERE profile_id = ?",
                (profile_id,),
            ).fetchone()
            return {
                "total_views": int(row["total_views"]) if row else 0,
                "unique_users": int(row["unique_users"]) if row else 0,
            }

    def get_all_profiles_views_counts(self, limit: int = 20, offset: int = 0) -> tuple[list[dict], int]:
        with self._connect() as conn:
            total = int(conn.execute("SELECT COUNT(*) AS c FROM profiles").fetchone()["c"])
            rows = conn.execute(
                """SELECT p.id, p.name, p.city,
                          COUNT(v.id) AS total_views,
                          COUNT(DISTINCT v.user_id) AS unique_users
                   FROM profiles p
                   LEFT JOIN views_log v ON v.profile_id = p.id
                   GROUP BY p.id
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            ).fetchall()
            return [dict(r) for r in rows], total

    def get_top_profiles(self, limit: int = 10) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT p.id, p.name, p.city,
                          COUNT(v.id) AS total_views,
                          COUNT(DISTINCT v.user_id) AS unique_users
                   FROM profiles p
                   JOIN views_log v ON v.profile_id = p.id
                   GROUP BY p.id
                   ORDER BY total_views DESC
                   LIMIT ?""",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_unviewed_profiles(self, limit: int = 25) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT p.id, p.name, p.city
                   FROM profiles p
                   LEFT JOIN views_log v ON v.profile_id = p.id
                   WHERE v.id IS NULL
                   ORDER BY p.id ASC
                   LIMIT ?""",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_profile_viewers(self, profile_id: int, limit: int = 25) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT v.user_id, u.username, u.first_name, COUNT(*) AS cnt
                   FROM views_log v
                   LEFT JOIN users u ON u.user_id = v.user_id
                   WHERE v.profile_id = ?
                   GROUP BY v.user_id
                   ORDER BY cnt DESC
                   LIMIT ?""",
                (profile_id, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_activity_report(self, days: int = 1) -> dict:
        since = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        with self._connect() as conn:
            active_users = int(
                conn.execute(
                    "SELECT COUNT(DISTINCT user_id) AS c FROM views_log WHERE viewed_at >= ?", (since,)
                ).fetchone()["c"]
            )
            views_period = int(
                conn.execute("SELECT COUNT(*) AS c FROM views_log WHERE viewed_at >= ?", (since,)).fetchone()["c"]
            )
            new_users = int(
                conn.execute("SELECT COUNT(*) AS c FROM users WHERE created_at >= ?", (since,)).fetchone()["c"]
            )
            top_active = [
                dict(r)
                for r in conn.execute(
                    """SELECT v.user_id, u.username, u.first_name, COUNT(*) AS cnt
                       FROM views_log v
                       LEFT JOIN users u ON u.user_id = v.user_id
                       WHERE v.viewed_at >= ?
                       GROUP BY v.user_id
                       ORDER BY cnt DESC LIMIT 7""",
                    (since,),
                ).fetchall()
            ]
            return {
                "active_users": active_users,
                "views_period": views_period,
                "new_users": new_users,
                "top_active": top_active,
            }

    def get_stats(self) -> dict:
        with self._connect() as conn:
            profiles_total = int(conn.execute("SELECT COUNT(*) AS c FROM profiles").fetchone()["c"])
            users_total = int(conn.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"])
            users_full = int(conn.execute("SELECT COUNT(*) AS c FROM users WHERE has_access = 1").fetchone()["c"])
            single_unlocks = int(conn.execute("SELECT COUNT(*) AS c FROM profile_contacts_access").fetchone()["c"])
            pending_vip = int(conn.execute("SELECT COUNT(*) AS c FROM pending_vip_usernames").fetchone()["c"])
            views_total = int(conn.execute("SELECT COUNT(*) AS c FROM views_log").fetchone()["c"])
            return {
                "profiles_total": profiles_total,
                "users_total": users_total,
                "users_full": users_full,
                "single_unlocks": single_unlocks,
                "pending_vip": pending_vip,
                "views_total": views_total,
            }

    def create_backup(self, backup_dir: str = "backups") -> str:
        os.makedirs(backup_dir, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        dst = os.path.join(backup_dir, f"catalog_{ts}.db")
        with self._connect() as src_conn:
            dst_conn = sqlite3.connect(dst)
            try:
                src_conn.backup(dst_conn)
            finally:
                dst_conn.close()
        return dst

    def reset_all_data(self) -> None:
        with self._connect() as conn:
            conn.executescript("""
                DELETE FROM views_log;
                DELETE FROM profile_contacts_access;
                DELETE FROM username_history;
                DELETE FROM pending_vip_usernames;
                DELETE FROM profiles;
                DELETE FROM users;
                DELETE FROM settings WHERE key NOT IN ('active_admin_id', 'vip_channel_id', 'vip_channel_url');
            """)
            conn.commit()