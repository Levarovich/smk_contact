import sqlite3
import time
from typing import Any, Optional


class Database:
    def __init__(self, db_path: str = "catalog.db", primary_admin_id: int = 0, backup_admin_id: int = 0):
        self.db_path = db_path
        self.primary_admin_id = int(primary_admin_id)
        self.backup_admin_id = int(backup_admin_id)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    has_access INTEGER NOT NULL DEFAULT 0,
                    views_count INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL,
                    last_seen_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS profiles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    photo_file_id TEXT NOT NULL,
                    bio TEXT NOT NULL,
                    tg_username TEXT,
                    tg_link TEXT,
                    target_user_id INTEGER,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS view_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    profile_id INTEGER NOT NULL,
                    viewed_at INTEGER NOT NULL,
                    FOREIGN KEY (user_id) REFERENCES users (user_id),
                    FOREIGN KEY (profile_id) REFERENCES profiles (id)
                );

                CREATE TABLE IF NOT EXISTS system_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            # По умолчанию активный главный админ — primary_admin_id
            cur = conn.execute("SELECT value FROM system_state WHERE key = 'active_admin_id'")
            if cur.fetchone() is None and self.primary_admin_id:
                conn.execute(
                    "INSERT INTO system_state (key, value) VALUES ('active_admin_id', ?)",
                    (str(self.primary_admin_id),),
                )
            conn.commit()

    # --- Пользователи и доступы ---

    def upsert_user(self, user_id: int, username: Optional[str], first_name: Optional[str]) -> bool:
        """Возвращает True, если пользователь зашёл впервые."""
        now = int(time.time())
        with self._connect() as conn:
            cur = conn.execute("SELECT user_id FROM users WHERE user_id = ?", (user_id,))
            exists = cur.fetchone() is not None
            if not exists:
                conn.execute(
                    """
                    INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                    VALUES (?, ?, ?, 0, 0, ?, ?)
                    """,
                    (user_id, username, first_name, now, now),
                )
            else:
                conn.execute(
                    """
                    UPDATE users
                    SET username = ?, first_name = ?, last_seen_at = ?
                    WHERE user_id = ?
                    """,
                    (username, first_name, now, user_id),
                )
            conn.commit()
        return not exists

    def set_access(self, user_id: int, has_access: bool) -> bool:
        now = int(time.time())
        with self._connect() as conn:
            cur = conn.execute("SELECT user_id FROM users WHERE user_id = ?", (user_id,))
            if cur.fetchone() is None:
                conn.execute(
                    """
                    INSERT INTO users (user_id, username, first_name, has_access, views_count, created_at, last_seen_at)
                    VALUES (?, NULL, NULL, ?, 0, ?, ?)
                    """,
                    (user_id, 1 if has_access else 0, now, now),
                )
            else:
                conn.execute(
                    "UPDATE users SET has_access = ?, last_seen_at = ? WHERE user_id = ?",
                    (1 if has_access else 0, now, user_id),
                )
            conn.commit()
        return True

    def has_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True
        with self._connect() as conn:
            cur = conn.execute("SELECT has_access FROM users WHERE user_id = ?", (user_id,))
            row = cur.fetchone()
            return bool(row and row["has_access"] == 1)

    def get_user(self, user_id: int) -> Optional[dict[str, Any]]:
        with self._connect() as conn:
            cur = conn.execute("SELECT * FROM users WHERE user_id = ?", (user_id,))
            row = cur.fetchone()
            return dict(row) if row else None

    def list_users(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT * FROM users ORDER BY last_seen_at DESC LIMIT ?",
                (limit,),
            )
            return [dict(r) for r in cur.fetchall()]

    # --- Две админки и перехват прав ---

    def is_any_admin(self, user_id: int) -> bool:
        return user_id in {self.primary_admin_id, self.backup_admin_id} and user_id != 0

    def get_active_admin_id(self) -> int:
        with self._connect() as conn:
            cur = conn.execute("SELECT value FROM system_state WHERE key = 'active_admin_id'")
            row = cur.fetchone()
            if row and row["value"].isdigit():
                return int(row["value"])
        return self.primary_admin_id or self.backup_admin_id

    def set_active_admin_id(self, admin_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO system_state (key, value) VALUES ('active_admin_id', ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (str(admin_id),),
            )
            conn.commit()

    def failover_to_backup(self) -> int:
        """Перебрасывает права на резервного админа."""
        if self.backup_admin_id:
            self.set_active_admin_id(self.backup_admin_id)
            return self.backup_admin_id
        return self.get_active_admin_id()

    def restore_primary_admin(self) -> int:
        """Возвращает права на основного админа."""
        if self.primary_admin_id:
            self.set_active_admin_id(self.primary_admin_id)
            return self.primary_admin_id
        return self.get_active_admin_id()

    def can_manage_catalog_and_access(self, user_id: int) -> bool:
        """
        Права на выкладку анкет и выдачу доступов:
        - основной админ имеет их всегда;
        - резервный админ получает их при перехвате (active_admin_id == backup_admin_id)
          или если primary_admin_id не задан.
        """
        if not self.is_any_admin(user_id):
            return False
        if user_id == self.primary_admin_id:
            return True
        if user_id == self.backup_admin_id:
            return self.get_active_admin_id() == self.backup_admin_id or not self.primary_admin_id
        return False

    # --- Анкеты ---

    def add_profile(
        self,
        photo_file_id: str,
        bio: str,
        tg_username: Optional[str] = None,
        tg_link: Optional[str] = None,
        target_user_id: Optional[int] = None,
    ) -> int:
        now = int(time.time())
        clean_username = tg_username.lstrip("@").strip() if tg_username else None
        final_link = tg_link.strip() if tg_link else (f"https://t.me/{clean_username}" if clean_username else None)

        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO profiles (photo_file_id, bio, tg_username, tg_link, target_user_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (photo_file_id, bio, clean_username, final_link, target_user_id, now, now),
            )
            conn.commit()
            return int(cur.lastrowid)

    def get_profile_by_id(self, profile_id: int) -> Optional[dict[str, Any]]:
        with self._connect() as conn:
            cur = conn.execute("SELECT * FROM profiles WHERE id = ?", (profile_id,))
            row = cur.fetchone()
            return dict(row) if row else None

    def get_adjacent_profile(self, current_id: Optional[int], direction: str) -> Optional[dict[str, Any]]:
        """direction: 'next' или 'prev'."""
        with self._connect() as conn:
            if current_id is None:
                cur = conn.execute("SELECT * FROM profiles ORDER BY id ASC LIMIT 1")
            elif direction == "next":
                cur = conn.execute("SELECT * FROM profiles WHERE id > ? ORDER BY id ASC LIMIT 1", (current_id,))
            else:
                cur = conn.execute("SELECT * FROM profiles WHERE id < ? ORDER BY id DESC LIMIT 1", (current_id,))
            row = cur.fetchone()
            return dict(row) if row else None

    def get_profiles_for_username_watch(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT id, tg_username, tg_link, target_user_id FROM profiles WHERE target_user_id IS NOT NULL"
            )
            return [dict(r) for r in cur.fetchall()]

    def update_profile_username(self, profile_id: int, new_username: Optional[str]) -> Optional[str]:
        now = int(time.time())
        clean = new_username.lstrip("@").strip() if new_username else None
        new_link = f"https://t.me/{clean}" if clean else None
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE profiles
                SET tg_username = ?, tg_link = ?, updated_at = ?
                WHERE id = ?
                """,
                (clean, new_link, now, profile_id),
            )
            conn.commit()
        return new_link

    # --- Просмотры и счётчик ---

    def log_view(self, user_id: int, profile_id: int) -> int:
        now = int(time.time())
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO view_logs (user_id, profile_id, viewed_at) VALUES (?, ?, ?)",
                (user_id, profile_id, now),
            )
            conn.execute(
                "UPDATE users SET views_count = views_count + 1, last_seen_at = ? WHERE user_id = ?",
                (now, user_id),
            )
            cur = conn.execute("SELECT views_count FROM users WHERE user_id = ?", (user_id,))
            row = cur.fetchone()
            conn.commit()
            return int(row["views_count"]) if row else 0
