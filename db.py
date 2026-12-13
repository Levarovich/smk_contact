import os
import sqlite3
from datetime import datetime, timedelta
from typing import Optional

try:
    import psycopg2
    import psycopg2.extras
    from psycopg2 import pool as pg_pool
except ImportError:
    psycopg2 = None  # type: ignore[assignment]
    pg_pool = None  # type: ignore[assignment]


def normalize_tg_link(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    if val.isdigit():
        return f"tg://user?id={val}"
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


def extract_tg_user_id_from_link(tg_link: str) -> Optional[int]:
    val = (tg_link or "").strip()
    if val.isdigit():
        return int(val)
    if val.startswith("tg://user?id="):
        tail = val[len("tg://user?id="):].split("&", maxsplit=1)[0].strip()
        if tail.isdigit():
            return int(tail)
    return None


class Database:
    def __init__(
        self,
        db_path: str = "catalog.db",
        primary_admin_id: int = 0,
        backup_admin_id: int = 0,
    ) -> None:
        self.db_path = db_path
        self.database_url = (os.getenv("DATABASE_URL") or "").strip()
        if self.database_url.startswith("postgres://"):
            self.database_url = "postgresql://" + self.database_url[len("postgres://"):]

        self.use_pg = bool(self.database_url)
        if self.use_pg and (psycopg2 is None or pg_pool is None):
            raise RuntimeError("Задан DATABASE_URL, но не установлен psycopg2-binary в requirements.txt")

        self.primary_admin_id = int(primary_admin_id or 0)
        self.backup_admin_id = int(backup_admin_id or 0)
        self._pg_pool = None

        if self.use_pg:
            self._pg_pool = pg_pool.SimpleConnectionPool(
                minconn=1,
                maxconn=10,
                dsn=self.database_url,
                cursor_factory=psycopg2.extras.RealDictCursor,
                connect_timeout=10,
                keepalives=1,
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=5,
            )

        self._init_db()

    def _get_conn(self):
        if self.use_pg and self._pg_pool is not None:
            conn = self._pg_pool.getconn()
            if getattr(conn, "closed", 0):
                self._pg_pool.putconn(conn, close=True)
                conn = self._pg_pool.getconn()
            return conn
        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _put_conn(self, conn, close: bool = False) -> None:
        if conn is None:
            return
        if self.use_pg and self._pg_pool is not None:
            try:
                if not close and not getattr(conn, "closed", 0) and getattr(conn, "info", None):
                    status = conn.get_transaction_status()
                    if status == psycopg2.extensions.TRANSACTION_STATUS_INERROR:
                        conn.rollback()
            except Exception:
                close = True
            try:
                self._pg_pool.putconn(conn, close=close)
            except Exception:
                try:
                    conn.close()
                except Exception:
                    pass
            return
        try:
            conn.close()
        except Exception:
            pass

    def _connect(self):
        return self._get_conn()

    def _q(self, sql: str) -> str:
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

    def _adapt_bytes(self, data: Optional[bytes]):
        if data is None:
            return None
        if self.use_pg and psycopg2 is not None:
            return psycopg2.Binary(data)
        return data

    def _init_db(self) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            id_serial = "SERIAL PRIMARY KEY" if self.use_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
            bigint_type = "BIGINT" if self.use_pg else "INTEGER"
            blob_type = "BYTEA" if self.use_pg else "BLOB"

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
                    filter_city TEXT,
                    created_at TEXT,
                    last_seen_at TEXT
                )
            """)
            if self.use_pg:
                self._exec(conn, "ALTER TABLE users ADD COLUMN IF NOT EXISTS filter_city TEXT")
            else:
                ucols = [r["name"] for r in self._fetchall(conn, "PRAGMA table_info(users)")]
                if "filter_city" not in ucols:
                    self._exec(conn, "ALTER TABLE users ADD COLUMN filter_city TEXT")

            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS user_topics (
                    user_id {bigint_type} PRIMARY KEY,
                    forum_id {bigint_type} NOT NULL,
                    thread_id {bigint_type} NOT NULL,
                    created_at TEXT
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
            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS profiles (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    city TEXT NOT NULL,
                    tg_link TEXT NOT NULL,
                    tg_user_id {bigint_type},
                    photo_file_id TEXT NOT NULL,
                    photo_bytes {blob_type},
                    created_at TEXT
                )
            """)
            if self.use_pg:
                self._exec(conn, f"ALTER TABLE profiles ADD COLUMN IF NOT EXISTS tg_user_id {bigint_type}")
                self._exec(conn, f"ALTER TABLE profiles ADD COLUMN IF NOT EXISTS photo_bytes {blob_type}")
            else:
                cols = [r["name"] for r in self._fetchall(conn, "PRAGMA table_info(profiles)")]
                if "tg_user_id" not in cols:
                    self._exec(conn, "ALTER TABLE profiles ADD COLUMN tg_user_id INTEGER")
                if "photo_bytes" not in cols:
                    self._exec(conn, "ALTER TABLE profiles ADD COLUMN photo_bytes BLOB")

            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS profile_contacts_access (
                    user_id {bigint_type} NOT NULL,
                    profile_id INTEGER NOT NULL,
                    granted_at TEXT,
                    PRIMARY KEY (user_id, profile_id)
                )
            """)
            self._exec(conn, f"""
                CREATE TABLE IF NOT EXISTS favorites (
                    user_id {bigint_type} NOT NULL,
                    profile_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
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
                CREATE TABLE IF NOT EXISTS activity_log (
                    id {id_serial},
                    user_id {bigint_type} NOT NULL,
                    action TEXT NOT NULL,
                    created_at TEXT NOT NULL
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

            self._exec(conn, "CREATE INDEX IF NOT EXISTS idx_views_user_profile ON views_log (user_id, profile_id)")
            self._exec(conn, "CREATE INDEX IF NOT EXISTS idx_views_profile_time ON views_log (profile_id, viewed_at)")
            self._exec(conn, "CREATE INDEX IF NOT EXISTS idx_activity_user_id ON activity_log (user_id, id)")
            self._exec(conn, "CREATE INDEX IF NOT EXISTS idx_favorites_user ON favorites (user_id)")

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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Права, форум и настройки ---

    def get_active_admin_id(self) -> int:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'active_admin_id'")
            if row and str(row["value"]).isdigit():
                return int(row["value"])
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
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
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "active_admin_id", str(target))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return target

    def restore_primary_admin(self) -> int:
        target = self.primary_admin_id or self.backup_admin_id
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "active_admin_id", str(target))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return target

    def get_vip_channel_id(self, default_id: int = 0) -> int:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'vip_channel_id'")
            if row and row["value"]:
                try:
                    return int(row["value"])
                except ValueError:
                    pass
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return default_id

    def set_vip_channel_id(self, channel_id: int) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "vip_channel_id", str(channel_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_vip_channel_url(self, default_url: str = "") -> str:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'vip_channel_url'")
            if row and row["value"]:
                return str(row["value"]).strip()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return default_url

    def set_vip_channel_url(self, url: str) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "vip_channel_url", url.strip())
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_admin_forum_id(self, default_id: int = 0) -> int:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'admin_forum_id'")
            if row and row["value"]:
                try:
                    return int(row["value"])
                except ValueError:
                    pass
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return default_id

    def set_admin_forum_id(self, forum_id: int) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "admin_forum_id", str(forum_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Топики супергруппы ---

    def get_user_topic(self, user_id: int, forum_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT thread_id FROM user_topics WHERE user_id = ? AND forum_id = ?",
                (user_id, forum_id),
            )
            return int(row["thread_id"]) if row and row["thread_id"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_any_user_topic(self, user_id: int) -> Optional[tuple[int, int]]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT forum_id, thread_id FROM user_topics WHERE user_id = ? LIMIT 1",
                (user_id,),
            )
            if row and row["forum_id"] and row["thread_id"]:
                return int(row["forum_id"]), int(row["thread_id"])
            return None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_user_topic(self, user_id: int, forum_id: int, thread_id: int) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
        try:
            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO user_topics (user_id, forum_id, thread_id, created_at)
                       VALUES (?, ?, ?, ?)
                       ON CONFLICT (user_id) DO UPDATE SET
                       forum_id = EXCLUDED.forum_id,
                       thread_id = EXCLUDED.thread_id,
                       created_at = EXCLUDED.created_at""",
                    (user_id, forum_id, thread_id, now),
                )
            else:
                self._exec(
                    conn,
                    """INSERT OR REPLACE INTO user_topics (user_id, forum_id, thread_id, created_at)
                       VALUES (?, ?, ?, ?)""",
                    (user_id, forum_id, thread_id, now),
                )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def delete_user_topic(self, user_id: int) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "DELETE FROM user_topics WHERE user_id = ?", (user_id,))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_id_by_thread(self, forum_id: int, thread_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT user_id FROM user_topics WHERE forum_id = ? AND thread_id = ? LIMIT 1",
                (forum_id, thread_id),
            )
            return int(row["user_id"]) if row else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Шаблон карты и окно пользователя ---

    def get_saved_card_template(self) -> Optional[str]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = 'card_template'")
            return row["value"] if row and row["value"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_saved_card_template(self, text: str) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._upsert_setting(conn, "card_template", text)
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_window_state(self, user_id: int) -> dict:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                """SELECT last_catalog_msg_id, last_system_msg_id, last_payment_msg_id, last_viewed_profile_id, filter_city
                   FROM users WHERE user_id = ?""",
                (user_id,),
            )
            if not row:
                return {
                    "last_catalog_msg_id": None,
                    "last_system_msg_id": None,
                    "last_payment_msg_id": None,
                    "last_viewed_profile_id": None,
                    "filter_city": None,
                }
            return row
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_last_catalog_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT last_catalog_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_catalog_msg_id"]) if row and row["last_catalog_msg_id"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_last_catalog_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "UPDATE users SET last_catalog_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_last_system_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT last_system_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_system_msg_id"]) if row and row["last_system_msg_id"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_last_system_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "UPDATE users SET last_system_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_last_payment_msg_id(self, user_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT last_payment_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_payment_msg_id"]) if row and row["last_payment_msg_id"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_last_payment_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "UPDATE users SET last_payment_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_last_viewed_profile_id(self, user_id: int) -> Optional[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT last_viewed_profile_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_viewed_profile_id"]) if row and row["last_viewed_profile_id"] else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_last_viewed_profile_id(self, user_id: int, profile_id: Optional[int]) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "UPDATE users SET last_viewed_profile_id = ? WHERE user_id = ?", (profile_id, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Фильтр по городу и избранное ---

    def get_user_filter_city(self, user_id: int) -> Optional[str]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT filter_city FROM users WHERE user_id = ?", (user_id,))
            val = (row["filter_city"] or "").strip() if row else ""
            return val or None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def set_user_filter_city(self, user_id: int, city: Optional[str]) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean = (city or "").strip() or None
        conn = self._get_conn()
        close_bad = False
        try:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            self._exec(conn, "UPDATE users SET filter_city = ? WHERE user_id = ?", (clean, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_cities_with_counts(self) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            rows = self._fetchall(
                conn,
                """SELECT TRIM(city) AS city, COUNT(*) AS cnt
                   FROM profiles
                   WHERE TRIM(city) != ''
                   GROUP BY TRIM(city)
                   ORDER BY cnt DESC, city ASC""",
            )
            return [{"city": str(r["city"]), "cnt": int(r["cnt"])} for r in rows]
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def toggle_favorite(self, user_id: int, profile_id: int) -> bool:
        """Возвращает True, если анкета добавлена в избранное, и False, если удалена."""
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
        try:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            existing = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM favorites WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            if existing:
                self._exec(
                    conn,
                    "DELETE FROM favorites WHERE user_id = ? AND profile_id = ?",
                    (user_id, profile_id),
                )
                conn.commit()
                return False

            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO favorites (user_id, profile_id, created_at)
                       VALUES (?, ?, ?) ON CONFLICT (user_id, profile_id) DO NOTHING""",
                    (user_id, profile_id, now),
                )
            else:
                self._exec(
                    conn,
                    "INSERT OR IGNORE INTO favorites (user_id, profile_id, created_at) VALUES (?, ?, ?)",
                    (user_id, profile_id, now),
                )
            conn.commit()
            return True
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def is_favorite(self, user_id: int, profile_id: int) -> bool:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM favorites WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return row is not None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_favorites(self, user_id: int, limit: int = 50) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city, f.created_at
                   FROM favorites f
                   JOIN profiles p ON p.id = f.profile_id
                   WHERE f.user_id = ?
                   ORDER BY f.created_at DESC
                   LIMIT ?""",
                (user_id, limit),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Пользователи, предзагрузка купивших и история смены ников ---

    def find_user_id_by_username(self, username: str) -> Optional[int]:
        clean = (username or "").strip().lstrip("@").lower()
        if not clean:
            return None
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT user_id FROM users WHERE LOWER(username) = ? LIMIT 1",
                (clean,),
            )
            return int(row["user_id"]) if row else None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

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
        conn = self._get_conn()
        close_bad = False
        try:
            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO pending_vip_usernames (username, full_access, profile_ids, added_at)
                       VALUES (?, 0, '', ?) ON CONFLICT (username) DO NOTHING""",
                    (clean, now),
                )
                row = self._fetchone(
                    conn,
                    "SELECT full_access, profile_ids FROM pending_vip_usernames WHERE username = ? FOR UPDATE",
                    (clean,),
                )
            else:
                conn.execute("BEGIN IMMEDIATE")
                self._exec(
                    conn,
                    "INSERT OR IGNORE INTO pending_vip_usernames (username, full_access, profile_ids, added_at) VALUES (?, 0, '', ?)",
                    (clean, now),
                )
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
            self._exec(
                conn,
                "UPDATE pending_vip_usernames SET full_access = ?, profile_ids = ?, added_at = ? WHERE username = ?",
                (cur_full, pids_str, now, clean),
            )
            conn.commit()
        except Exception:
            close_bad = True
            with contextlib_rollback(conn):
                pass
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_pending_vip_list(self) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                "SELECT username, full_access, profile_ids, added_at FROM pending_vip_usernames ORDER BY added_at DESC",
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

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

    def upsert_user(self, user_id: int, username: Optional[str], first_name: Optional[str]) -> tuple[bool, bool]:
        """Возвращает (is_new, profile_changed)."""
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_un = (username or "").strip().lstrip("@") or None
        clean_fn = (first_name or "").strip() or None

        conn = self._get_conn()
        close_bad = False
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

            profile_changed = False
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
                    profile_changed = True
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
            return is_new, profile_changed
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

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
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_info(self, user_id: int) -> Optional[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchone(
                conn,
                "SELECT user_id, username, first_name, has_access, views_count, filter_city FROM users WHERE user_id = ?",
                (user_id,),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_username_history(self, user_id: int, limit: int = 20) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT old_username, new_username, old_name, new_name, changed_at
                   FROM username_history WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def list_users(self, limit: int = 30) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT u.user_id, u.username, u.first_name, u.has_access, u.views_count,
                          (SELECT COUNT(*) FROM profile_contacts_access pca WHERE pca.user_id = u.user_id) AS single_cnt
                   FROM users u
                   ORDER BY u.last_seen_at DESC LIMIT ?""",
                (limit,),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_broadcast_recipients(self, only_with_access: bool = True) -> list[int]:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Доступы ---

    def has_full_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT has_access FROM users WHERE user_id = ?", (user_id,))
            return bool(row and row["has_access"] == 1)
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def has_any_paid_access(self, user_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ? LIMIT 1",
                (user_id,),
            )
            return row is not None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def can_view_contact(self, user_id: int, profile_id: int) -> bool:
        if self.has_full_access(user_id):
            return True
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return row is not None
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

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
        conn = self._get_conn()
        close_bad = False
        try:
            self._ensure_user_exists_in_tx(conn, user_id, val, now)
            self._exec(conn, "UPDATE users SET has_access = ? WHERE user_id = ?", (val, user_id))
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def grant_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
        try:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            self._grant_contact_in_tx(conn, user_id, profile_id, now)
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def revoke_single_profile_contact(self, user_id: int, profile_id: int) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(
                conn,
                "DELETE FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Анкеты, навигация и аудит ---

    def add_profile(
        self,
        profile_id: int,
        name: str,
        city: str,
        tg_link: str,
        photo_file_id: str,
        tg_user_id: Optional[int] = None,
        photo_bytes: Optional[bytes] = None,
    ) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_link = normalize_tg_link(tg_link)
        extracted_uid = tg_user_id if tg_user_id is not None else extract_tg_user_id_from_link(tg_link)
        adapted_bytes = self._adapt_bytes(photo_bytes)
        conn = self._get_conn()
        close_bad = False
        try:
            if self.use_pg:
                self._exec(
                    conn,
                    """INSERT INTO profiles (id, name, city, tg_link, tg_user_id, photo_file_id, photo_bytes, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT (id) DO UPDATE SET
                       name = EXCLUDED.name,
                       city = EXCLUDED.city,
                       tg_link = EXCLUDED.tg_link,
                       tg_user_id = COALESCE(EXCLUDED.tg_user_id, profiles.tg_user_id),
                       photo_file_id = EXCLUDED.photo_file_id,
                       photo_bytes = COALESCE(EXCLUDED.photo_bytes, profiles.photo_bytes),
                       created_at = EXCLUDED.created_at""",
                    (profile_id, name.strip(), city.strip(), clean_link, extracted_uid, photo_file_id, adapted_bytes, now),
                )
            else:
                self._exec(
                    conn,
                    """INSERT OR REPLACE INTO profiles (id, name, city, tg_link, tg_user_id, photo_file_id, photo_bytes, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (profile_id, name.strip(), city.strip(), clean_link, extracted_uid, photo_file_id, adapted_bytes, now),
                )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)
        return profile_id

    def update_profile(
        self,
        profile_id: int,
        name: Optional[str] = None,
        city: Optional[str] = None,
        tg_link: Optional[str] = None,
        photo_file_id: Optional[str] = None,
        tg_user_id: Optional[int] = None,
        photo_bytes: Optional[bytes] = None,
    ) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            if name is not None:
                self._exec(conn, "UPDATE profiles SET name = ? WHERE id = ?", (name.strip(), profile_id))
            if city is not None:
                self._exec(conn, "UPDATE profiles SET city = ? WHERE id = ?", (city.strip(), profile_id))
            if tg_link is not None:
                clean_link = normalize_tg_link(tg_link)
                extracted_uid = tg_user_id if tg_user_id is not None else extract_tg_user_id_from_link(tg_link)
                if extracted_uid is not None:
                    self._exec(
                        conn,
                        "UPDATE profiles SET tg_link = ?, tg_user_id = ? WHERE id = ?",
                        (clean_link, extracted_uid, profile_id),
                    )
                else:
                    self._exec(conn, "UPDATE profiles SET tg_link = ? WHERE id = ?", (clean_link, profile_id))
            elif tg_user_id is not None:
                self._exec(conn, "UPDATE profiles SET tg_user_id = ? WHERE id = ?", (tg_user_id, profile_id))
            if photo_file_id is not None:
                self._exec(conn, "UPDATE profiles SET photo_file_id = ? WHERE id = ?", (photo_file_id, profile_id))
            if photo_bytes is not None:
                self._exec(
                    conn,
                    "UPDATE profiles SET photo_bytes = ? WHERE id = ?",
                    (self._adapt_bytes(photo_bytes), profile_id),
                )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_profile_photo_bytes(self, profile_id: int) -> Optional[bytes]:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(conn, "SELECT photo_bytes FROM profiles WHERE id = ?", (profile_id,))
            if not row or row["photo_bytes"] is None:
                return None
            return bytes(row["photo_bytes"])
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def delete_profile(self, profile_id: int) -> bool:
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(conn, "DELETE FROM views_log WHERE profile_id = ?", (profile_id,))
            self._exec(conn, "DELETE FROM profile_contacts_access WHERE profile_id = ?", (profile_id,))
            self._exec(conn, "DELETE FROM favorites WHERE profile_id = ?", (profile_id,))
            cur = self._exec(conn, "DELETE FROM profiles WHERE id = ?", (profile_id,))
            conn.commit()
            return cur.rowcount > 0
        except Exception:
            close_bad = True
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_profile_by_id(self, profile_id: int) -> Optional[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchone(
                conn,
                """SELECT id, name, city, tg_link, tg_user_id, photo_file_id,
                          (photo_bytes IS NOT NULL) AS has_photo_blob, created_at
                   FROM profiles WHERE id = ?""",
                (profile_id,),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_catalog_ids(self, city: Optional[str] = None) -> list[int]:
        conn = self._get_conn()
        close_bad = False
        try:
            clean_city = (city or "").strip().lower()
            if clean_city:
                rows = self._fetchall(
                    conn,
                    "SELECT id FROM profiles WHERE LOWER(TRIM(city)) = ? ORDER BY id ASC",
                    (clean_city,),
                )
            else:
                rows = self._fetchall(conn, "SELECT id FROM profiles ORDER BY id ASC")
            return [int(r["id"]) for r in rows]
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_profile_position(self, profile_id: int, city: Optional[str] = None) -> tuple[int, int]:
        """Возвращает (позиция_1_based, всего_в_наборе) или (0, total)."""
        ids = self.get_catalog_ids(city=city)
        total = len(ids)
        if not total or profile_id not in ids:
            return 0, total
        return ids.index(profile_id) + 1, total

    def get_adjacent_profile(
        self,
        current_id: Optional[int],
        direction: str = "next",
        city: Optional[str] = None,
    ) -> Optional[dict]:
        ids = self.get_catalog_ids(city=city)
        if not ids:
            return None
        if current_id is None or current_id not in ids:
            chosen_id = ids[0] if direction == "next" else ids[-1]
        else:
            idx = ids.index(current_id)
            chosen_id = ids[(idx + 1) % len(ids)] if direction == "next" else ids[(idx - 1) % len(ids)]
        return self.get_profile_by_id(chosen_id)

    def list_profiles_compact(self, limit: int = 15, offset: int = 0) -> tuple[list[dict], int]:
        conn = self._get_conn()
        close_bad = False
        try:
            total_row = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles")
            total = int(total_row["c"]) if total_row else 0
            rows = self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city, p.tg_link, p.tg_user_id,
                          (p.photo_bytes IS NOT NULL) AS has_photo_blob,
                          (SELECT COUNT(*) FROM views_log v WHERE v.profile_id = p.id) AS views_total
                   FROM profiles p
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            )
            return rows, total
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_problematic_profiles(self, limit: int = 30) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT id, name, city, tg_link, tg_user_id,
                          (photo_bytes IS NOT NULL) AS has_photo_blob
                   FROM profiles
                   WHERE photo_bytes IS NULL
                      OR TRIM(COALESCE(tg_link, '')) = ''
                      OR TRIM(COALESCE(tg_link, '')) IN ('https://t.me/', 'tg://user?id=')
                   ORDER BY id ASC
                   LIMIT ?""",
                (limit,),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    # --- Журнал действий, просмотры, аналитика, бэкап и сброс ---

    def log_activity(self, user_id: int, action: str) -> None:
        clean_action = (action or "").strip()
        if not user_id or not clean_action:
            return
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
        try:
            self._exec(
                conn,
                "INSERT INTO activity_log (user_id, action, created_at) VALUES (?, ?, ?)",
                (user_id, clean_action[:1000], now),
            )
            self._exec(
                conn,
                "UPDATE users SET last_seen_at = ? WHERE user_id = ?",
                (now, user_id),
            )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_activity(self, user_id: int, limit: int = 25) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT id, user_id, action, created_at
                   FROM activity_log WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_recent_activity(self, limit: int = 30) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
        try:
            return self._fetchall(
                conn,
                """SELECT a.id, a.user_id, u.username, u.first_name, a.action, a.created_at
                   FROM activity_log a
                   LEFT JOIN users u ON u.user_id = a.user_id
                   ORDER BY a.id DESC LIMIT ?""",
                (limit,),
            )
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def log_view(self, user_id: int, profile_id: int) -> int:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_user_profile_views_count(self, user_id: int, profile_id: int) -> int:
        conn = self._get_conn()
        close_bad = False
        try:
            row = self._fetchone(
                conn,
                "SELECT COUNT(*) AS c FROM views_log WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return int(row["c"]) if row else 0
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_profile_views_summary(self, profile_id: int) -> dict:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_all_profiles_views_counts(self, limit: int = 20, offset: int = 0) -> tuple[list[dict], int]:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_top_profiles(self, limit: int = 10) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_unviewed_profiles(self, limit: int = 25) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_profile_viewers(self, profile_id: int, limit: int = 25) -> list[dict]:
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_activity_report(self, days: int = 1) -> dict:
        since = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
        conn = self._get_conn()
        close_bad = False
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
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def get_stats(self) -> dict:
        conn = self._get_conn()
        close_bad = False
        try:
            p = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles")
            pb = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profiles WHERE photo_bytes IS NOT NULL")
            u = self._fetchone(conn, "SELECT COUNT(*) AS c FROM users")
            uf = self._fetchone(conn, "SELECT COUNT(*) AS c FROM users WHERE has_access = 1")
            su = self._fetchone(conn, "SELECT COUNT(*) AS c FROM profile_contacts_access")
            pv = self._fetchone(conn, "SELECT COUNT(*) AS c FROM pending_vip_usernames")
            vt = self._fetchone(conn, "SELECT COUNT(*) AS c FROM views_log")
            ut = self._fetchone(conn, "SELECT COUNT(*) AS c FROM user_topics")
            al = self._fetchone(conn, "SELECT COUNT(*) AS c FROM activity_log")
            fav = self._fetchone(conn, "SELECT COUNT(*) AS c FROM favorites")
            return {
                "profiles_total": int(p["c"]) if p else 0,
                "profiles_with_photo_blob": int(pb["c"]) if pb else 0,
                "users_total": int(u["c"]) if u else 0,
                "users_full": int(uf["c"]) if uf else 0,
                "single_unlocks": int(su["c"]) if su else 0,
                "pending_vip": int(pv["c"]) if pv else 0,
                "views_total": int(vt["c"]) if vt else 0,
                "topics_total": int(ut["c"]) if ut else 0,
                "actions_total": int(al["c"]) if al else 0,
                "favorites_total": int(fav["c"]) if fav else 0,
            }
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)

    def create_backup(self, backup_dir: str = "backups") -> str:
        os.makedirs(backup_dir, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
        dst = os.path.join(backup_dir, f"catalog_{ts}.db")

        if not self.use_pg:
            src_conn = self._get_conn()
            dst_conn = sqlite3.connect(dst)
            try:
                src_conn.backup(dst_conn)
                check = dst_conn.execute("PRAGMA integrity_check").fetchone()
                if not check or check[0] != "ok":
                    raise RuntimeError(f"SQLite backup integrity check failed: {check}")
            except Exception:
                try:
                    os.remove(dst)
                except OSError:
                    pass
                raise
            finally:
                dst_conn.close()
                self._put_conn(src_conn)
            return dst

        pg_conn = self._get_conn()
        lite_conn = sqlite3.connect(dst)
        close_bad = False
        try:
            pg_conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
            lite_conn.executescript("""
                CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, has_access INTEGER, views_count INTEGER, last_catalog_msg_id INTEGER, last_system_msg_id INTEGER, last_payment_msg_id INTEGER, last_viewed_profile_id INTEGER, filter_city TEXT, created_at TEXT, last_seen_at TEXT);
                CREATE TABLE user_topics (user_id INTEGER PRIMARY KEY, forum_id INTEGER, thread_id INTEGER, created_at TEXT);
                CREATE TABLE pending_vip_usernames (username TEXT PRIMARY KEY, full_access INTEGER, profile_ids TEXT, added_at TEXT);
                CREATE TABLE profiles (id INTEGER PRIMARY KEY, name TEXT, city TEXT, tg_link TEXT, tg_user_id INTEGER, photo_file_id TEXT, photo_bytes BLOB, created_at TEXT);
                CREATE TABLE profile_contacts_access (user_id INTEGER, profile_id INTEGER, granted_at TEXT, PRIMARY KEY (user_id, profile_id));
                CREATE TABLE favorites (user_id INTEGER, profile_id INTEGER, created_at TEXT, PRIMARY KEY (user_id, profile_id));
                CREATE TABLE views_log (id INTEGER PRIMARY KEY, user_id INTEGER, profile_id INTEGER, viewed_at TEXT);
                CREATE TABLE activity_log (id INTEGER PRIMARY KEY, user_id INTEGER, action TEXT, created_at TEXT);
                CREATE TABLE username_history (id INTEGER PRIMARY KEY, user_id INTEGER, old_username TEXT, new_username TEXT, old_name TEXT, new_name TEXT, changed_at TEXT);
                CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
            """)
            tables = [
                "users",
                "user_topics",
                "pending_vip_usernames",
                "profiles",
                "profile_contacts_access",
                "favorites",
                "views_log",
                "activity_log",
                "username_history",
                "settings",
            ]
            for tbl in tables:
                rows = self._fetchall(pg_conn, f"SELECT * FROM {tbl}")
                if rows:
                    cols = list(rows[0].keys())
                    placeholders = ", ".join(["?"] * len(cols))
                    converted = [
                        tuple(bytes(r[c]) if isinstance(r[c], memoryview) else r[c] for c in cols)
                        for r in rows
                    ]
                    lite_conn.executemany(
                        f"INSERT INTO {tbl} ({', '.join(cols)}) VALUES ({placeholders})",
                        converted,
                    )
            lite_conn.commit()
            check = lite_conn.execute("PRAGMA integrity_check").fetchone()
            if not check or check[0] != "ok":
                raise RuntimeError(f"SQLite backup integrity check failed: {check}")
        except Exception:
            close_bad = True
            try:
                os.remove(dst)
            except OSError:
                pass
            raise
        finally:
            lite_conn.close()
            try:
                pg_conn.set_session(isolation_level="READ COMMITTED", readonly=False)
            except Exception:
                close_bad = True
            self._put_conn(pg_conn, close=close_bad)
        return dst

    def reset_all_data(self) -> None:
        conn = self._get_conn()
        close_bad = False
        try:
            for tbl in [
                "favorites",
                "activity_log",
                "views_log",
                "profile_contacts_access",
                "username_history",
                "pending_vip_usernames",
                "user_topics",
                "profiles",
                "users",
            ]:
                self._exec(conn, f"DELETE FROM {tbl}")
            self._exec(
                conn,
                "DELETE FROM settings WHERE key NOT IN ('active_admin_id', 'vip_channel_id', 'vip_channel_url', 'admin_forum_id')",
            )
            conn.commit()
        except Exception:
            close_bad = True
            raise
        finally:
            self._put_conn(conn, close=close_bad)


def contextlib_rollback(conn):
    class _RollbackCtx:
        def __enter__(self):
            return None

        def __exit__(self, exc_type, exc, tb):
            try:
                conn.rollback()
            except Exception:
                pass
            return False

    return _RollbackCtx()