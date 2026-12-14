import logging
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta
from typing import Any, Callable, Optional, TypeVar

try:
    import psycopg2
    import psycopg2.extras
    from psycopg2 import pool as pg_pool
except ImportError:
    psycopg2 = None  # type: ignore[assignment]
    pg_pool = None  # type: ignore[assignment]

T = TypeVar("T")

logger = logging.getLogger(__name__)

# Пинговать соединение, только если оно простаивало дольше (сек)
PING_AFTER_IDLE = 60.0
# Запросы медленнее этого порога логируются как WARNING (раньше INFO на КАЖДЫЙ запрос — шум и лишний I/O)
SLOW_QUERY_SEC = 0.25
PG_MAX_CONN = 12
# Сколько ждать свободный слот соединения, прежде чем сдаться
CONN_WAIT_TIMEOUT = 30.0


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
        self._last_used: dict[int, float] = {}

        # ThreadedConnectionPool НЕ ждёт свободного соединения, а сразу кидает PoolError.
        # Семафор по размеру пула превращает "пул исчерпан" в обычную очередь ожидания.
        self._conn_slots = threading.BoundedSemaphore(PG_MAX_CONN if self.use_pg else 16)

        self._settings_cache: dict[str, tuple[Any, float]] = {}
        self._profile_meta_cache: dict[int, tuple[Optional[dict], float]] = {}
        self._catalog_ids_cache: dict[str, tuple[list[int], float]] = {}

        if self.use_pg:
            # minconn=4: пул закрывает лишние простаивающие соединения сверх minconn
            self._pg_pool = pg_pool.ThreadedConnectionPool(
                minconn=4,
                maxconn=PG_MAX_CONN,
                dsn=self.database_url,
                cursor_factory=psycopg2.extras.RealDictCursor,
                connect_timeout=10,
                keepalives=1,
                keepalives_idle=20,
                keepalives_interval=5,
                keepalives_count=3,
            )

        self._init_db()

    def _invalidate_setting_cache(self, key: Optional[str] = None) -> None:
        if key is None:
            self._settings_cache.clear()
        else:
            self._settings_cache.pop(key, None)

    def invalidate_profile_meta_cache(self, profile_id: Optional[int] = None) -> None:
        if profile_id is None:
            self._profile_meta_cache.clear()
        else:
            self._profile_meta_cache.pop(int(profile_id), None)
        self._catalog_ids_cache.clear()

    def _is_pg_conn_alive(self, conn) -> bool:
        if conn is None or getattr(conn, "closed", 0):
            return False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            if conn.get_transaction_status() == psycopg2.extensions.TRANSACTION_STATUS_INTRANS:
                conn.rollback()
            return True
        except Exception:
            return False

    def _get_conn(self):
        if self.use_pg and self._pg_pool is not None:
            for _ in range(3):
                conn = self._pg_pool.getconn()
                idle = time.monotonic() - self._last_used.get(id(conn), 0.0)
                if not conn.closed and (idle < PING_AFTER_IDLE or self._is_pg_conn_alive(conn)):
                    return conn
                self._last_used.pop(id(conn), None)
                try:
                    self._pg_pool.putconn(conn, close=True)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
            return self._pg_pool.getconn()

        conn = sqlite3.connect(self.db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        # WAL включается один раз в _init_db (хранится в файле), эти параметры — на каждое соединение
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        return conn

    def _put_conn(self, conn, close: bool = False) -> None:
        if conn is None:
            return
        if self.use_pg and self._pg_pool is not None:
            try:
                if not close and not getattr(conn, "closed", 0) and getattr(conn, "info", None):
                    status = conn.get_transaction_status()
                    if status in (
                        psycopg2.extensions.TRANSACTION_STATUS_INTRANS,
                        psycopg2.extensions.TRANSACTION_STATUS_INERROR,
                    ):
                        conn.rollback()
            except Exception:
                close = True
            if close:
                self._last_used.pop(id(conn), None)
            else:
                self._last_used[id(conn)] = time.monotonic()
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

    def _run_with_conn(self, fn: Callable[[Any], T], tx: bool = False) -> T:
        """tx=True: все запросы внутри fn идут одной транзакцией (нужен conn.commit())."""
        last_exc: Optional[Exception] = None
        attempts = 2 if self.use_pg else 1
        for attempt in range(attempts):
            if not self._conn_slots.acquire(timeout=CONN_WAIT_TIMEOUT):
                raise RuntimeError(f"Нет свободных соединений с БД дольше {CONN_WAIT_TIMEOUT:.0f}с")
            started = time.monotonic()
            conn = None
            close_bad = False
            try:
                conn = self._get_conn()
                if self.use_pg:
                    conn.autocommit = not tx
                result = fn(conn)
                elapsed = time.monotonic() - started
                if elapsed > SLOW_QUERY_SEC:
                    logger.warning("Медленный запрос БД %s: %.3fs", fn.__qualname__, elapsed)
                return result
            except Exception as exc:
                last_exc = exc
                is_conn_error = bool(
                    self.use_pg
                    and psycopg2 is not None
                    and isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError))
                )
                # Закрываем соединение только при сбое самого соединения.
                # Прочие ошибки (IntegrityError и т.п.) — _put_conn сделает rollback и вернёт его в пул.
                close_bad = is_conn_error or not self.use_pg
                if is_conn_error and attempt + 1 < attempts:
                    continue
                raise
            finally:
                try:
                    self._put_conn(conn, close=close_bad)
                finally:
                    self._conn_slots.release()
        raise last_exc  # type: ignore[misc]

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
        def _op(conn) -> None:
            if not self.use_pg:
                # WAL: читатели не блокируют писателя и наоборот (бэкап/запись больше не вешают бота)
                conn.execute("PRAGMA journal_mode=WAL")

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
            self._exec(conn, "CREATE INDEX IF NOT EXISTS idx_users_username_lower ON users (LOWER(username))")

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

        self._run_with_conn(_op, tx=True)

    # --- Права, форум и настройки (с in-memory кэшем) ---

    def _get_setting_cached(self, key: str, ttl: float = 15.0) -> Optional[str]:
        now = time.monotonic()
        hit = self._settings_cache.get(key)
        if hit and hit[1] > now:
            return hit[0]

        def _op(conn) -> Optional[str]:
            row = self._fetchone(conn, "SELECT value FROM settings WHERE key = ?", (key,))
            return str(row["value"]) if row and row["value"] is not None else None

        val = self._run_with_conn(_op)
        self._settings_cache[key] = (val, now + ttl)
        return val

    def refresh_hot_settings(self) -> None:
        """Одним запросом перечитывает все настройки в кэш.

        Бот вызывает это в фоне каждые ~10с, поэтому get_active_admin_id/get_vip_channel_id/...
        на горячем пути почти никогда не ходят в БД.
        """
        def _op(conn) -> dict:
            rows = self._fetchall(conn, "SELECT key, value FROM settings")
            return {str(r["key"]): r["value"] for r in rows}

        data = self._run_with_conn(_op)
        now = time.monotonic()
        for key in (
            "active_admin_id",
            "vip_channel_id",
            "vip_channel_url",
            "admin_forum_id",
            "card_template",
            "donate_template",
        ):
            val = data.get(key)
            self._settings_cache[key] = (str(val) if val is not None else None, now + 30.0)

    def _set_setting(self, key: str, value: str) -> None:
        def _op(conn) -> None:
            self._upsert_setting(conn, key, value)
            conn.commit()

        self._run_with_conn(_op)
        # Кэш обновляем ПОСЛЕ коммита (раньше инвалидация шла до него, и параллельный
        # читатель мог закэшировать старое значение)
        self._settings_cache[key] = (value, time.monotonic() + 20.0)

    def get_active_admin_id(self) -> int:
        val = self._get_setting_cached("active_admin_id", ttl=20.0)
        if val and val.isdigit():
            return int(val)
        return self.primary_admin_id

    def is_any_admin(self, user_id: int) -> bool:
        if not user_id:
            return False
        if user_id == self.primary_admin_id or user_id == self.backup_admin_id:
            return True
        active = self.get_active_admin_id()
        return bool(active and user_id == active)

    def can_manage_catalog_and_access(self, user_id: int) -> bool:
        if not user_id:
            return False
        if user_id == self.primary_admin_id:
            return True
        active = self.get_active_admin_id()
        if active:
            return user_id == active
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

    def takeover_admin(self, user_id: int) -> bool:
        if not self.is_any_admin(user_id):
            return False
        self._set_setting("active_admin_id", str(user_id))
        return True

    def failover_to_backup(self) -> int:
        target = self.backup_admin_id or self.primary_admin_id
        self._set_setting("active_admin_id", str(target))
        return target

    def restore_primary_admin(self) -> int:
        target = self.primary_admin_id or self.backup_admin_id
        if not target:
            return 0
        self._set_setting("active_admin_id", str(target))
        return target

    def get_vip_channel_id(self, default_id: int = 0) -> int:
        val = self._get_setting_cached("vip_channel_id", ttl=20.0)
        if val:
            try:
                return int(val)
            except ValueError:
                pass
        return default_id

    def set_vip_channel_id(self, channel_id: int) -> None:
        self._set_setting("vip_channel_id", str(channel_id))

    def get_vip_channel_url(self, default_url: str = "") -> str:
        val = self._get_setting_cached("vip_channel_url", ttl=20.0)
        return val.strip() if val else default_url

    def set_vip_channel_url(self, url: str) -> None:
        self._set_setting("vip_channel_url", url.strip())

    def get_admin_forum_id(self, default_id: int = 0) -> int:
        val = self._get_setting_cached("admin_forum_id", ttl=20.0)
        if val:
            try:
                return int(val)
            except ValueError:
                pass
        return default_id

    def set_admin_forum_id(self, forum_id: int) -> None:
        self._set_setting("admin_forum_id", str(forum_id))

    # --- Топики супергруппы ---

    def get_user_topic(self, user_id: int, forum_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(
                conn,
                "SELECT thread_id FROM user_topics WHERE user_id = ? AND forum_id = ?",
                (user_id, forum_id),
            )
            return int(row["thread_id"]) if row and row["thread_id"] else None

        return self._run_with_conn(_op)

    def get_any_user_topic(self, user_id: int) -> Optional[tuple[int, int]]:
        def _op(conn) -> Optional[tuple[int, int]]:
            row = self._fetchone(
                conn,
                "SELECT forum_id, thread_id FROM user_topics WHERE user_id = ? LIMIT 1",
                (user_id,),
            )
            if row and row["forum_id"] and row["thread_id"]:
                return int(row["forum_id"]), int(row["thread_id"])
            return None

        return self._run_with_conn(_op)

    def set_user_topic(self, user_id: int, forum_id: int, thread_id: int) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        def _op(conn) -> None:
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

        self._run_with_conn(_op)

    def delete_user_topic(self, user_id: int) -> None:
        def _op(conn) -> None:
            self._exec(conn, "DELETE FROM user_topics WHERE user_id = ?", (user_id,))
            conn.commit()

        self._run_with_conn(_op)

    def get_user_id_by_thread(self, forum_id: int, thread_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(
                conn,
                "SELECT user_id FROM user_topics WHERE forum_id = ? AND thread_id = ? LIMIT 1",
                (forum_id, thread_id),
            )
            return int(row["user_id"]) if row else None

        return self._run_with_conn(_op)

    # --- Шаблоны карты / доната и окно пользователя ---

    def get_saved_card_template(self) -> Optional[str]:
        val = self._get_setting_cached("card_template", ttl=30.0)
        return val if val else None

    def set_saved_card_template(self, text: str) -> None:
        self._set_setting("card_template", text)

    def get_saved_donate_template(self) -> Optional[str]:
        val = self._get_setting_cached("donate_template", ttl=30.0)
        return val if val else None

    def set_saved_donate_template(self, text: str) -> None:
        self._set_setting("donate_template", text)

    def get_user_window_state(self, user_id: int) -> dict:
        def _op(conn) -> dict:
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

        return self._run_with_conn(_op)

    def get_user_fast_payload(self, user_id: int) -> dict:
        """Всё, что нужно горячему пути бота, ОДНИМ запросом (раньше было 3: window_state + user_info + has_full_access)."""
        is_adm = self.is_any_admin(user_id)

        def _op(conn) -> Optional[dict]:
            return self._fetchone(
                conn,
                """SELECT username, first_name, has_access, filter_city, last_viewed_profile_id
                   FROM users WHERE user_id = ?""",
                (user_id,),
            )

        row = self._run_with_conn(_op) or {}
        city = (row.get("filter_city") or "").strip() or None
        return {
            "filter_city": city,
            "last_viewed_profile_id": row.get("last_viewed_profile_id"),
            "has_full": bool(is_adm or row.get("has_access") == 1),
            "username": row.get("username"),
            "first_name": row.get("first_name"),
        }

    def get_user_access_flags(self, user_id: int) -> tuple[bool, bool]:
        """(has_full, has_any_paid) одним запросом — для прогрева кэша прав в middleware."""
        if self.is_any_admin(user_id):
            return True, True

        def _op(conn) -> Optional[dict]:
            return self._fetchone(
                conn,
                """SELECT
                       COALESCE((SELECT has_access FROM users WHERE user_id = ?), 0) AS has_full,
                       EXISTS(SELECT 1 FROM profile_contacts_access WHERE user_id = ?) AS has_single""",
                (user_id, user_id),
            )

        row = self._run_with_conn(_op) or {}
        has_full = int(row.get("has_full") or 0) == 1
        has_single = bool(row.get("has_single"))
        return has_full, bool(has_full or has_single)

    def get_last_catalog_msg_id(self, user_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_catalog_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_catalog_msg_id"]) if row and row["last_catalog_msg_id"] else None

        return self._run_with_conn(_op)

    def set_last_catalog_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        def _op(conn) -> None:
            self._exec(conn, "UPDATE users SET last_catalog_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

        self._run_with_conn(_op)

    def get_last_system_msg_id(self, user_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_system_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_system_msg_id"]) if row and row["last_system_msg_id"] else None

        return self._run_with_conn(_op)

    def set_last_system_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        def _op(conn) -> None:
            self._exec(conn, "UPDATE users SET last_system_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

        self._run_with_conn(_op)

    def pop_last_system_msg_id(self, user_id: int) -> Optional[int]:
        """Читает и обнуляет last_system_msg_id за ОДНО обращение к пулу (раньше get + set = 2 захвата соединения)."""
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_system_msg_id FROM users WHERE user_id = ?", (user_id,))
            old = int(row["last_system_msg_id"]) if row and row["last_system_msg_id"] else None
            if old is not None:
                self._exec(conn, "UPDATE users SET last_system_msg_id = NULL WHERE user_id = ?", (user_id,))
                conn.commit()
            return old

        return self._run_with_conn(_op)

    def get_last_payment_msg_id(self, user_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_payment_msg_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_payment_msg_id"]) if row and row["last_payment_msg_id"] else None

        return self._run_with_conn(_op)

    def set_last_payment_msg_id(self, user_id: int, msg_id: Optional[int]) -> None:
        def _op(conn) -> None:
            self._exec(conn, "UPDATE users SET last_payment_msg_id = ? WHERE user_id = ?", (msg_id, user_id))
            conn.commit()

        self._run_with_conn(_op)

    def pop_last_payment_msg_id(self, user_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_payment_msg_id FROM users WHERE user_id = ?", (user_id,))
            old = int(row["last_payment_msg_id"]) if row and row["last_payment_msg_id"] else None
            if old is not None:
                self._exec(conn, "UPDATE users SET last_payment_msg_id = NULL WHERE user_id = ?", (user_id,))
                conn.commit()
            return old

        return self._run_with_conn(_op)

    def get_last_viewed_profile_id(self, user_id: int) -> Optional[int]:
        def _op(conn) -> Optional[int]:
            row = self._fetchone(conn, "SELECT last_viewed_profile_id FROM users WHERE user_id = ?", (user_id,))
            return int(row["last_viewed_profile_id"]) if row and row["last_viewed_profile_id"] else None

        return self._run_with_conn(_op)

    def set_last_viewed_profile_id(self, user_id: int, profile_id: Optional[int]) -> None:
        def _op(conn) -> None:
            self._exec(conn, "UPDATE users SET last_viewed_profile_id = ? WHERE user_id = ?", (profile_id, user_id))
            conn.commit()

        self._run_with_conn(_op)

    # --- Фильтр по городу и избранное ---

    def get_user_filter_city(self, user_id: int) -> Optional[str]:
        def _op(conn) -> Optional[str]:
            row = self._fetchone(conn, "SELECT filter_city FROM users WHERE user_id = ?", (user_id,))
            val = (row["filter_city"] or "").strip() if row else ""
            return val or None

        return self._run_with_conn(_op)

    def set_user_filter_city(self, user_id: int, city: Optional[str]) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean = (city or "").strip() or None

        def _op(conn) -> None:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            self._exec(conn, "UPDATE users SET filter_city = ? WHERE user_id = ?", (clean, user_id))
            conn.commit()

        self._run_with_conn(_op, tx=True)

    def get_cities_with_counts(self) -> list[dict]:
        def _op(conn) -> list[dict]:
            rows = self._fetchall(
                conn,
                """SELECT TRIM(city) AS city, COUNT(*) AS cnt
                   FROM profiles
                   WHERE TRIM(city) != ''
                   GROUP BY TRIM(city)
                   ORDER BY cnt DESC, city ASC""",
            )
            return [{"city": str(r["city"]), "cnt": int(r["cnt"])} for r in rows]

        return self._run_with_conn(_op)

    def toggle_favorite(self, user_id: int, profile_id: int) -> bool:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        def _op(conn) -> bool:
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

        return self._run_with_conn(_op, tx=True)

    def is_favorite(self, user_id: int, profile_id: int) -> bool:
        def _op(conn) -> bool:
            row = self._fetchone(
                conn,
                "SELECT 1 AS ok FROM favorites WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            return row is not None

        return self._run_with_conn(_op)

    def get_user_favorites(self, user_id: int, limit: int = 50) -> list[dict]:
        def _op(conn) -> list[dict]:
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

        return self._run_with_conn(_op)

    # --- Пользователи, предзагрузка купивших и история смены ников ---

    def find_user_id_by_username(self, username: str) -> Optional[int]:
        clean = (username or "").strip().lstrip("@").lower()
        if not clean:
            return None

        def _op(conn) -> Optional[int]:
            row = self._fetchone(
                conn,
                "SELECT user_id FROM users WHERE LOWER(username) = ? LIMIT 1",
                (clean,),
            )
            return int(row["user_id"]) if row else None

        return self._run_with_conn(_op)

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
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        clean_un = (username or "").strip().lstrip("@") or None
        clean_fn = (first_name or "").strip() or None

        def _op(conn) -> tuple[bool, bool]:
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

        return self._run_with_conn(_op, tx=True)

    def get_user_info(self, user_id: int) -> Optional[dict]:
        def _op(conn) -> Optional[dict]:
            return self._fetchone(
                conn,
                "SELECT user_id, username, first_name, has_access, views_count, filter_city FROM users WHERE user_id = ?",
                (user_id,),
            )

        return self._run_with_conn(_op)

    def get_user_identity_history(self, user_id: int, limit: int = 50) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                """SELECT new_username AS username, new_name AS first_name, changed_at
                   FROM username_history WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )

        return self._run_with_conn(_op)

    def list_users_with_access(self, limit: int = 80) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                """SELECT u.user_id, u.username, u.first_name,
                          (u.has_access = 1) AS has_full_access,
                          u.views_count,
                          (SELECT COUNT(*) FROM profile_contacts_access pca WHERE pca.user_id = u.user_id) AS single_contacts_count
                   FROM users u
                   ORDER BY u.last_seen_at DESC LIMIT ?""",
                (limit,),
            )

        return self._run_with_conn(_op)

    def get_broadcast_recipient_ids(self, only_with_access: bool = True) -> list[int]:
        def _op(conn) -> list[int]:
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

        return self._run_with_conn(_op)

    # --- Доступы ---

    def has_full_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True

        def _op(conn) -> bool:
            row = self._fetchone(conn, "SELECT has_access FROM users WHERE user_id = ?", (user_id,))
            return bool(row and row["has_access"] == 1)

        return self._run_with_conn(_op)

    def has_any_paid_access(self, user_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True

        def _op(conn) -> bool:
            row = self._fetchone(
                conn,
                """SELECT 1 AS ok FROM users WHERE user_id = ? AND has_access = 1
                   UNION ALL
                   SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ?
                   LIMIT 1""",
                (user_id, user_id),
            )
            return row is not None

        return self._run_with_conn(_op)

    def can_view_contact(self, user_id: int, profile_id: int) -> bool:
        if self.is_any_admin(user_id):
            return True

        def _op(conn) -> bool:
            row = self._fetchone(
                conn,
                """SELECT 1 AS ok FROM users WHERE user_id = ? AND has_access = 1
                   UNION ALL
                   SELECT 1 AS ok FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?
                   LIMIT 1""",
                (user_id, user_id, profile_id),
            )
            return row is not None

        return self._run_with_conn(_op)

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

        def _op(conn) -> None:
            self._ensure_user_exists_in_tx(conn, user_id, val, now)
            self._exec(conn, "UPDATE users SET has_access = ? WHERE user_id = ?", (val, user_id))
            conn.commit()

        self._run_with_conn(_op, tx=True)

    def grant_full_access(self, user_id: int, granted_by: Optional[int] = None) -> None:
        self.set_full_access(user_id=user_id, granted=True)

    def revoke_full_access(self, user_id: int) -> None:
        self.set_full_access(user_id=user_id, granted=False)

    def grant_profile_contact(self, user_id: int, profile_id: int, granted_by: Optional[int] = None) -> None:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        def _op(conn) -> None:
            self._ensure_user_exists_in_tx(conn, user_id, 0, now)
            self._grant_contact_in_tx(conn, user_id, profile_id, now)
            conn.commit()

        self._run_with_conn(_op, tx=True)

    def revoke_profile_contact(self, user_id: int, profile_id: int) -> None:
        def _op(conn) -> None:
            self._exec(
                conn,
                "DELETE FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?",
                (user_id, profile_id),
            )
            conn.commit()

        self._run_with_conn(_op)

    # --- Анкеты, навигация и быстрый контекст просмотра ---

    def get_next_profile_id(self) -> int:
        def _op(conn) -> int:
            row = self._fetchone(conn, "SELECT COALESCE(MAX(id), 0) AS max_id FROM profiles")
            return int(row["max_id"]) + 1 if row else 1

        return self._run_with_conn(_op)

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

        def _op(conn) -> None:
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

        self._run_with_conn(_op)
        self.invalidate_profile_meta_cache(profile_id)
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
        def _op(conn) -> None:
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

        self._run_with_conn(_op, tx=True)
        self.invalidate_profile_meta_cache(profile_id)

    def get_profile_photo_bytes(self, profile_id: int) -> Optional[bytes]:
        def _op(conn) -> Optional[bytes]:
            row = self._fetchone(conn, "SELECT photo_bytes FROM profiles WHERE id = ?", (profile_id,))
            if not row or row["photo_bytes"] is None:
                return None
            return bytes(row["photo_bytes"])

        return self._run_with_conn(_op)

    def delete_profile(self, profile_id: int) -> bool:
        def _op(conn) -> bool:
            self._exec(conn, "DELETE FROM views_log WHERE profile_id = ?", (profile_id,))
            self._exec(conn, "DELETE FROM profile_contacts_access WHERE profile_id = ?", (profile_id,))
            self._exec(conn, "DELETE FROM favorites WHERE profile_id = ?", (profile_id,))
            cur = self._exec(conn, "DELETE FROM profiles WHERE id = ?", (profile_id,))
            conn.commit()
            return cur.rowcount > 0

        deleted = self._run_with_conn(_op, tx=True)
        self.invalidate_profile_meta_cache(profile_id)
        return deleted

    def get_profile_by_id(self, profile_id: int) -> Optional[dict]:
        pid = int(profile_id)
        now = time.monotonic()
        hit = self._profile_meta_cache.get(pid)
        if hit and hit[1] > now:
            return dict(hit[0]) if hit[0] else None

        def _op(conn) -> Optional[dict]:
            return self._fetchone(
                conn,
                """SELECT id, name, city, tg_link, tg_user_id, photo_file_id,
                          (photo_bytes IS NOT NULL) AS has_photo_blob, created_at
                   FROM profiles WHERE id = ?""",
                (pid,),
            )

        row = self._run_with_conn(_op)
        self._profile_meta_cache[pid] = (row, now + 30.0)
        if len(self._profile_meta_cache) > 500:
            self._profile_meta_cache.pop(next(iter(self._profile_meta_cache)), None)
        return dict(row) if row else None

    def get_catalog_ids(self, city: Optional[str] = None) -> list[int]:
        clean_city = (city or "").strip().lower()
        now = time.monotonic()
        hit = self._catalog_ids_cache.get(clean_city)
        if hit and hit[1] > now:
            return list(hit[0])

        def _op(conn) -> list[int]:
            if clean_city:
                rows = self._fetchall(
                    conn,
                    "SELECT id FROM profiles WHERE LOWER(TRIM(city)) = ? ORDER BY id ASC",
                    (clean_city,),
                )
            else:
                rows = self._fetchall(conn, "SELECT id FROM profiles ORDER BY id ASC")
            return [int(r["id"]) for r in rows]

        ids = self._run_with_conn(_op)
        self._catalog_ids_cache[clean_city] = (ids, now + 15.0)
        return list(ids)

    def record_profile_view_and_context(
        self,
        user_id: int,
        profile_id: int,
        record_view: bool = True,
    ) -> dict:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        is_adm = self.is_any_admin(user_id)

        def _op(conn) -> dict:
            if record_view:
                self._exec(
                    conn,
                    "INSERT INTO views_log (user_id, profile_id, viewed_at) VALUES (?, ?, ?)",
                    (user_id, profile_id, now),
                )
                self._exec(
                    conn,
                    """UPDATE users
                       SET views_count = COALESCE(views_count, 0) + 1,
                           last_seen_at = ?,
                           last_viewed_profile_id = ?
                       WHERE user_id = ?""",
                    (now, profile_id, user_id),
                )
            else:
                self._exec(
                    conn,
                    "UPDATE users SET last_viewed_profile_id = ? WHERE user_id = ?",
                    (profile_id, user_id),
                )

            row = self._fetchone(
                conn,
                """SELECT
                       COALESCE((SELECT has_access FROM users WHERE user_id = ?), 0) AS has_full,
                       EXISTS(SELECT 1 FROM profile_contacts_access WHERE user_id = ? AND profile_id = ?) AS has_single,
                       EXISTS(SELECT 1 FROM favorites WHERE user_id = ? AND profile_id = ?) AS is_fav,
                       (SELECT COUNT(*) FROM views_log WHERE user_id = ? AND profile_id = ?) AS views_cnt""",
                (user_id, user_id, profile_id, user_id, profile_id, user_id, profile_id),
            )
            conn.commit()
            has_full = bool(is_adm or (row and int(row["has_full"] or 0) == 1))
            has_single = bool(row and row["has_single"])
            is_fav = bool(row and row["is_fav"])
            views_cnt = max(1, int(row["views_cnt"] or 1)) if row else 1
            return {
                "views_count": views_cnt,
                "can_view": bool(has_full or has_single),
                "has_full": has_full,
                "is_fav": is_fav,
            }

        return self._run_with_conn(_op, tx=True)

    def list_profiles(self, limit: int = 200, offset: int = 0) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                """SELECT p.id, p.name, p.city, p.tg_link, p.tg_user_id, p.photo_file_id,
                          (p.photo_bytes IS NOT NULL) AS has_photo_blob,
                          (SELECT COUNT(*) FROM views_log v WHERE v.profile_id = p.id) AS views_count
                   FROM profiles p
                   ORDER BY p.id ASC
                   LIMIT ? OFFSET ?""",
                (limit, offset),
            )

        return self._run_with_conn(_op)

    def get_profiles_without_photo_blob(self) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                "SELECT id, photo_file_id FROM profiles WHERE photo_bytes IS NULL ORDER BY id ASC",
            )

        return self._run_with_conn(_op)

    # --- Журнал действий, просмотры, аналитика, бэкап и сброс ---

    def log_activity(self, user_id: int, action: str) -> None:
        clean_action = (action or "").strip()
        if not user_id or not clean_action:
            return
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        def _op(conn) -> None:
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

        self._run_with_conn(_op)

    def get_user_activity_logs(self, user_id: int, limit: int = 40) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                """SELECT id, user_id, action, created_at
                   FROM activity_log WHERE user_id = ? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )

        return self._run_with_conn(_op)

    def get_profile_views_summary(self, profile_id: int) -> dict:
        def _op(conn) -> dict:
            row = self._fetchone(
                conn,
                "SELECT COUNT(*) AS total_views, COUNT(DISTINCT user_id) AS unique_users FROM views_log WHERE profile_id = ?",
                (profile_id,),
            )
            return {
                "total_views": int(row["total_views"]) if row else 0,
                "unique_users": int(row["unique_users"]) if row else 0,
            }

        return self._run_with_conn(_op)

    def get_profiles_views_report(self, limit: int = 15, offset: int = 0) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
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

        return self._run_with_conn(_op)

    def get_top_profiles(self, limit: int = 10) -> list[dict]:
        def _op(conn) -> list[dict]:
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

        return self._run_with_conn(_op)

    def get_unviewed_profiles(self, limit: int = 50) -> list[dict]:
        def _op(conn) -> list[dict]:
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

        return self._run_with_conn(_op)

    def get_profile_viewers_list(self, profile_id: int, limit: int = 30) -> list[dict]:
        def _op(conn) -> list[dict]:
            return self._fetchall(
                conn,
                """SELECT v.user_id, u.username, u.first_name,
                          COUNT(*) AS views_count,
                          MAX(v.viewed_at) AS last_viewed_at
                   FROM views_log v
                   LEFT JOIN users u ON u.user_id = v.user_id
                   WHERE v.profile_id = ?
                   GROUP BY v.user_id, u.username, u.first_name
                   ORDER BY views_count DESC
                   LIMIT ?""",
                (profile_id, limit),
            )

        return self._run_with_conn(_op)

    def get_stats(self) -> dict:
        since_24h = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        since_7d = (datetime.utcnow() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        # до захвата соединения, чтобы не занимать второе из пула
        active_admin_id = self.get_active_admin_id()

        def _op(conn) -> dict:
            row = self._fetchone(
                conn,
                """SELECT
                       (SELECT COUNT(*) FROM profiles) AS profiles,
                       (SELECT COUNT(*) FROM profiles WHERE photo_bytes IS NOT NULL) AS profiles_with_blob,
                       (SELECT COUNT(*) FROM users) AS users,
                       (SELECT COUNT(*) FROM users WHERE has_access = 1) AS full_access_users,
                       (SELECT COUNT(*) FROM views_log) AS total_views,
                       (SELECT COUNT(DISTINCT user_id) FROM views_log) AS unique_viewers,
                       (SELECT COUNT(*) FROM views_log WHERE viewed_at >= ?) AS views_24h,
                       (SELECT COUNT(*) FROM views_log WHERE viewed_at >= ?) AS views_7d""",
                (since_24h, since_7d),
            )
            stats = {key: int(value or 0) for key, value in (row or {}).items()}
            stats["active_admin_id"] = active_admin_id
            stats["backup_admin_id"] = self.backup_admin_id
            return stats

        return self._run_with_conn(_op)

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

        def _pg_backup(pg_conn) -> str:
            lite_conn = sqlite3.connect(dst)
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
                return dst
            except Exception:
                try:
                    os.remove(dst)
                except OSError:
                    pass
                raise
            finally:
                lite_conn.close()
                try:
                    # set_session нельзя вызывать внутри транзакции: без rollback
                    # соединение вернулось бы в пул в режиме readonly
                    pg_conn.rollback()
                    pg_conn.set_session(isolation_level="READ COMMITTED", readonly=False)
                except Exception:
                    pg_conn.close()

        return self._run_with_conn(_pg_backup, tx=True)
