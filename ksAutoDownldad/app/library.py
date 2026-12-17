"""SQLite state for the managed Kuaishou archive."""

import os
import re
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from . import manager as legacy

SCHEMA = """
CREATE TABLE IF NOT EXISTS ks_alias (
    id TEXT PRIMARY KEY, author_id TEXT NOT NULL, kind TEXT NOT NULL,
    verified_at TEXT, replaced_at TEXT
);
CREATE INDEX IF NOT EXISTS ks_alias_author ON ks_alias(author_id);
CREATE INDEX IF NOT EXISTS ks_works_author ON works(author_id);
CREATE TABLE IF NOT EXISTS ks_identity (
    author_id TEXT PRIMARY KEY, profile_id TEXT, verified_at TEXT,
    baseline TEXT, tracking TEXT NOT NULL DEFAULT 'undecided', last_scan_started_at TEXT
);
CREATE TABLE IF NOT EXISTS ks_archive (
    author_id TEXT NOT NULL, path TEXT NOT NULL, PRIMARY KEY(author_id,path)
);
CREATE TABLE IF NOT EXISTS ks_unavailable (
    id TEXT PRIMARY KEY, author_id TEXT, reason TEXT NOT NULL, checked_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ks_excluded (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS ks_task (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, params TEXT NOT NULL,
    state TEXT NOT NULL, started_at TEXT NOT NULL, ended_at TEXT, error TEXT, log TEXT NOT NULL DEFAULT '',
    checkpoint_input_id TEXT, checkpoint_position INTEGER, checkpoint_index INTEGER,
    checkpoint_state TEXT, checkpoint_updated_at TEXT
);
CREATE TABLE IF NOT EXISTS ks_task_author (
    task_id INTEGER NOT NULL, input_id TEXT NOT NULL, author_id TEXT,
    name TEXT, folder TEXT, since TEXT, state TEXT NOT NULL, message TEXT,
    position INTEGER, found INTEGER DEFAULT 0, completed INTEGER DEFAULT 0,
    target INTEGER DEFAULT 0, candidates TEXT, profile_id TEXT, scan_started_at TEXT,
    PRIMARY KEY(task_id,input_id)
);
CREATE TABLE IF NOT EXISTS ks_task_work (
    task_id INTEGER NOT NULL, input_id TEXT NOT NULL, work_id TEXT NOT NULL,
    published TEXT, state TEXT NOT NULL DEFAULT 'pending', note TEXT,
    confirmed_at TEXT,
    PRIMARY KEY(task_id,input_id,work_id)
);
CREATE INDEX IF NOT EXISTS ks_task_work_lookup ON ks_task_work(work_id,state);
CREATE INDEX IF NOT EXISTS ks_task_author_lookup ON ks_task_author(author_id,state);
CREATE TABLE IF NOT EXISTS ks_manual (
    work_id TEXT NOT NULL, author_id TEXT NOT NULL, note TEXT NOT NULL, confirmed_at TEXT NOT NULL,
    PRIMARY KEY(work_id,author_id)
);
CREATE TABLE IF NOT EXISTS ks_media (
    work_id TEXT NOT NULL, slot TEXT NOT NULL, path TEXT NOT NULL,
    size INTEGER, state TEXT NOT NULL, error TEXT,
    PRIMARY KEY(work_id,slot)
);
CREATE TABLE IF NOT EXISTS ks_category (name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS ks_collection (name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS ks_dimension (name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS ks_author_category (
    author_id TEXT NOT NULL, name TEXT NOT NULL, stars INTEGER NOT NULL CHECK(stars BETWEEN 1 AND 5),
    PRIMARY KEY(author_id,name)
);
CREATE TABLE IF NOT EXISTS ks_author_collection (
    author_id TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY(author_id,name)
);
CREATE TABLE IF NOT EXISTS ks_author_rating (
    author_id TEXT NOT NULL, name TEXT NOT NULL, stars INTEGER CHECK(stars BETWEEN 1 AND 5),
    note TEXT, PRIMARY KEY(author_id,name)
);
CREATE TABLE IF NOT EXISTS ks_author_like (
    account_id TEXT NOT NULL, author_id TEXT NOT NULL, liked_at TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'manual_init', PRIMARY KEY(account_id,author_id)
);
"""


def now():
    return datetime.now().isoformat(timespec="seconds")


@contextmanager
def db():
    conn = legacy.get_db()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def init(recover=False):
    legacy.init_db()
    with db() as conn:
        likes_table_existed = bool(conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ks_author_like'").fetchone())
        conn.executescript(SCHEMA)
        for table, columns in (
            ("ks_task", {"log": "TEXT NOT NULL DEFAULT ''", "checkpoint_input_id": "TEXT",
                          "checkpoint_position": "INTEGER", "checkpoint_index": "INTEGER",
                          "checkpoint_state": "TEXT", "checkpoint_updated_at": "TEXT"}),
            ("ks_identity", {"last_scan_started_at": "TEXT"}),
            ("ks_task_author", {"profile_id": "TEXT", "scan_started_at": "TEXT"}),
        ):
            existing = {column[1] for column in conn.execute(f"PRAGMA table_info({table})")}
            for column, definition in columns.items():
                if column not in existing:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
        conn.execute("""
            INSERT OR IGNORE INTO ks_alias(id,author_id,kind)
            SELECT id,id,CASE WHEN id <> '' AND id NOT GLOB '*[^0-9]*'
            THEN 'numeric' ELSE 'imported' END FROM authors
        """)
        # Seed the archive only once, when this relationship table is first
        # introduced. Re-running init() must not mark later authors as liked.
        if not likes_table_existed:
            conn.execute("""INSERT OR IGNORE INTO ks_author_like(account_id,author_id,liked_at,source)
                         SELECT '3xs57fq36w77qny',id,COALESCE(NULLIF(first_seen,''),?), 'manual_init'
                         FROM authors""", (now(),))
        if recover:
            conn.execute("UPDATE ks_task SET state='interrupted',ended_at=? WHERE state='running'", (now(),))
            conn.execute("UPDATE ks_task_author SET state='interrupted' WHERE state='running'")
    cleanup()


def cleanup():
    try:
        retention_days = int(legacy.get_config("task_retention_days", "30"))
    except (TypeError, ValueError):
        retention_days = 30
    if retention_days <= 0:
        return
    cutoff = (datetime.now() - timedelta(days=retention_days)).isoformat(timespec="seconds")
    with db() as conn:
        ids = conn.execute("""
            SELECT id FROM ks_task WHERE ended_at < ? AND state NOT IN ('interrupted','stopped')
            AND NOT EXISTS(SELECT 1 FROM ks_task_work w WHERE w.task_id=ks_task.id AND w.state IN ('pending','conflict'))
            AND NOT EXISTS(SELECT 1 FROM ks_task_author a WHERE a.task_id=ks_task.id
                           AND a.state IN ('approval','ambiguous','interrupted','baseline'))
        """, (cutoff,)).fetchall()
        for (task_id,) in ids:
            for table in ("ks_task_work", "ks_task_author"):
                conn.execute(f"DELETE FROM {table} WHERE task_id=?", (task_id,))
            conn.execute("DELETE FROM ks_task WHERE id=?", (task_id,))


def parse_id(value):
    if value is None or isinstance(value, bool):
        raise ValueError("请输入博主 ID")
    value = str(value).strip()
    if '://' in value:
        url = urlsplit(value)
        parts = url.path.strip('/').split('/')
        if url.hostname != 'live.kuaishou.com' or len(parts) != 2 or parts[0] != 'profile':
            raise ValueError("需要快手直播站主页链接或博主 ID")
        value = parts[1]
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', value):
        raise ValueError(f"无效的博主 ID：{value}")
    return value


def is_numeric(value):
    return value.isascii() and value.isdecimal()


def archive_root():
    configured = legacy.get_config("download_root") or os.getenv("KS_DOWNLOAD_ROOT")
    if configured:
        return Path(configured).expanduser().resolve()
    if os.name == "nt" and Path(legacy.BASE_DIR).is_dir():
        return Path(legacy.BASE_DIR)
    return Path.home() / "Downloads" / "快手归档"


def get(conn, query, params=()):
    result = conn.execute(query, params).fetchone()
    return dict(result) if result is not None else {}


def identities(conn, input_id):
    alias = get(conn, "SELECT * FROM ks_alias WHERE id=?", (input_id,))
    author_id = alias.get("author_id", input_id)
    identity = get(conn, "SELECT * FROM ks_identity WHERE author_id=?", (author_id,))
    author = get(conn, "SELECT * FROM authors WHERE id=?", (author_id,))
    return author_id, alias, identity, author


def excluded(conn, input_id, author_id):
    return bool(conn.execute("""
        SELECT 1 FROM ks_excluded e LEFT JOIN ks_alias a ON e.id=a.id
        WHERE e.id=? OR (a.author_id=? AND a.kind<>'historical') LIMIT 1
    """, (input_id, author_id)).fetchone())


def unavailable(conn, input_id, profile=None):
    if profile and profile != input_id:
        return get(conn, "SELECT * FROM ks_unavailable WHERE id=?", (profile,))
    return get(conn, "SELECT * FROM ks_unavailable WHERE id=?", (input_id,))


def mark_unavailable(input_id, author_id, reason):
    with db() as conn:
        conn.execute("INSERT OR REPLACE INTO ks_unavailable VALUES (?,?,?,?)",
                     (input_id, author_id, reason, now()))


def register(input_id, author_id, profile, name="", folder=None, extra_id=None):
    values = {input_id, profile, extra_id} - {None, ""}
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for value in values:
            if not value:
                continue
            existing, _, _, owner = identities(conn, value)
            if existing != author_id and owner:
                raise ValueError(f"ID {value} 已属于博主 {existing}，需要先核对两个档案")
        conn.execute("INSERT OR IGNORE INTO authors(id,name,first_seen) VALUES (?,?,?)",
                     (author_id, name, now()))
        if folder:
            conn.execute("""INSERT OR IGNORE INTO ks_archive
                            SELECT id,folder_path FROM authors WHERE id=? AND COALESCE(folder_path,'')<>''""",
                         (author_id,))
            conn.execute("INSERT OR IGNORE INTO ks_archive VALUES (?,?)", (author_id, folder))
        conn.execute("""UPDATE authors SET name=CASE WHEN COALESCE(name,'') IN ('','(未知)')
                         AND ? <> '' THEN ? ELSE name END,
                         folder_path=COALESCE(?,folder_path) WHERE id=?""",
                     (name, name, folder, author_id))
        conn.execute("INSERT OR IGNORE INTO ks_identity(author_id) VALUES (?)", (author_id,))
        if profile:
            previous = get(conn, "SELECT profile_id FROM ks_identity WHERE author_id=?", (author_id,)).get("profile_id")
            if previous and previous != profile:
                conn.execute("UPDATE ks_alias SET kind='historical',replaced_at=? WHERE id=? AND kind='profile'",
                             (now(), previous))
            conn.execute("UPDATE ks_identity SET profile_id=?,verified_at=? WHERE author_id=?",
                         (profile, now(), author_id))
        for value in values:
            kind = "numeric" if is_numeric(value) else "profile" if value == profile else "imported"
            conn.execute("""
                INSERT INTO ks_alias(id,author_id,kind,verified_at) VALUES (?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET author_id=excluded.author_id,
                kind=CASE WHEN ks_alias.kind IN ('profile','historical') AND excluded.kind='imported'
                          THEN ks_alias.kind ELSE excluded.kind END,
                verified_at=COALESCE(excluded.verified_at,ks_alias.verified_at),
                replaced_at=CASE WHEN excluded.kind='profile' THEN NULL ELSE ks_alias.replaced_at END
            """, (value, author_id, kind, now() if profile else None))
        if profile:
            conn.execute("DELETE FROM ks_unavailable WHERE id=?", (profile,))
            recovered = extra_id or (input_id if is_numeric(input_id) else None)
            if recovered:
                conn.execute("DELETE FROM ks_unavailable WHERE id=?", (recovered,))


def merge_archives(primary, secondary, folder, profile):
    """Associate two user-confirmed archives, retaining both sets of files."""
    if primary == secondary:
        raise ValueError("请选择两个不同的本地档案")
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        authors = [get(conn, "SELECT * FROM authors WHERE id=?", (aid,)) for aid in (primary, secondary)]
        if not all(authors):
            raise ValueError("档案已变动，请刷新后再处理")
        conn.execute("INSERT OR IGNORE INTO ks_identity(author_id) VALUES (?)", (primary,))
        for author in authors:
            if author["folder_path"]:
                conn.execute("INSERT OR IGNORE INTO ks_archive VALUES (?,?)", (author["id"], author["folder_path"]))
        paths = {r[0] for r in conn.execute("SELECT path FROM ks_archive WHERE author_id IN (?,?)", (primary, secondary))}
        if folder not in paths and (folder or paths):
            raise ValueError("请选择已登记的写入目录")
        if identities(conn, profile)[0] not in (primary, secondary):
            raise ValueError("主页归属已变动，请重新核对")
        conn.execute("UPDATE ks_identity SET profile_id=?,verified_at=? WHERE author_id=?",
                     (profile, now(), primary))
        conn.execute("""UPDATE ks_identity SET last_scan_started_at=(
                        SELECT MAX(last_scan_started_at) FROM ks_identity WHERE author_id IN (?,?))
                        WHERE author_id=?""", (primary, secondary, primary))
        conn.execute("""UPDATE ks_alias SET kind='historical',replaced_at=?
                        WHERE author_id IN (?,?) AND kind='profile' AND id<>?""",
                     (now(), primary, secondary, profile))
        for table, columns in (
            ("ks_archive", "path"), ("ks_author_category", "name,stars"),
            ("ks_author_collection", "name"), ("ks_author_rating", "name,stars,note"),
            ("ks_manual", "work_id,note,confirmed_at"),
        ):
            conn.execute(f"""INSERT OR IGNORE INTO {table}(author_id,{columns})
                             SELECT ?,{columns} FROM {table} WHERE author_id=?""", (primary, secondary))
            conn.execute(f"DELETE FROM {table} WHERE author_id=?", (secondary,))
        for table in ("ks_alias", "ks_unavailable", "ks_task_author", "works"):
            conn.execute(f"UPDATE {table} SET author_id=? WHERE author_id=?", (primary, secondary))
        conn.execute("UPDATE ks_alias SET kind='profile',verified_at=?,replaced_at=NULL WHERE id=? AND kind<>'numeric'",
                     (now(), profile))
        conn.execute("DELETE FROM ks_unavailable WHERE id=?", (profile,))
        conn.execute("""UPDATE authors SET folder_path=?, favorite=MAX(COALESCE(favorite,0),?),
                        need_confirm=MAX(COALESCE(need_confirm,0),?),
                        downloaded_count=MAX(COALESCE(downloaded_count,0),?)
                        WHERE id=?""", (folder or None, authors[1]["favorite"] or 0,
                                        authors[1]["need_confirm"] or 0, authors[1]["downloaded_count"] or 0, primary))
        official_stats(conn, primary)
        conn.execute("DELETE FROM ks_identity WHERE author_id=?", (secondary,))
        conn.execute("DELETE FROM authors WHERE id=?", (secondary,))


def folder_candidates(folder):
    if not folder or not folder.strip():
        raise ValueError("请输入归档目录")
    root = Path(folder).expanduser().resolve(strict=True)
    if not root.is_dir():
        raise ValueError("请选择本机可读取的归档根目录")
    results = []
    for current, subdirs, files in os.walk(root):
        path = Path(current)
        subdirs[:] = sorted(name for name in subdirs if not name.startswith("."))
        if not any(Path(name).suffix.lower() in legacy.MEDIA_EXTS and not (path / name).is_symlink()
                   for name in files):
            continue
        suffix = path.name.rsplit(maxsplit=1)[-1] if path.name.strip() else ""
        try:
            candidate = parse_id(suffix)
        except ValueError:
            continue
        results.append({"id": candidate, "folder": str(path)})
        subdirs.clear()
    return results


def official_stats(conn, author_id):
    conn.execute("""UPDATE authors SET downloaded_count=MAX(COALESCE(downloaded_count,0),
        (SELECT COUNT(*) FROM works WHERE author_id=?)) WHERE id=?""", (author_id, author_id))


def archive_paths(conn, author_id):
    primary = get(conn, "SELECT folder_path FROM authors WHERE id=?", (author_id,)).get("folder_path")
    paths = [r[0] for r in conn.execute("SELECT path FROM ks_archive WHERE author_id=? ORDER BY path", (author_id,))]
    return list(dict.fromkeys(path for path in [primary, *paths] if path))


def pending_for(task_id, input_id):
    with db() as conn:
        return {row[0] for row in conn.execute("""
            SELECT work_id FROM ks_task_work WHERE task_id=? AND input_id=? AND state='pending'
        """, (task_id, input_id))}


def settle_work(conn, work_id, author_id, published):
    media = conn.execute("SELECT * FROM ks_media WHERE work_id=? ORDER BY slot", (work_id,)).fetchall()
    if not media or any(row["state"] != "complete" for row in media):
        return False
    conn.execute("""
        INSERT INTO works(work_id,author_id,work_type,downloaded_at,file_path) VALUES (?,?,?,?,?)
        ON CONFLICT(work_id) DO UPDATE SET file_path=excluded.file_path,work_type=excluded.work_type
        WHERE works.author_id=excluded.author_id
    """, (work_id, author_id, "image" if any(m["slot"].startswith("image") for m in media) else "video",
          now(), media[0]["path"]))
    conn.execute("""UPDATE ks_task_work SET state='complete',note=NULL WHERE work_id=? AND state='pending'
                 AND EXISTS (SELECT 1 FROM ks_task_author a WHERE a.task_id=ks_task_work.task_id
                    AND a.input_id=ks_task_work.input_id AND a.author_id=?)""", (work_id, author_id))
    official_stats(conn, author_id)
    return True
