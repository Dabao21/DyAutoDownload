#!/usr/bin/env python3
"""
抖音作品提取+下载一体化流水线 v2.0
技术方案:
  - 提取阶段: Playwright打开用户主页，从React Fiber树提取defaultDataList获取所有作品数据
  - 下载阶段: 关闭浏览器，用requests并行下载视频和图片
  - 支持按实际媒体字段下载视频和图集，兼容不同 awemeType 值
  - 支持从喜欢作品中提取作者并去重
用法:
    python dy_pipeline.py auto --ids 37890832945
    python dy_pipeline.py auto --ids 37890832945 MS4wLjABAAAAvzoFBKF9up0UNK1rr62MKY8XyFPKsmABaip6LmU9g_XAAVIBZ1vEUd3gxnrV3Oeq
    python dy_pipeline.py auto --ids-file ids.txt
    python dy_pipeline.py auto --from-likes --like-range 6-20
    python dy_pipeline.py auto --download-only
    python dy_pipeline.py download --data dy_data.txt
"""

import argparse
import ast
import json
import os
import re
import sys
import time
import threading
import socket
import subprocess
import sqlite3
import tempfile
import uuid
import requests
from datetime import datetime
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack
from playwright.sync_api import sync_playwright

LEGACY_BASE_DIR = r"K:\DY autoDownload"


def _resolve_data_dir():
    configured_dir = os.environ.get("DYAUTODOWNLOAD_DATA_DIR")
    if configured_dir:
        return os.path.abspath(os.path.expanduser(configured_dir))
    if os.name == "nt":
        return LEGACY_BASE_DIR

    # Reuse a database created by the older macOS build, where the Windows
    # path was interpreted as a directory relative to the launch directory.
    legacy_candidates = (
        os.path.abspath(LEGACY_BASE_DIR),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), LEGACY_BASE_DIR),
    )
    for candidate in legacy_candidates:
        if os.path.isfile(os.path.join(candidate, "dy_manager.db")):
            return candidate

    if sys.platform == "darwin":
        return os.path.expanduser("~/Library/Application Support/DyAutoDownload")
    data_home = os.environ.get("XDG_DATA_HOME", os.path.expanduser("~/.local/share"))
    return os.path.join(os.path.expanduser(data_home), "DyAutoDownload")


DATA_DIR = _resolve_data_dir()
if os.name == "nt":
    BASE_DIR = LEGACY_BASE_DIR
elif sys.platform == "darwin":
    BASE_DIR = os.path.expanduser("~/Movies/DyAutoDownload")
else:
    BASE_DIR = os.path.expanduser("~/Videos/DyAutoDownload")

DATA_FILE = os.path.join(DATA_DIR, "dy_data.txt")
DB_PATH = os.path.join(DATA_DIR, "dy_manager.db")
MAX_RETRIES = 3
DEFAULT_WORKERS = 4
DOWNLOAD_CHUNK_SIZE = 256 * 1024
DOWNLOAD_PROGRESS_INTERVAL = 2
DOWNLOAD_EVENT_BATCH = 128
DOWNLOAD_EVENT_INTERVAL = 5
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp"}
VIDEO_EXTENSIONS = {".mp4", ".mov", ".avi"}

# Chrome 调试端口（CDP 模式，连接已有 Chrome 复用登录态）
if os.name == "nt":
    DEFAULT_CHROME_PATH = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
    DEFAULT_CHROME_USER_DATA = r"C:\temp\douyin-debug"
elif sys.platform == "darwin":
    DEFAULT_CHROME_PATH = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    DEFAULT_CHROME_USER_DATA = os.path.join(DATA_DIR, "ChromeProfile")
else:
    DEFAULT_CHROME_PATH = "google-chrome"
    DEFAULT_CHROME_USER_DATA = os.path.join(DATA_DIR, "ChromeProfile")

CHROME_PATH = os.environ.get("DYAUTODOWNLOAD_CHROME_PATH", DEFAULT_CHROME_PATH)
CHROME_DEBUG_USER_DATA = os.path.expanduser(
    os.environ.get("DYAUTODOWNLOAD_CHROME_USER_DATA", DEFAULT_CHROME_USER_DATA))

CANCEL_EVENT = threading.Event()


def init_db():
    """初始化 SQLite 数据库（博主表 + 作品表）"""
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS authors (
        author_id TEXT PRIMARY KEY,
        nickname TEXT,
        sec_uid TEXT,
        aweme_count INTEGER DEFAULT 0,
        last_checked INTEGER DEFAULT 0,
        last_extracted_at TEXT,
        downloaded_count INTEGER DEFAULT 0,
        photo_count INTEGER DEFAULT 0,
        video_count INTEGER DEFAULT 0,
        first_seen TEXT,
        folder_path TEXT,
        created_at TEXT,
        need_confirm INTEGER DEFAULT 0,
        threshold_exempt INTEGER DEFAULT 0
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS works (
        aweme_id TEXT PRIMARY KEY,
        author_id TEXT,
        aweme_type INTEGER,
        create_time INTEGER,
        downloaded_at TEXT,
        file_path TEXT,
        expected_media_count INTEGER
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS system_config (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TEXT
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_authors_folder_path ON authors(folder_path)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_works_file_path ON works(file_path)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_works_author ON works(author_id)")
    c.executescript("""
        CREATE TABLE IF NOT EXISTS download_tasks (
            task_id TEXT PRIMARY KEY,
            task_type TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            target_author_count INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL DEFAULT '',
            plan_json TEXT NOT NULL DEFAULT '{}',
            records_download_bytes INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS task_authors (
            task_id TEXT NOT NULL,
            author_id TEXT NOT NULL,
            status TEXT NOT NULL,
            baseline_time INTEGER NOT NULL DEFAULT 0,
            discovered_count INTEGER NOT NULL DEFAULT 0,
            completed_count INTEGER NOT NULL DEFAULT 0,
            completion_rate REAL NOT NULL DEFAULT 0,
            error TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (task_id, author_id),
            FOREIGN KEY (task_id) REFERENCES download_tasks(task_id)
        );
        CREATE TABLE IF NOT EXISTS task_events (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            author_id TEXT NOT NULL DEFAULT '',
            aweme_id TEXT NOT NULL DEFAULT '',
            message TEXT NOT NULL DEFAULT '',
            downloaded_bytes INTEGER,
            created_at TEXT NOT NULL,
            FOREIGN KEY(task_id) REFERENCES download_tasks(task_id)
        );
        CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id,event_id);
        CREATE TABLE IF NOT EXISTS task_payloads (
            task_id TEXT NOT NULL,
            author_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (task_id, author_id),
            FOREIGN KEY (task_id) REFERENCES download_tasks(task_id)
        );
        CREATE TABLE IF NOT EXISTS pending_works (
            author_id TEXT NOT NULL,
            aweme_id TEXT NOT NULL,
            aweme_type INTEGER NOT NULL DEFAULT 0,
            create_time INTEGER NOT NULL DEFAULT 0,
            first_task_id TEXT NOT NULL,
            last_task_id TEXT NOT NULL,
            status TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (author_id, aweme_id)
        );
        CREATE TABLE IF NOT EXISTS pending_media (
            author_id TEXT NOT NULL,
            aweme_id TEXT NOT NULL,
            media_index INTEGER NOT NULL,
            media_type TEXT NOT NULL,
            target_path TEXT NOT NULL,
            status TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (author_id, aweme_id, media_index)
        );
        CREATE TABLE IF NOT EXISTS work_media (
            media_id INTEGER PRIMARY KEY AUTOINCREMENT,
            author_id TEXT NOT NULL,
            aweme_id TEXT NOT NULL,
            media_index INTEGER NOT NULL,
            media_type TEXT NOT NULL,
            file_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'downloaded',
            file_size INTEGER NOT NULL DEFAULT 0,
            modified_at REAL,
            last_verified_at TEXT,
            source TEXT NOT NULL DEFAULT 'download',
            UNIQUE(author_id, aweme_id, media_index)
        );
        CREATE INDEX IF NOT EXISTS idx_work_media_work
            ON work_media(author_id, aweme_id, media_index);
        CREATE INDEX IF NOT EXISTS idx_work_media_path ON work_media(file_path);
        CREATE TABLE IF NOT EXISTS removed_work_images (
            author_id TEXT NOT NULL,
            aweme_id TEXT NOT NULL,
            image_number INTEGER NOT NULL,
            PRIMARY KEY(author_id, aweme_id, image_number)
        );
        CREATE TABLE IF NOT EXISTS likes_exclusions (
            author_id TEXT PRIMARY KEY,
            sec_uid TEXT NOT NULL DEFAULT '',
            nickname TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS schema_migrations (
            migration_key TEXT PRIMARY KEY,
            applied_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS library_scans (
            scan_id TEXT PRIMARY KEY,
            root_path TEXT NOT NULL,
            status TEXT NOT NULL,
            scan_mode TEXT NOT NULL,
            known_cursor INTEGER NOT NULL DEFAULT 0,
            current_directory TEXT NOT NULL DEFAULT '',
            enumerated_files INTEGER NOT NULL DEFAULT 0,
            cursor_json TEXT NOT NULL DEFAULT '[]',
            scanned_files INTEGER NOT NULL DEFAULT 0,
            issue_count INTEGER NOT NULL DEFAULT 0,
            started_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            finished_at TEXT,
            error TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS library_issues (
            issue_id INTEGER PRIMARY KEY AUTOINCREMENT,
            scan_id TEXT NOT NULL,
            issue_type TEXT NOT NULL,
            author_id TEXT NOT NULL DEFAULT '',
            aweme_id TEXT NOT NULL DEFAULT '',
            file_path TEXT NOT NULL DEFAULT '',
            evidence TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'open',
            created_at TEXT NOT NULL,
            UNIQUE(scan_id, issue_type, author_id, aweme_id, file_path)
        );
        CREATE INDEX IF NOT EXISTS idx_library_issues_scan ON library_issues(scan_id,status);
        CREATE TABLE IF NOT EXISTS library_scan_directories (
            scan_id TEXT NOT NULL,
            directory_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            PRIMARY KEY(scan_id,directory_path)
        );
        CREATE TABLE IF NOT EXISTS library_scan_files (
            file_id INTEGER PRIMARY KEY AUTOINCREMENT,
            scan_id TEXT NOT NULL,
            file_path TEXT NOT NULL,
            directory_path TEXT NOT NULL,
            basename TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            UNIQUE(scan_id,file_path)
        );
        CREATE INDEX IF NOT EXISTS idx_library_scan_files_pending
            ON library_scan_files(scan_id,status,file_id);
        CREATE TABLE IF NOT EXISTS download_plan_previews (
            preview_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            request_json TEXT NOT NULL,
            result_json TEXT NOT NULL DEFAULT '{}',
            error TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS manual_download_confirmations (
            confirmation_id INTEGER PRIMARY KEY AUTOINCREMENT,
            author_id TEXT NOT NULL,
            aweme_id TEXT NOT NULL,
            confirmed_at TEXT NOT NULL,
            note TEXT NOT NULL DEFAULT '',
            previous_status TEXT NOT NULL,
            previous_error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_pending_works_status ON pending_works(status, updated_at);
        CREATE INDEX IF NOT EXISTS idx_task_authors_task ON task_authors(task_id, status);
    """)
    # 迁移：旧表加列
    c.execute("PRAGMA table_info(authors)")
    existing_cols = {row[1] for row in c.fetchall()}
    for col in ("need_confirm", "photo_count", "video_count", "pending_work_count", "threshold_exempt"):
        if col not in existing_cols:
            c.execute(f"ALTER TABLE authors ADD COLUMN {col} INTEGER DEFAULT 0")
    if "last_extracted_at" not in existing_cols:
        c.execute("ALTER TABLE authors ADD COLUMN last_extracted_at TEXT")
        c.execute("""WITH latest AS (SELECT author_id, MAX(created_at) AS extracted_at FROM task_events
                                     WHERE event_type='author_extract_completed' GROUP BY author_id)
                     UPDATE authors SET last_extracted_at=(SELECT extracted_at FROM latest
                                                           WHERE latest.author_id=authors.author_id)
                     WHERE author_id IN (SELECT author_id FROM latest)""")
    event_columns = {row[1] for row in c.execute("PRAGMA table_info(task_events)")}
    if "downloaded_bytes" not in event_columns:
        c.execute("ALTER TABLE task_events ADD COLUMN downloaded_bytes INTEGER")
    work_columns={row[1] for row in c.execute("PRAGMA table_info(works)").fetchall()}
    if "expected_media_count" not in work_columns:
        c.execute("ALTER TABLE works ADD COLUMN expected_media_count INTEGER")
    c.execute("""UPDATE works SET expected_media_count=1
               WHERE COALESCE(aweme_type,0)<>68 AND expected_media_count IS NULL""")
    scan_columns={row[1] for row in c.execute("PRAGMA table_info(library_scans)").fetchall()}
    if "known_cursor" not in scan_columns:
        c.execute("ALTER TABLE library_scans ADD COLUMN known_cursor INTEGER NOT NULL DEFAULT 0")
    if "current_directory" not in scan_columns:
        c.execute("ALTER TABLE library_scans ADD COLUMN current_directory TEXT NOT NULL DEFAULT ''")
    if "enumerated_files" not in scan_columns:
        c.execute("ALTER TABLE library_scans ADD COLUMN enumerated_files INTEGER NOT NULL DEFAULT 0")
    task_columns={row[1] for row in c.execute("PRAGMA table_info(download_tasks)").fetchall()}
    if "plan_json" not in task_columns:
        c.execute("ALTER TABLE download_tasks ADD COLUMN plan_json TEXT NOT NULL DEFAULT '{}' ")
    if "records_download_bytes" not in task_columns:
        c.execute("ALTER TABLE download_tasks ADD COLUMN records_download_bytes INTEGER NOT NULL DEFAULT 0")
    c.execute("""UPDATE authors SET pending_work_count=aweme_count
                 WHERE need_confirm=1 AND pending_work_count=0""")
    if not c.execute("SELECT 1 FROM schema_migrations WHERE migration_key='work_media_v1'").fetchone():
        migrate_work_media(c)
        c.execute("INSERT INTO schema_migrations(migration_key,applied_at) VALUES('work_media_v1',?)",
                  (datetime.now().isoformat(),))
    if not c.execute("SELECT 1 FROM schema_migrations WHERE migration_key='orphan_work_media_v1'").fetchone():
        # Older deletion routes removed works while leaving their media rows behind.
        orphan_media = """NOT EXISTS (SELECT 1 FROM works w WHERE w.aweme_id=work_media.aweme_id AND w.author_id=work_media.author_id)
                          AND NOT EXISTS (SELECT 1 FROM pending_works p WHERE p.author_id=work_media.author_id
                                          AND p.aweme_id=work_media.aweme_id)"""
        c.execute(f"""UPDATE library_issues SET status='dismissed'
                      WHERE status='open' AND issue_type='missing_file' AND EXISTS (
                          SELECT 1 FROM work_media WHERE work_media.file_path=library_issues.file_path
                          AND work_media.author_id=library_issues.author_id AND work_media.aweme_id=library_issues.aweme_id
                          AND {orphan_media})""")
        c.execute(f"DELETE FROM work_media WHERE {orphan_media}")
        c.execute("INSERT INTO schema_migrations(migration_key,applied_at) VALUES('orphan_work_media_v1',?)",
                  (datetime.now().isoformat(),))
    # 默认配置
    c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES ('skip_downloaded_days', '3', ?)",
              (datetime.now().isoformat(),))
    c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES ('works_confirm_threshold', '500', ?)",
              (datetime.now().isoformat(),))
    c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES ('download_dir', ?, ?)",
              (BASE_DIR, datetime.now().isoformat()))
    conn.commit()
    conn.close()


def migrate_work_media(cursor):
    """Copy known legacy paths only. Disk discovery belongs to an explicit scan job."""
    cursor.execute("""INSERT OR IGNORE INTO work_media
                      (author_id,aweme_id,media_index,media_type,file_path,status,file_size,source)
                      SELECT author_id,aweme_id,0,
                             CASE WHEN aweme_type=68 THEN 'image' ELSE 'video' END,
                             file_path,'legacy_unverified',0,'legacy_migration'
                      FROM works WHERE file_path IS NOT NULL AND file_path<>''""")


def create_library_scan(root_path, scan_mode="full"):
    """Create a persistent library-health scan record."""
    if scan_mode not in {"full", "known_paths"}:
        raise ValueError("无效的体检类型")
    scan_id = uuid.uuid4().hex
    now = datetime.now().isoformat()
    conn = get_db()
    conn.execute("""INSERT INTO library_scans
                    (scan_id,root_path,status,scan_mode,cursor_json,started_at,updated_at)
                    VALUES(?,?,'queued',?,'[]',?,?)""",
                 (scan_id, os.path.abspath(root_path), scan_mode, now, now))
    if scan_mode == "full":
        conn.execute("INSERT INTO library_scan_directories(scan_id,directory_path) VALUES(?,?)",
                     (scan_id, os.path.realpath(root_path)))
    conn.commit()
    conn.close()
    return scan_id


def run_library_scan(scan_id, cancel_event=None, batch_size=500, progress_callback=None):
    """Check known media paths and optionally scan a root incrementally."""
    conn = get_db()
    scan = conn.execute("SELECT * FROM library_scans WHERE scan_id=?", (scan_id,)).fetchone()
    if not scan:
        conn.close()
        raise ValueError("体检任务不存在")
    root_path, scan_mode = scan["root_path"], scan["scan_mode"]
    scanned_files, issue_count = scan["scanned_files"], scan["issue_count"]
    enumerated_files = scan["enumerated_files"]
    now = datetime.now().isoformat()
    conn.execute("UPDATE library_scans SET status='running',updated_at=? WHERE scan_id=?", (now, scan_id))
    conn.execute("UPDATE library_scan_directories SET status='queued' WHERE scan_id=? AND status='running'", (scan_id,))
    conn.commit()

    exclusions = likes_exclusion_keys(conn)
    excluded_author_ids = exclusions | {
        row["author_id"] for row in conn.execute("SELECT author_id,sec_uid FROM authors")
        if row["sec_uid"] in exclusions
    }

    def issue(issue_type, author_id="", aweme_id="", file_path="", evidence=""):
        nonlocal issue_count
        if author_id in excluded_author_ids and issue_type in {
            "missing_author_directory", "missing_file", "missing_media_record"
        }:
            return
        cursor = conn.execute("""INSERT OR IGNORE INTO library_issues
                                (scan_id,issue_type,author_id,aweme_id,file_path,evidence,created_at)
                                VALUES(?,?,?,?,?,?,?)""",
                             (scan_id, issue_type, author_id or "", aweme_id or "",
                              file_path or "", evidence or "", datetime.now().isoformat()))
        issue_count += cursor.rowcount

    try:
        last_media_id = scan["known_cursor"]
        author_folders = {os.path.realpath(row["folder_path"]): row["author_id"]
                          for row in conn.execute("SELECT author_id,folder_path FROM authors WHERE folder_path IS NOT NULL AND folder_path<>''")}
        for author in conn.execute("SELECT author_id,folder_path FROM authors WHERE folder_path IS NOT NULL AND folder_path<>''"):
            if not os.path.isdir(author["folder_path"]):
                issue("missing_author_directory",author["author_id"],"",author["folder_path"],
                      "博主记录中的目录不存在或无法访问")
        known_cursor = conn.execute("""SELECT media_id,author_id,aweme_id,file_path,file_size FROM work_media
                                       WHERE media_id>? ORDER BY media_id""", (last_media_id,))
        while True:
            rows = known_cursor.fetchmany(batch_size)
            if not rows:
                break
            for row in rows:
                if cancel_event and cancel_event.is_set():
                    break
                path = row["file_path"]
                scanned_files += 1
                last_media_id = row["media_id"]
                try:
                    stat = os.stat(path)
                    if stat.st_size <= 0:
                        issue("empty_file", row["author_id"], row["aweme_id"], path,
                              "数据库记录的媒体文件大小为 0")
                    conn.execute("""UPDATE work_media SET status=?,file_size=?,modified_at=?,last_verified_at=?
                                    WHERE media_id=?""",
                                 ("downloaded" if stat.st_size > 0 else "empty", stat.st_size,
                                  stat.st_mtime, datetime.now().isoformat(), row["media_id"]))
                except FileNotFoundError:
                    issue("missing_file", row["author_id"], row["aweme_id"], path,
                          "数据库记录存在，但本地文件不存在")
                    conn.execute("UPDATE work_media SET status='missing',last_verified_at=? WHERE media_id=?",
                                 (datetime.now().isoformat(), row["media_id"]))
                except OSError as exc:
                    issue("unreadable_file", row["author_id"], row["aweme_id"], path, str(exc))
                    conn.execute("UPDATE work_media SET status='unverified',last_verified_at=? WHERE media_id=?",
                                 (datetime.now().isoformat(), row["media_id"]))
            conn.execute("UPDATE library_scans SET known_cursor=?,scanned_files=?,issue_count=?,updated_at=? WHERE scan_id=?",
                         (last_media_id,scanned_files, issue_count, datetime.now().isoformat(), scan_id))
            conn.commit()
            if progress_callback:
                progress_callback(scanned_files, issue_count)
            if cancel_event and cancel_event.is_set():
                break

        if not (cancel_event and cancel_event.is_set()):
            incomplete = conn.execute("""SELECT w.author_id,w.aweme_id,w.expected_media_count,
                                              COUNT(m.media_id) AS recorded_count
                                       FROM works w LEFT JOIN work_media m
                                         ON m.author_id=w.author_id AND m.aweme_id=w.aweme_id
                                       WHERE w.expected_media_count IS NOT NULL
                                       GROUP BY w.author_id,w.aweme_id,w.expected_media_count
                                       HAVING COUNT(m.media_id)<w.expected_media_count""").fetchall()
            for row in incomplete:
                issue("missing_media_record",row["author_id"],row["aweme_id"],"",
                      f"作品预期 {row['expected_media_count']} 个媒体项，数据库只记录 {row['recorded_count']} 个")
            conn.execute("UPDATE library_scans SET issue_count=?,updated_at=? WHERE scan_id=?",
                         (issue_count,datetime.now().isoformat(),scan_id));conn.commit()

        if scan_mode == "full" and not (cancel_event and cancel_event.is_set()):
            media_exts = {".jpg", ".jpeg", ".png", ".webp", ".mp4", ".mov", ".avi"}
            # Persist only candidate media paths in SQLite, in bounded batches.
            # This keeps memory use bounded even when one directory contains
            # hundreds of thousands of files. Interrupted directories are
            # safely re-enumerated because inserts are idempotent.
            while not (cancel_event and cancel_event.is_set()):
                directory_row = conn.execute("""SELECT directory_path FROM library_scan_directories
                                               WHERE scan_id=? AND status='queued'
                                               ORDER BY directory_path LIMIT 1""", (scan_id,)).fetchone()
                if not directory_row:
                    break
                directory = directory_row["directory_path"]
                conn.execute("UPDATE library_scans SET current_directory=?,updated_at=? WHERE scan_id=?",
                             (directory,datetime.now().isoformat(),scan_id))
                conn.execute("UPDATE library_scan_directories SET status='running' WHERE scan_id=? AND directory_path=?",
                             (scan_id, directory))
                conn.commit()
                batch = []
                try:
                    with os.scandir(directory) as entries:
                        for entry in entries:
                            if cancel_event and cancel_event.is_set():
                                break
                            try:
                                if entry.is_dir(follow_symlinks=False):
                                    conn.execute("INSERT OR IGNORE INTO library_scan_directories(scan_id,directory_path) VALUES(?,?)",
                                                 (scan_id, os.path.realpath(entry.path)))
                                    continue
                                if not entry.is_file(follow_symlinks=False):
                                    continue
                            except OSError:
                                continue
                            enumerated_files += 1
                            if os.path.splitext(entry.name)[1].lower() not in media_exts:
                                if enumerated_files % batch_size == 0:
                                    conn.execute("UPDATE library_scans SET enumerated_files=?,updated_at=? WHERE scan_id=?",
                                                 (enumerated_files,datetime.now().isoformat(),scan_id))
                                    conn.commit()
                                    if progress_callback:
                                        progress_callback(scanned_files,issue_count)
                                continue
                            batch.append((scan_id, os.path.realpath(entry.path), directory, entry.name))
                            if len(batch) >= batch_size:
                                conn.executemany("""INSERT OR IGNORE INTO library_scan_files
                                                  (scan_id,file_path,directory_path,basename) VALUES(?,?,?,?)""", batch)
                                batch.clear()
                                conn.commit()
                                if progress_callback:
                                    progress_callback(scanned_files, issue_count)
                            elif enumerated_files % batch_size == 0:
                                conn.execute("UPDATE library_scans SET enumerated_files=?,updated_at=? WHERE scan_id=?",
                                             (enumerated_files,datetime.now().isoformat(),scan_id))
                                conn.commit()
                                if progress_callback:
                                    progress_callback(scanned_files,issue_count)
                except OSError as exc:
                    issue("unreadable_directory", file_path=directory, evidence=str(exc))
                if batch:
                    conn.executemany("""INSERT OR IGNORE INTO library_scan_files
                                      (scan_id,file_path,directory_path,basename) VALUES(?,?,?,?)""", batch)
                conn.execute("UPDATE library_scan_directories SET status=? WHERE scan_id=? AND directory_path=?",
                             ("queued" if cancel_event and cancel_event.is_set() else "completed",
                              scan_id, directory))
                conn.execute("UPDATE library_scans SET enumerated_files=?,updated_at=? WHERE scan_id=?",
                             (enumerated_files,datetime.now().isoformat(),scan_id))
                conn.commit()

            while not (cancel_event and cancel_event.is_set()):
                file_rows = conn.execute("""SELECT file_id,file_path,directory_path,basename
                                            FROM library_scan_files WHERE scan_id=? AND status='queued'
                                            ORDER BY file_id LIMIT ?""", (scan_id, batch_size)).fetchall()
                if not file_rows:
                    break
                for file_row in file_rows:
                    path = file_row["file_path"]
                    scanned_files += 1
                    linked = conn.execute("SELECT 1 FROM work_media WHERE file_path=? LIMIT 1", (path,)).fetchone()
                    if not linked:
                        match = re.search(r"(?:img|video)_(\d+)", file_row["basename"], re.IGNORECASE)
                        author_id = author_folders.get(file_row["directory_path"])
                        aweme_id = match.group(1) if match else ""
                        work = conn.execute("SELECT 1 FROM works WHERE aweme_id=? AND author_id=? LIMIT 1",
                                            (aweme_id, author_id or "")).fetchone() if match and author_id else None
                        if work:
                            issue("unlinked_media", author_id, aweme_id, path,
                                  "作品记录存在，但该文件尚未关联到作品媒体明细")
                        else:
                            issue("unlinked_file" if match and author_id else "unidentified_file",
                                  author_id or "", aweme_id, path,
                                  "文件名包含作品 ID，但数据库没有对应作品记录" if match and author_id
                                  else "无法从文件名和作者目录可靠识别作品归属")
                    conn.execute("UPDATE library_scan_files SET status='completed' WHERE file_id=?",
                                 (file_row["file_id"],))
                conn.execute("UPDATE library_scans SET scanned_files=?,issue_count=?,updated_at=? WHERE scan_id=?",
                             (scanned_files, issue_count, datetime.now().isoformat(), scan_id))
                conn.commit()
                if progress_callback:
                    progress_callback(scanned_files, issue_count)

        status = "cancelled" if cancel_event and cancel_event.is_set() else "completed"
        conn.execute("UPDATE library_scans SET status=?,current_directory=?,finished_at=?,updated_at=? WHERE scan_id=?",
                     (status, "" if status == "completed" else scan["current_directory"],
                      datetime.now().isoformat(), datetime.now().isoformat(), scan_id))
        conn.commit()
        return {"scan_id": scan_id, "status": status, "scanned_files": scanned_files,
                "issue_count": issue_count}
    except Exception as exc:
        conn.execute("UPDATE library_scans SET status='failed',error=?,updated_at=? WHERE scan_id=?",
                     (str(exc)[:1000], datetime.now().isoformat(), scan_id))
        conn.commit()
        raise
    finally:
        conn.close()


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def likes_exclusion_keys(conn=None):
    if conn is None:
        conn = get_db()
        try:
            return likes_exclusion_keys(conn)
        finally:
            conn.close()
    return {key for row in conn.execute("""SELECT e.author_id,e.sec_uid,a.author_id,a.sec_uid
                                            FROM likes_exclusions e LEFT JOIN authors a ON a.author_id=e.author_id""")
            for key in row if key}


def create_download_task(task_type, target_author_count=0, plan_snapshot=None):
    cleanup_completed_tasks()
    task_id = uuid.uuid4().hex
    now = datetime.now().isoformat()
    conn = get_db()
    conn.execute("""INSERT INTO download_tasks
                    (task_id, task_type, status, started_at, target_author_count,plan_json,records_download_bytes)
                    VALUES (?, ?, 'running', ?, ?, ?, 1)""",
                 (task_id, task_type, now, target_author_count,
                  json.dumps(plan_snapshot or {},ensure_ascii=False)))
    conn.commit()
    conn.close()
    record_task_event(task_id,"started",message=f"任务已创建，目标博主数 {target_author_count}")
    return task_id


def record_task_event(task_id,event_type,author_id="",aweme_id="",message=""):
    if not task_id:return
    record_task_events(task_id,[(event_type,author_id,aweme_id,message,None)])


def record_task_events(task_id,events):
    if not task_id or not events:return
    conn=get_db()
    created_at=datetime.now().isoformat()
    conn.executemany("""INSERT INTO task_events(task_id,event_type,author_id,aweme_id,message,created_at,downloaded_bytes)
                        VALUES(?,?,?,?,?,?,?)""",
                     [(task_id,event_type,author_id or "",aweme_id or "",str(message)[:1000],created_at,downloaded_bytes)
                      for event_type,author_id,aweme_id,message,downloaded_bytes in events])
    conn.commit();conn.close()


def record_author_extraction(task_id, author_id, work_count):
    now = datetime.now().isoformat()
    conn = get_db()
    try:
        with conn:
            conn.execute("UPDATE authors SET last_extracted_at=? WHERE author_id=?", (now, author_id))
            if task_id:
                conn.execute("""INSERT INTO task_events(task_id,event_type,author_id,message,created_at)
                                VALUES(?,'author_extract_completed',?,?,?)""",
                             (task_id, author_id, f"提取到 {work_count} 条作品", now))
    finally:
        conn.close()


def cleanup_completed_tasks(retention_days=30):
    """Remove old resolved task history while preserving retries and extract payloads."""
    cutoff = (datetime.now().timestamp() - retention_days * 86400)
    cutoff_text = datetime.fromtimestamp(cutoff).isoformat()
    conn = get_db()
    rows = conn.execute("""SELECT task_id FROM download_tasks
                           WHERE status IN ('completed', 'cancelled', 'failed', 'needs_attention')
                             AND finished_at < ?""",
                        (cutoff_text,)).fetchall()
    task_ids = [row[0] for row in rows]
    for task_id in task_ids:
        unresolved = conn.execute("SELECT 1 FROM pending_works WHERE last_task_id=? AND status NOT IN ('completed','manual_confirmed') LIMIT 1", (task_id,)).fetchone()
        awaiting_payload = conn.execute("SELECT 1 FROM task_payloads WHERE task_id=? LIMIT 1", (task_id,)).fetchone()
        if unresolved or awaiting_payload:
            continue
        conn.execute("DELETE FROM task_authors WHERE task_id=?", (task_id,))
        conn.execute("DELETE FROM task_events WHERE task_id=?", (task_id,))
        conn.execute("DELETE FROM task_payloads WHERE task_id=?", (task_id,))
        conn.execute("DELETE FROM download_tasks WHERE task_id=?", (task_id,))
    conn.commit()
    conn.close()


def finish_download_task(task_id, status, summary=""):
    if not task_id:
        return
    conn = get_db()
    conn.execute("UPDATE download_tasks SET status=?, finished_at=?, summary=? WHERE task_id=?",
                 (status, datetime.now().isoformat(), summary[:4000], task_id))
    conn.commit()
    conn.close()
    record_task_event(task_id,status,message=summary or status)


def save_task_author_result(task_id, author_id, status, baseline_time=0,
                            discovered_count=0, completed_count=0, error=""):
    if not task_id or not author_id:
        return
    now = datetime.now().isoformat()
    rate = completed_count / discovered_count if discovered_count else 0
    conn = get_db()
    conn.execute("""INSERT INTO task_authors
                    (task_id, author_id, status, baseline_time, discovered_count,
                     completed_count, completion_rate, error, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(task_id, author_id) DO UPDATE SET
                      status=excluded.status, baseline_time=excluded.baseline_time,
                      discovered_count=excluded.discovered_count,
                      completed_count=excluded.completed_count,
                      completion_rate=excluded.completion_rate,
                      error=excluded.error, updated_at=excluded.updated_at""",
                 (task_id, author_id, status, baseline_time, discovered_count,
                  completed_count, rate, error[:1000], now))
    conn.commit()
    conn.close()


def save_task_payload(task_id, user_data):
    if not task_id or not user_data:
        return
    author_id = (user_data.get("unique_id") or user_data.get("short_id")
                 or user_data.get("original_id") or "unknown")
    conn = get_db()
    conn.execute("""INSERT OR REPLACE INTO task_payloads(task_id, author_id, payload_json, created_at)
                    VALUES (?, ?, ?, ?)""",
                 (task_id, author_id, json.dumps(user_data, ensure_ascii=False), datetime.now().isoformat()))
    conn.commit()
    conn.close()


def load_task_payload(task_id):
    conn = get_db()
    rows = conn.execute("SELECT payload_json FROM task_payloads WHERE task_id=? ORDER BY rowid",
                        (task_id,)).fetchall()
    conn.close()
    return [json.loads(row[0]) for row in rows]


def get_latest_extract_task():
    conn = get_db()
    row = conn.execute("""SELECT task_id FROM download_tasks
                          WHERE status='awaiting_download'
                          ORDER BY started_at DESC LIMIT 1""").fetchone()
    conn.close()
    return row[0] if row else ""


def record_author(author_id, nickname="", sec_uid="", aweme_count=0):
    """记录博主（不存在则插入，存在则补全昵称/sec_uid）"""
    if not author_id:
        return
    conn = get_db()
    c = conn.cursor()
    now = datetime.now().isoformat()
    c.execute("""INSERT OR IGNORE INTO authors
                 (author_id, nickname, sec_uid, aweme_count, first_seen, created_at)
                 VALUES (?,?,?,?,?,?)""",
              (author_id, nickname, sec_uid, aweme_count, now, now))
    if nickname:
        c.execute("UPDATE authors SET nickname=? WHERE author_id=? AND (nickname IS NULL OR nickname='')",
                  (nickname, author_id))
    if sec_uid:
        c.execute("UPDATE authors SET sec_uid=? WHERE author_id=? AND (sec_uid IS NULL OR sec_uid='')",
                  (sec_uid, author_id))
    if aweme_count:
        c.execute("UPDATE authors SET aweme_count=? WHERE author_id=?", (aweme_count, author_id))
    conn.commit()
    conn.close()


def get_last_checked(author_id):
    """获取博主最后检查时间（Unix 秒时间戳，无记录返回 0）"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT last_checked FROM authors WHERE author_id=?", (author_id,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else 0


def get_downloaded_work_ids(author_id):
    """获取博主已成功下载的作品 ID 集合"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT aweme_id FROM works WHERE author_id=?", (author_id,))
    ids = {r[0] for r in c.fetchall()}
    conn.close()
    return ids


def get_author_folder(author_id):
    """获取博主已有的文件夹路径（数据库记录，且目录真实存在），无则返回空"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT folder_path FROM authors WHERE author_id=?", (author_id,))
    row = c.fetchone()
    conn.close()
    if row and row[0] and os.path.isdir(row[0]):
        return row[0]
    return ""


def set_author_folder(author_id, folder_path, overwrite=False):
    """Record the current folder used for this author's downloads."""
    if not author_id or not folder_path:
        return
    conn = get_db()
    c = conn.cursor()
    if overwrite:
        c.execute("UPDATE authors SET folder_path = ? WHERE author_id = ?", (folder_path, author_id))
    else:
        c.execute("UPDATE authors SET folder_path = ? WHERE author_id = ? AND (folder_path IS NULL OR folder_path = '')",
                  (folder_path, author_id))
    conn.commit()
    conn.close()


def count_media_files(folder_path):
    """统计文件夹里的图片/视频文件数，返回 (photo_count, video_count)"""
    try:
        photo_count = 0
        video_count = 0
        with os.scandir(folder_path) as it:
            for entry in it:
                try:
                    if not entry.is_file():
                        continue
                except OSError:
                    continue
                name = entry.name.lower()
                if name.endswith(('.jpg', '.jpeg', '.png', '.webp')):
                    photo_count += 1
                elif name.endswith(('.mp4', '.mov', '.avi')):
                    video_count += 1
        return photo_count, video_count
    except OSError:
        return 0, 0


def record_works_from_download(download_items):
    """只登记媒体项完整的作品，并将不完整作品写入跨任务待续传队列。"""
    if not download_items:
        return 0
    conn = get_db()
    c = conn.cursor()
    now = datetime.now().isoformat()
    now_ts = int(time.time())  # 最后检查时间 = 本次下载时间（Unix 秒），语义=检查时间
    recorded = 0
    authors = {item["author_id"] for item in download_items if item.get("author_id")}
    folders = {}
    grouped = {}
    for item in download_items:
        key = (item.get("author_id", ""), item.get("aweme_id", ""))
        if not all(key):
            continue
        grouped.setdefault(key, []).append(item)
        folders[key[0]] = os.path.dirname(item["filepath"])

    for (author_id, aweme_id), items in grouped.items():
        expected_count = max(item.get("expected_media_count", len(items)) for item in items)
        completed_items = [item for item in items
                           if os.path.isfile(item["filepath"]) and os.path.getsize(item["filepath"]) > 0]
        complete = expected_count > 0 and len(completed_items) == expected_count
        if complete:
            primary_path = completed_items[0]["filepath"]
            c.execute("""INSERT OR REPLACE INTO works
                         (aweme_id, author_id, aweme_type, create_time, downloaded_at, file_path,expected_media_count)
                         VALUES (?,?,?,?,?,?,?)""",
                      (aweme_id, author_id, items[0].get("aweme_type", 0),
                       items[0].get("create_time", 0), now, primary_path,expected_count))
            c.execute("DELETE FROM work_media WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
            for media_index, item in enumerate(items):
                stat = os.stat(item["filepath"])
                c.execute("""INSERT INTO work_media
                              (author_id,aweme_id,media_index,media_type,file_path,status,file_size,
                               modified_at,last_verified_at,source)
                              VALUES(?,?,?,?,?,'downloaded',?,?,?,'download')""",
                          (author_id, aweme_id, item.get("media_index", media_index),
                           item.get("type", "media"), os.path.realpath(item["filepath"]),
                           stat.st_size, stat.st_mtime, now))
            c.execute("DELETE FROM pending_media WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
            c.execute("DELETE FROM pending_works WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
            recorded += 1
            continue

        task_id = items[0].get("task_id") or "legacy"
        c.execute("""INSERT INTO pending_works
                     (author_id, aweme_id, aweme_type, create_time, first_task_id, last_task_id,
                      status, attempts, last_error, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, 'retry', 1, ?, ?)
                     ON CONFLICT(author_id, aweme_id) DO UPDATE SET
                       last_task_id=excluded.last_task_id, status='retry',
                       attempts=pending_works.attempts+1,
                       last_error=excluded.last_error, updated_at=excluded.updated_at""",
                  (author_id, aweme_id, items[0].get("aweme_type", 0),
                   items[0].get("create_time", 0), task_id, task_id,
                   "媒体项未全部下载", now))
        for item in items:
            media_index = item.get("media_index", 0)
            exists = os.path.isfile(item["filepath"]) and os.path.getsize(item["filepath"]) > 0
            if exists:
                stat = os.stat(item["filepath"])
                file_size, modified_at = stat.st_size, stat.st_mtime
            else:
                file_size, modified_at = 0, None
            c.execute("""INSERT INTO work_media
                          (author_id,aweme_id,media_index,media_type,file_path,status,file_size,
                           modified_at,last_verified_at,source)
                          VALUES(?,?,?,?,?,?,?,?,?,'download')
                          ON CONFLICT(author_id,aweme_id,media_index) DO UPDATE SET
                            media_type=excluded.media_type,file_path=excluded.file_path,
                            status=excluded.status,file_size=excluded.file_size,
                            modified_at=excluded.modified_at,last_verified_at=excluded.last_verified_at""",
                      (author_id, aweme_id, media_index, item.get("type", "media"),
                       os.path.realpath(item["filepath"]), "downloaded" if exists else "missing",
                       file_size, modified_at, now))
            c.execute("""INSERT INTO pending_media
                         (author_id, aweme_id, media_index, media_type, target_path, status,
                          attempts, last_error, updated_at)
                         VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)
                         ON CONFLICT(author_id, aweme_id, media_index) DO UPDATE SET
                           target_path=excluded.target_path, status=excluded.status,
                           attempts=pending_media.attempts+1,
                           last_error=excluded.last_error, updated_at=excluded.updated_at""",
                      (author_id, aweme_id, media_index, item.get("type", "media"), item["filepath"],
                       "downloaded" if exists else "failed", "" if exists else "下载失败或文件缺失", now))
    # 更新每个博主的统计字段
    for author_id in authors:
        c.execute("UPDATE authors SET downloaded_count = (SELECT COUNT(*) FROM works WHERE author_id=?) WHERE author_id=?",
                  (author_id, author_id))
        # 检查进度可以前进，失败作品由 pending_works 独立保留。
        c.execute("UPDATE authors SET last_checked = MAX(last_checked, ?) WHERE author_id=?",
                  (now_ts, author_id))
        # 更新图片/视频数量（统计文件夹里的文件）
        folder = folders.get(author_id, "")
        if folder and os.path.isdir(folder):
            photo_count, video_count = count_media_files(folder)
            c.execute("UPDATE authors SET photo_count = ?, video_count = ? WHERE author_id = ?",
                      (photo_count, video_count, author_id))
    conn.commit()
    conn.close()
    return recorded


def scan_and_import(base_dir):
    """递归扫描 base_dir 下已下载的博主文件夹，入库。

    博主文件夹 = 目录名含空格（"名字 id" 格式）。
    无空格的目录（如 5.2-2、7月、__pycache__）是分类/缓存文件夹，跳过但继续递归其内部。
    """
    if not os.path.isdir(base_dir):
        print(f"❌ 目录不存在: {base_dir}")
        return 0

    conn = get_db()
    c = conn.cursor()

    # 清理之前误入库的「无名字」记录（分类文件夹/纯ID残留）
    c.execute("DELETE FROM works WHERE author_id IN (SELECT author_id FROM authors WHERE nickname IS NULL OR nickname = '')")
    c.execute("DELETE FROM authors WHERE nickname IS NULL OR nickname = ''")
    conn.commit()

    imported = 0

    for root, dirs, files in os.walk(base_dir):
        # 跳过缓存目录，不递归进入
        dirs[:] = [d for d in dirs if d != '__pycache__']
        for folder_name in dirs:
            # 只有「名字 id」格式（含空格）才是博主文件夹
            if ' ' not in folder_name:
                continue
            folder_path = os.path.join(root, folder_name)
            parts = folder_name.rsplit(' ', 1)
            nickname, author_id = parts[0].strip(), parts[1].strip()
            if not author_id:
                continue

            # 文件夹创建时间
            try:
                ctime = os.path.getctime(folder_path)
            except OSError:
                ctime = time.time()
            first_seen = datetime.fromtimestamp(ctime).isoformat()
            last_checked = int(ctime)

            # 统计图片/视频文件数
            photo_count, video_count = count_media_files(folder_path)

            c.execute("""INSERT INTO authors
                         (author_id, nickname, sec_uid, aweme_count, last_checked,
                          downloaded_count, photo_count, video_count, first_seen, folder_path, created_at)
                         VALUES (?,?,?,?,?,?,?,?,?,?,?)
                         ON CONFLICT(author_id) DO UPDATE SET
                           photo_count = excluded.photo_count,
                           video_count = excluded.video_count,
                           downloaded_count = excluded.downloaded_count""",
                      (author_id, nickname, '', 0, last_checked,
                       photo_count + video_count, photo_count, video_count, first_seen, folder_path, first_seen))
            imported += 1

    conn.commit()
    conn.close()
    print(f"\n📊 扫描入库完成: 处理 {imported} 个博主")
    return imported


def get_config(key, default=None):
    """读取系统配置"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT value FROM system_config WHERE key=?", (key,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else default


def set_config(key, value):
    """写入系统配置"""
    conn = get_db()
    c = conn.cursor()
    c.execute("INSERT OR REPLACE INTO system_config (key, value, updated_at) VALUES (?,?,?)",
              (key, str(value), datetime.now().isoformat()))
    conn.commit()
    conn.close()


def is_recently_checked(sec_uid, days, author_id=""):
    """判断博主是否在最近 days 天内检查/下载过。

    先按 sec_uid 匹配，匹配不到再按 author_id（抖音号）匹配。
    """
    if days <= 0:
        return False
    conn = get_db()
    c = conn.cursor()
    if sec_uid:
        c.execute("SELECT last_checked FROM authors WHERE sec_uid=?", (sec_uid,))
        row = c.fetchone()
        if row and row[0]:
            conn.close()
            return (time.time() - row[0]) < days * 86400
    if author_id:
        c.execute("SELECT last_checked FROM authors WHERE author_id=?", (author_id,))
        row = c.fetchone()
        if row and row[0]:
            conn.close()
            return (time.time() - row[0]) < days * 86400
    conn.close()
    return False


def is_port_open(port, host="127.0.0.1"):
    """检测端口是否可连"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(1)
    try:
        s.connect((host, port))
        return True
    except Exception:
        return False
    finally:
        s.close()


def _find_available_port(start=9222, end=9300):
    """找一个可用端口"""
    for port in range(start, end):
        if not is_port_open(port):
            return port
    return start


def kill_chrome_on_port(port):
    """杀掉占用指定调试端口的 Chrome 主进程（只杀带 --remote-debugging-port 的）"""
    try:
        subprocess.run(
            ['powershell', '-NoProfile', '-Command',
             f"Get-CimInstance Win32_Process -Filter \"Name='chrome.exe'\" | "
             f"Where-Object {{ $_.CommandLine -match 'remote-debugging-port={port}' -and "
             f"$_.CommandLine -notmatch '--type=' }} | "
             f"ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force }}"],
            capture_output=True, timeout=10
        )
    except Exception as e:
        print(f"⚠️ 杀进程失败: {e}")


def connect_chrome_cdp(p, cdp_port, headless=False):
    """连接 Chrome：CDP 模式优先（连接已有 Chrome，复用登录态）。

    - cdp_port=0：走 launch 模式（旧行为，启动新浏览器）
    - cdp_port>0 且端口开着：连接已有 Chrome
    - cdp_port>0 且端口没开：自动启动一个带调试端口的有头 Chrome
    返回 (browser, context, actual_port)
    """
    if not cdp_port:
        browser = p.chromium.launch(headless=headless)
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/147.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1280, "height": 800},
        )
        return browser, context, 0

    # 端口开着 → 连接已有 Chrome
    if is_port_open(cdp_port):
        print(f"🔗 连接已有 Chrome (端口 {cdp_port})...")
        try:
            browser = p.chromium.connect_over_cdp(f"http://127.0.0.1:{cdp_port}", timeout=8000)
            context = browser.contexts[0] if browser.contexts else browser.new_context()
            return browser, context, cdp_port
        except Exception:
            print(f"⚠️ 端口 {cdp_port} 被占用，杀掉旧进程后重启...")
            kill_chrome_on_port(cdp_port)

    # 启动新 Chrome（有头，带调试端口）
    new_port = _find_available_port(cdp_port)
    user_data = CHROME_DEBUG_USER_DATA
    os.makedirs(user_data, exist_ok=True)
    try:
        chrome_command = [CHROME_PATH, f"--remote-debugging-port={new_port}",
                          f"--user-data-dir={user_data}"]
        if os.name == "nt":
            subprocess.Popen(chrome_command, creationflags=0x00000008)
        else:
            subprocess.Popen(chrome_command)
    except Exception as e:
        raise Exception(f"启动 Chrome 失败: {e}")
    print(f"🔧 已启动 Chrome (端口 {new_port}, 数据目录 {user_data})")
    print(f"   首次使用需登录抖音，登录后自动复用")
    for i in range(20):
        time.sleep(1)
        if is_port_open(new_port):
            time.sleep(2)
            break
    else:
        raise Exception(f"Chrome 端口 {new_port} 启动超时")
    browser = p.chromium.connect_over_cdp(f"http://127.0.0.1:{new_port}", timeout=15000)
    context = browser.contexts[0] if browser.contexts else browser.new_context()
    return browser, context, new_port


def mark_need_confirm(author_id, works_count):
    """标记博主为待人工确认（作品数超阈值）"""
    if not author_id:
        return
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET need_confirm = 1, pending_work_count = ? WHERE author_id = ?",
              (works_count, author_id))
    conn.commit()
    conn.close()


def clear_need_confirm(author_id):
    """清除待确认标记"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET need_confirm = 0, pending_work_count = 0 WHERE author_id = ?", (author_id,))
    conn.commit()
    conn.close()


def get_author_threshold_state(identifier):
    """按 author_id、sec_uid 或抖音号寻找阈值状态。"""
    if not identifier:
        return None
    conn = get_db()
    row = conn.execute("""SELECT author_id, sec_uid, need_confirm, threshold_exempt, pending_work_count
                          FROM authors
                          WHERE author_id=? OR sec_uid=?
                          LIMIT 1""",
                       (str(identifier), str(identifier))).fetchone()
    conn.close()
    return dict(row) if row else None


def get_pending_authors():
    """获取所有待人工确认的博主"""
    conn = get_db()
    c = conn.cursor()
    c.execute("""SELECT author_id, nickname, pending_work_count AS aweme_count, last_checked, first_seen
                 FROM authors WHERE need_confirm = 1 ORDER BY aweme_count DESC""")
    rows = c.fetchall()
    conn.close()
    return rows


def sanitize_filename(name, max_length=80):
    name = re.sub(r'[<>:"/\\|?*\n\r\t]', '', name)
    name = re.sub(r'#\S*', '', name)
    name = name.strip(". ")
    return name[:max_length].strip() if len(name) > max_length else (name or "untitled")


def sanitize_dirname(name):
    name = re.sub(r'[<>:"/\\|?*\n\r\t]', '', name)
    name = name.strip(". ")
    return name if name else "unknown"


def check_login_status(page):
    result = page.evaluate("""() => {
        const html = document.body.innerHTML;
        const body = document.body.innerText;
        const loginBtn = document.querySelector('[class*="login-btn"], [class*="loginBtn"], [class*="LoginBtn"]');
        const loginGuide = document.querySelector('[class*="login-guide"], [class*="loginGuide"]');
        const hasLoginModal = html.includes('login-modal') || html.includes('loginModal');
        const hasLoginText = body.includes('登录') && (
            body.includes('请先登录') ||
            body.includes('立即登录') ||
            body.includes('扫码登录') ||
            body.includes('密码登录')
        );
        const hasAvatar = !!document.querySelector('[class*="avatar"][class*="user"], [class*="user-avatar"], img[src*="aweme-avatar"]');
        const needLogin = !!loginBtn || !!loginGuide || hasLoginModal || hasLoginText;
        return { needLogin, hasAvatar, hasLoginText: !!hasLoginText, hasLoginBtn: !!loginBtn };
    }""")
    return result.get("needLogin", True)


def wait_for_login(page, max_wait=300):
    print(f"\n{'!'*60}")
    print(f"🔐 请在弹出的浏览器窗口中手动登录抖音！")
    print(f"   如遇验证码，请手动完成验证")
    print(f"   登录成功后脚本将自动继续...")
    print(f"   最多等待 {max_wait} 秒")
    print(f"{'!'*60}")

    for i in range(max_wait):
        page.wait_for_timeout(1000)
        try:
            result = page.evaluate("""() => {
                const html = document.body.innerHTML;
                const body = document.body.innerText;
                const captchaEl = document.querySelector(
                    '[class*="captcha_popup"], [class*="captcha-container"], [class*="CaptchaPopup"],'
                    + ' [class*="verify-wrap"], [class*="VerifyWrap"], [class*="slider-verify"]'
                );
                const hasCaptcha = !!captchaEl;
                const loginBtn = document.querySelector('[class*="login-btn"], [class*="loginBtn"], [class*="LoginBtn"]');
                const loginGuide = document.querySelector('[class*="login-guide"], [class*="loginGuide"]');
                const hasLoginModal = html.includes('login-modal') || html.includes('loginModal');
                const hasLoginText = body.includes('登录') && (
                    body.includes('请先登录') ||
                    body.includes('立即登录') ||
                    body.includes('扫码登录') ||
                    body.includes('密码登录')
                );
                const needLogin = !!loginBtn || !!loginGuide || hasLoginModal || hasLoginText;
                const hasAvatar = !!document.querySelector('[class*="avatar"][class*="user"], [class*="user-avatar"], img[src*="aweme-avatar"]');
                return { needLogin, hasAvatar, hasCaptcha };
            }""")
            if result.get("hasCaptcha"):
                if i % 10 == 0:
                    print(f"   🔑 检测到验证码，请手动完成验证...")
                continue
            if not result.get("needLogin", True) and result.get("hasAvatar"):
                print(f"\n✅ 登录成功！继续执行...")
                return True
        except Exception:
            pass
        if i % 10 == 0 and i > 0:
            print(f"   ⏳ 仍在等待登录... ({i}/{max_wait}s)")

    print(f"\n❌ 等待登录超时({max_wait}秒)，退出")
    return False


def ensure_logged_in(page):
    print(f"🌐 访问抖音首页，等待登录...")
    try:
        page.goto("https://www.douyin.com/", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(5000)
    except Exception as e:
        print(f"⚠️ 首页加载超时，尝试继续: {e}")

    if not wait_for_login(page):
        print(f"❌ 未登录，无法继续")
        return False

    page.wait_for_timeout(4000)
    return True


def resolve_user_id(page, user_id):
    if user_id.startswith("MS4wLj"):
        print(f"    🔗 检测到secUid格式，直接使用")
        return user_id

    print(f"    🔍 通过搜索解析用户ID: {user_id}")
    search_url = f"https://www.douyin.com/search/{user_id}?type=user"
    try:
        page.goto(search_url, wait_until="domcontentloaded", timeout=50000)
        page.wait_for_timeout(10000)
    except Exception as e:
        print(f"    ❌ 搜索页面加载失败: {e}")
        return None

    for retry in range(3):
        try:
            captcha_result = page.evaluate("""() => {
                const captchaEl = document.querySelector(
                    '[class*="captcha_popup"], [class*="captcha-container"], [class*="CaptchaPopup"],'
                    + ' [class*="verify-wrap"], [class*="VerifyWrap"], [class*="slider-verify"]'
                );
                return !!captchaEl;
            }""")
            if captcha_result:
                print(f"    🔑 检测到验证码，请手动完成验证...")
                for wait_i in range(60):
                    page.wait_for_timeout(2000)
                    try:
                        done = page.evaluate("""() => {
                            const captchaEl = document.querySelector(
                                '[class*="captcha_popup"], [class*="captcha-container"], [class*="CaptchaPopup"],'
                                + ' [class*="verify-wrap"], [class*="VerifyWrap"], [class*="slider-verify"]'
                            );
                            return !captchaEl;
                        }""")
                        if done:
                            print(f"    ✅ 验证码已完成")
                            break
                    except Exception:
                        pass
                else:
                    print(f"    ⚠️ 验证码等待超时，尝试继续")

            result = page.evaluate("""(keyword) => {
                const cards = document.querySelectorAll('.search-result-card');
                for (const card of cards) {
                    const link = card.querySelector('a[href*="/user/"]');
                    if (!link) continue;
                    const href = link.getAttribute('href');
                    if (!href || href.includes('/user/self')) continue;
                    const text = card.innerText || '';
                    const match = href.match(/\\/user\\/([^/?]+)/);
                    if (match) {
                        return {
                            secUid: match[1],
                            text: text.substring(0, 100)
                        };
                    }
                }
                const allLinks = document.querySelectorAll('a[href*="/user/"]');
                for (const link of allLinks) {
                    const href = link.getAttribute('href');
                    if (!href || href.includes('/user/self')) continue;
                    const match = href.match(/\\/user\\/([^/?]+)/);
                    if (match && match[1].startsWith('MS4wLj')) {
                        return {
                            secUid: match[1],
                            text: link.innerText?.substring(0, 50) || ''
                        };
                    }
                }
                return null;
            }""", user_id)

            if result and result.get("secUid"):
                sec_uid = result["secUid"]
                print(f"    🔗 用户ID {user_id} → secUid: {sec_uid[:30]}...")
                if result.get("text"):
                    print(f"    📝 匹配: {result['text'][:60]}")
                return sec_uid

            if retry < 2:
                print(f"    ⏳ 未找到搜索结果，等待重试... ({retry+1}/3)")
                page.wait_for_timeout(8000)
        except Exception as e:
            print(f"    ⚠️ 搜索解析异常: {e}")
            if retry < 2:
                page.wait_for_timeout(8000)

    print(f"    ❌ 无法解析用户ID: {user_id}")
    return None


def extract_works_from_page(page):
    result = page.evaluate("""() => {
        const videoLinks = document.querySelectorAll('a[href*="/video/"], a[href*="/note/"]');
        if (videoLinks.length === 0) return { error: 'No video links found' };

        const fiberKey = Object.keys(videoLinks[0]).find(k => k.startsWith('__reactFiber'));
        if (!fiberKey) return { error: 'No React fiber found' };

        let fiber = videoLinks[0][fiberKey];
        let depth = 0;
        let defaultDataList = null;

        while (fiber && depth < 15) {
            if (fiber.memoizedProps && fiber.memoizedProps.defaultDataList) {
                defaultDataList = fiber.memoizedProps.defaultDataList;
                break;
            }
            fiber = fiber.return;
            depth++;
        }

        let works = [];
        let hasMore = false;

        if (defaultDataList && defaultDataList.length > 0) {
            works = defaultDataList.map(item => {
                const work = {
                    awemeId: item.awemeId,
                    awemeType: item.awemeType,
                    mediaType: item.mediaType,
                    desc: item.desc || item.itemTitle || item.caption || '',
                    createTime: item.createTime,
                    isAds: item.isAds,
                    isTop: item.isTop || item.top || false,
                    authorInfo: {
                        uid: item.authorInfo?.uid || '',
                        secUid: item.authorInfo?.secUid || '',
                        nickname: item.authorInfo?.nickname || ''
                    }
                };

                if (item.video && item.video.playAddr && item.video.playAddr.length > 0) {
                    work.video = {
                        width: item.video.width,
                        height: item.video.height,
                        duration: item.video.duration,
                        ratio: item.video.ratio,
                        playAddr: item.video.playAddr.map(a => a.src).filter(s => s),
                        cover: item.video.cover?.urlList?.[0] || '',
                        originCover: item.video.originCover?.urlList?.[0] || ''
                    };
                }

                if (item.images && item.images.length > 0) {
                    work.images = item.images.map((img, idx) => ({
                        index: idx,
                        width: img.width,
                        height: img.height,
                        uri: img.uri,
                        urlList: img.urlList || [],
                        downloadUrlList: img.downloadUrlList || []
                    }));
                }

                if (item.statistics) {
                    work.statistics = item.statistics;
                }

                return work;
            });
        } else {
            for (let i = 0; i < videoLinks.length; i++) {
                const link = videoLinks[i];
                const fk = Object.keys(link).find(k => k.startsWith('__reactFiber'));
                if (!fk) continue;

                let f = link[fk];
                let d = 0;
                let awemeInfo = null;

                while (f && d < 5) {
                    const p = f.memoizedProps || {};
                    if (p.awemeInfo) {
                        awemeInfo = p.awemeInfo;
                        break;
                    }
                    f = f.return;
                    d++;
                }

                if (awemeInfo) {
                    const work = {
                        awemeId: awemeInfo.awemeId,
                        awemeType: awemeInfo.awemeType,
                        mediaType: awemeInfo.mediaType,
                        desc: awemeInfo.desc || awemeInfo.itemTitle || awemeInfo.caption || '',
                        createTime: awemeInfo.createTime,
                        isAds: awemeInfo.isAds,
                        isTop: awemeInfo.isTop || awemeInfo.top || false,
                        authorInfo: {
                            uid: awemeInfo.authorInfo?.uid || '',
                            secUid: awemeInfo.authorInfo?.secUid || '',
                            nickname: awemeInfo.authorInfo?.nickname || ''
                        }
                    };

                    if (awemeInfo.video && awemeInfo.video.playAddr && awemeInfo.video.playAddr.length > 0) {
                        work.video = {
                            width: awemeInfo.video.width,
                            height: awemeInfo.video.height,
                            duration: awemeInfo.video.duration,
                            ratio: awemeInfo.video.ratio,
                            playAddr: awemeInfo.video.playAddr.map(a => a.src).filter(s => s),
                            cover: awemeInfo.video.cover?.urlList?.[0] || '',
                            originCover: awemeInfo.video.originCover?.urlList?.[0] || ''
                        };
                    }

                    if (awemeInfo.images && awemeInfo.images.length > 0) {
                        work.images = awemeInfo.images.map((img, idx) => ({
                            index: idx,
                            width: img.width,
                            height: img.height,
                            uri: img.uri,
                            urlList: img.urlList || [],
                            downloadUrlList: img.downloadUrlList || []
                        }));
                    }

                    if (awemeInfo.stats) {
                        work.statistics = awemeInfo.stats;
                    }

                    works.push(work);
                }
            }
        }

        fiber = videoLinks[0][fiberKey];
        depth = 0;
        while (fiber && depth < 15) {
            if (fiber.memoizedProps && typeof fiber.memoizedProps.defaultHasMoreFlag !== 'undefined') {
                hasMore = fiber.memoizedProps.defaultHasMoreFlag;
                break;
            }
            fiber = fiber.return;
            depth++;
        }

        return { works: works, hasMore: hasMore, totalCount: works.length };
    }""")

    return result


def extract_user_info_from_page(page):
    result = page.evaluate("""() => {
        const videoLinks = document.querySelectorAll('a[href*="/video/"], a[href*="/note/"]');
        if (videoLinks.length === 0) return null;

        const fiberKey = Object.keys(videoLinks[0]).find(k => k.startsWith('__reactFiber'));
        if (!fiberKey) return null;

        let fiber = videoLinks[0][fiberKey];
        let depth = 0;

        while (fiber && depth < 35) {
            if (fiber.memoizedProps && fiber.memoizedProps.userInfo) {
                const info = fiber.memoizedProps.userInfo;
                if (info.uid && info.nickname) {
                    return {
                        uid: info.uid,
                        secUid: info.secUid,
                        nickname: info.nickname,
                        awemeCount: info.awemeCount,
                        followerCount: info.followerCount,
                        followingCount: info.followingCount,
                        uniqueId: info.uniqueId,
                        shortId: info.shortId,
                        desc: info.desc || info.signature || ''
                    };
                }
            }
            fiber = fiber.return;
            depth++;
        }
        return null;
    }""")
    return result


def extract_user_info_from_dom(page):
    result = page.evaluate(r"""() => {
        let nickname = '';
        let douyinId = '';

        const h1 = document.querySelector('h1');
        if (h1) nickname = h1.innerText.trim();

        const idSpan = document.querySelector('span[class*="OcCvtZ"]');
        if (idSpan) {
            const text = idSpan.innerText || '';
            const match = text.match(/抖音号[：:]\s*(.+)/);
            if (match) douyinId = match[1].trim();
        }

        if (!douyinId) {
            const allSpans = document.querySelectorAll('span');
            for (const span of allSpans) {
                const text = span.innerText || '';
                const match = text.match(/抖音号[：:]\s*(.+)/);
                if (match && match[1].trim()) {
                    douyinId = match[1].trim();
                    break;
                }
            }
        }

        return { nickname, douyinId };
    }""")
    return result


def wait_for_captcha(page, max_wait=120):
    print(f"    🔑 检测到验证码，请手动完成验证...")
    for wait_i in range(max_wait // 2):
        page.wait_for_timeout(2000)
        try:
            done = page.evaluate("""() => {
                const captchaEl = document.querySelector(
                    '[class*="captcha_popup"], [class*="captcha-container"], [class*="CaptchaPopup"],'
                    + ' [class*="verify-wrap"], [class*="VerifyWrap"], [class*="slider-verify"]'
                );
                return !captchaEl;
            }""")
            if done:
                print(f"    ✅ 验证码已完成")
                return True
        except Exception:
            pass
        if wait_i % 5 == 4:
            print(f"    ⏳ 等待验证码完成... ({(wait_i+1)*2}/{max_wait}s)")
    return False


def check_captcha(page):
    try:
        return page.evaluate("""() => {
            const captchaEl = document.querySelector(
                '[class*="captcha_popup"], [class*="captcha-container"], [class*="CaptchaPopup"],'
                + ' [class*="verify-wrap"], [class*="VerifyWrap"], [class*="slider-verify"]'
            );
            return !!captchaEl;
        }""")
    except Exception:
        return False


def get_top_aweme_ids(page):
    """从 DOM 提取置顶作品的 awemeId 集合（作品卡片内有"置顶"文字标签）。"""
    try:
        result = page.evaluate(r"""() => {
            const links = document.querySelectorAll('a[href*="/video/"], a[href*="/note/"]');
            const ids = [];
            links.forEach(a => {
                if (/置顶/.test(a.textContent || '')) {
                    const m = (a.getAttribute('href') || '').match(/\/(?:video|note)\/(\d+)/);
                    if (m) ids.push(m[1]);
                }
            });
            return ids;
        }""")
        return set(result or [])
    except Exception:
        return set()


def scroll_and_collect(page, max_rounds=10, since=0, target_ids=None):
    """滚动收集作品，倒序区遇到 createTime <= since 时提前停止。

    - 置顶作品通过 DOM 的"置顶"标签动态识别，不参与时间门槛。
    - 其余作品按时间倒序，遇到早于 since 即停止（后面更旧，无需继续）。
    """
    all_works = []
    seen_ids = set()
    target_ids = {str(item) for item in (target_ids or ())}
    no_new_rounds = 0
    stopped = False
    top_ids = get_top_aweme_ids(page)

    def absorb(result):
        nonlocal stopped
        for work in result.get("works", []):
            if work["awemeId"] in seen_ids:
                continue
            seen_ids.add(work["awemeId"])
            # 置顶作品不参与时间门槛；其余按倒序，遇到早于 since 即停
            if since and work["awemeId"] not in top_ids and work.get("createTime", 0) <= since:
                stopped = True
                print(f"    ⏹️ 遇到早于门槛 {since} 的作品，停止滚动 (已收集{len(all_works)}个)")
                return
            all_works.append(work)

    if check_captcha(page):
        print(f"    🔑 检测到验证码，请手动完成验证...")
        if not wait_for_captcha(page):
            print(f"    ⚠️ 验证码等待超时")

    result = extract_works_from_page(page)
    if result.get("error"):
        print(f"    ❌ 提取失败: {result['error']}")
        raise ValueError(result["error"])

    absorb(result)
    print(f"    📊 初始提取: {len(all_works)} 个作品")

    if stopped or not result.get("hasMore") or (target_ids and target_ids.issubset(seen_ids)):
        return all_works

    for round_num in range(1, max_rounds + 1):
        try:
            page.evaluate("""() => {
                const c = document.querySelector('.route-scroll-container');
                if (c) c.scrollTop = c.scrollHeight;
                else window.scrollTo(0, document.body.scrollHeight);
            }""")
            page.wait_for_timeout(8000)
        except Exception as exc:
            if page.is_closed() or "closed" in str(exc).lower():
                print("    ⚠️ 主页标签提前关闭，保留已经提取的作品")
                break
            raise

        if check_captcha(page):
            print(f"    🔑 检测到验证码，请手动完成验证...")
            if not wait_for_captcha(page):
                print(f"    ⚠️ 验证码等待超时")

        result = extract_works_from_page(page)
        prev_count = len(all_works)
        absorb(result)
        new_count = len(all_works) - prev_count
        print(f"    📊 第{round_num}轮滚动: +{new_count} 个, 共 {len(all_works)} 个")

        if stopped or not result.get("hasMore") or (target_ids and target_ids.issubset(seen_ids)):
            if not result.get("hasMore"):
                print(f"    📊 没有更多作品了")
            break

        if new_count == 0:
            no_new_rounds += 1
            if no_new_rounds >= 3:
                print(f"    📊 连续{no_new_rounds}轮无新作品，停止滚动")
                break
            try:
                page.wait_for_timeout(4000)
            except Exception as exc:
                if page.is_closed() or "closed" in str(exc).lower():
                    print("    ⚠️ 主页标签提前关闭，保留已经提取的作品")
                    break
                raise
        else:
            no_new_rounds = 0

    return all_works


def extract_liked_works_from_page(page):
    result = page.evaluate("""() => {
        const links = document.querySelectorAll('a[href*="/video/"], a[href*="/note/"]');
        if (links.length === 0) return { error: 'No links found', works: [], hasMore: false };

        const works = [];
        for (let i = 0; i < links.length; i++) {
            const link = links[i];
            const fiberKey = Object.keys(link).find(k => k.startsWith('__reactFiber'));
            if (!fiberKey) continue;

            let fiber = link[fiberKey];
            let depth = 0;
            let awemeInfo = null;

            while (fiber && depth < 5) {
                const props = fiber.memoizedProps || {};
                if (props.awemeInfo) {
                    awemeInfo = props.awemeInfo;
                    break;
                }
                fiber = fiber.return;
                depth++;
            }

            if (awemeInfo) {
                works.push({
                    awemeId: awemeInfo.awemeId,
                    awemeType: awemeInfo.awemeType,
                    desc: awemeInfo.desc || '',
                    authorInfo: {
                        uid: awemeInfo.authorInfo?.uid || '',
                        secUid: awemeInfo.authorInfo?.secUid || '',
                        nickname: awemeInfo.authorInfo?.nickname || '',
                        uniqueId: awemeInfo.authorInfo?.uniqueId || '',
                        shortId: awemeInfo.authorInfo?.shortId || ''
                    }
                });
            }
        }

        let hasMore = false;
        const firstLink = links[0];
        const fk = Object.keys(firstLink).find(k => k.startsWith('__reactFiber'));
        if (fk) {
            let f = firstLink[fk];
            let d = 0;
            while (f && d < 15) {
                const p = f.memoizedProps || {};
                if (typeof p.defaultHasMoreFlag !== 'undefined') {
                    hasMore = p.defaultHasMoreFlag;
                    break;
                }
                f = f.return;
                d++;
            }
        }

        return { works: works, hasMore: hasMore, totalCount: works.length };
    }""")
    return result


def scroll_and_collect_liked(page, target_count, max_rounds=30):
    all_works = []
    seen_ids = set()
    no_new_rounds = 0

    if check_captcha(page):
        print(f"    🔑 检测到验证码，请手动完成验证...")
        if not wait_for_captcha(page):
            print(f"    ⚠️ 验证码等待超时")

    page.wait_for_timeout(5000)
    result = extract_liked_works_from_page(page)
    if result.get("error"):
        print(f"    ❌ 提取失败: {result['error']}")
        return []

    for work in result.get("works", []):
        if work["awemeId"] not in seen_ids:
            all_works.append(work)
            seen_ids.add(work["awemeId"])

    print(f"    📊 初始提取: {len(all_works)} 个喜欢作品 (目标: {target_count})")

    if len(all_works) >= target_count or not result.get("hasMore"):
        return all_works

    for round_num in range(1, max_rounds + 1):
        page.evaluate("""() => {
            const c = document.querySelector('.route-scroll-container');
            if (c) c.scrollTop = c.scrollHeight;
            else window.scrollTo(0, document.body.scrollHeight);
        }""")
        page.wait_for_timeout(5000)

        if check_captcha(page):
            print(f"    🔑 检测到验证码，请手动完成验证...")
            if not wait_for_captcha(page):
                print(f"    ⚠️ 验证码等待超时")

        result = extract_liked_works_from_page(page)
        prev_count = len(all_works)

        for work in result.get("works", []):
            if work["awemeId"] not in seen_ids:
                all_works.append(work)
                seen_ids.add(work["awemeId"])

        new_count = len(all_works) - prev_count
        print(f"    📊 第{round_num}轮滚动: +{new_count} 个, 共 {len(all_works)} 个")

        if len(all_works) >= target_count:
            print(f"    ✅ 已收集 {len(all_works)} >= {target_count}")
            break

        if new_count == 0 and not result.get("hasMore"):
            print(f"    📊 没有更多喜欢作品了")
            break

        if new_count == 0:
            no_new_rounds += 1
            if no_new_rounds >= 3:
                print(f"    📊 连续{no_new_rounds}轮无新作品，停止滚动")
                break
            page.wait_for_timeout(2000)
        else:
            no_new_rounds = 0

    return all_works


def extract_liked_authors(page, start_idx, end_idx):
    print(f"\n{'='*60}")
    print(f"❤️ 从喜欢作品中提取作者 (第{start_idx}~第{end_idx}个)")
    print(f"{'='*60}")

    liked_url = "https://www.douyin.com/user/self?showTab=like"
    try:
        page.goto(liked_url, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(5000)
    except Exception as e:
        print(f"    ❌ 喜欢页面加载失败: {e}")
        return None

    if check_login_status(page):
        print(f"    ⚠️ 需要登录才能查看喜欢作品")
        if not wait_for_login(page):
            return None

    target_count = end_idx
    all_works = scroll_and_collect_liked(page, target_count)

    if not all_works:
        print(f"    ❌ 未能提取到任何喜欢作品")
        return None

    selected = all_works[start_idx - 1:end_idx]
    if not selected:
        return None
    print(f"\n    📋 选中第{start_idx}~第{min(end_idx, len(all_works))}个, 共{len(selected)}个作品")

    seen_sec_uids = set()
    unique_authors = []
    excluded = likes_exclusion_keys()
    pending_threshold_ids = get_pending_threshold_ids()
    for work in selected:
        author = work.get("authorInfo", {})
        sec_uid = author.get("secUid", "")
        if sec_uid and sec_uid not in seen_sec_uids:
            seen_sec_uids.add(sec_uid)
            if liked_author_is_excluded(author, excluded):
                print(f"    ⏭️ 已设为不再从喜欢列表提取：{author.get('nickname') or sec_uid}")
                continue
            if liked_author_is_waiting_for_confirmation(author, pending_threshold_ids):
                continue
            unique_authors.append({
                "secUid": sec_uid,
                "uid": author.get("uid", ""),
                "nickname": author.get("nickname", ""),
                "uniqueId": author.get("uniqueId", ""),
                "shortId": author.get("shortId", ""),
                "fromWork": work.get("awemeId", ""),
                "fromDesc": work.get("desc", "")[:40]
            })

    print(f"    👥 去重后: {len(unique_authors)} 个不同作者")
    for i, a in enumerate(unique_authors, 1):
        print(f"       {i}. {a['nickname']} (secUid: {a['secUid'][:25]}...)")

    return unique_authors if seen_sec_uids else None


def liked_author_is_excluded(author, excluded):
    return any(str(author.get(key) or "") in excluded for key in ("secUid", "uniqueId", "shortId"))


def get_pending_threshold_ids():
    conn = get_db()
    rows = conn.execute("SELECT author_id,sec_uid FROM authors WHERE need_confirm=1 AND threshold_exempt=0").fetchall()
    conn.close()
    return {value for row in rows for value in row if value}


def liked_author_is_waiting_for_confirmation(author, pending_ids):
    if pending_ids.isdisjoint(str(author.get(key) or "") for key in ("secUid", "uniqueId", "shortId")):
        return False
    print(f"    ⏭️ {author.get('nickname') or author.get('secUid')} 已在待确认列表，跳过")
    return True


def extract_liked_new_authors(page, target_count, skip_days):
    """从喜欢列表提取前 target_count 个「新的」（skip_days 天内没下载过）的博主。

    会持续滚动喜欢列表，跳过已下载的博主，直到凑够 target_count 个新博主或滚到底。
    """
    print(f"\n{'='*60}")
    print(f"❤️ 从喜欢列表提取前 {target_count} 个新博主 (跳过最近{skip_days}天已下载)")
    print(f"{'='*60}")

    liked_url = "https://www.douyin.com/user/self?showTab=like"
    try:
        page.goto(liked_url, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(5000)
    except Exception as e:
        print(f"    ❌ 喜欢页面加载失败: {e}")
        return None

    if check_login_status(page):
        print(f"    ⚠️ 需要登录才能查看喜欢作品")
        if not wait_for_login(page):
            return None

    new_authors = []
    seen_sec_uids = set()
    seen_aweme_ids = set()
    scanned = 0
    skipped = 0
    excluded_count = 0
    excluded = likes_exclusion_keys()
    pending_threshold_ids = get_pending_threshold_ids()
    no_new_rounds = 0

    page.wait_for_timeout(3000)
    result = extract_liked_works_from_page(page)

    while True:
        if result.get("error"):
            print(f"    ❌ 提取失败: {result['error']}")
            return new_authors or None

        new_works = 0
        for work in result.get("works", []):
            aweme_id = str(work.get("awemeId", ""))
            if not aweme_id or aweme_id in seen_aweme_ids:
                continue
            seen_aweme_ids.add(aweme_id)
            new_works += 1

            author = work.get("authorInfo", {})
            sec_uid = author.get("secUid", "")
            if not sec_uid or sec_uid in seen_sec_uids:
                continue
            seen_sec_uids.add(sec_uid)
            scanned += 1

            if liked_author_is_excluded(author, excluded):
                excluded_count += 1
                print(f"    ⏭️ 已设为不再从喜欢列表提取：{author.get('nickname') or sec_uid}")
                continue
            if liked_author_is_waiting_for_confirmation(author, pending_threshold_ids):
                skipped += 1
                continue

            if is_recently_checked(sec_uid, skip_days, author.get("uniqueId", "")):
                skipped += 1
                continue

            new_authors.append({
                "secUid": sec_uid,
                "uid": author.get("uid", ""),
                "nickname": author.get("nickname", ""),
                "uniqueId": author.get("uniqueId", ""),
                "shortId": author.get("shortId", ""),
                "fromWork": aweme_id,
                "fromDesc": work.get("desc", "")[:40]
            })
            if len(new_authors) >= target_count:
                break

        if len(new_authors) >= target_count:
            break

        if new_works == 0:
            no_new_rounds += 1
            if no_new_rounds >= 3:
                print(f"    📊 连续{no_new_rounds}轮无新作品，停止")
                break
        else:
            no_new_rounds = 0

        if not result.get("hasMore"):
            print(f"    📋 没有更多喜欢作品")
            break

        page.evaluate("""() => {
            const c = document.querySelector('.route-scroll-container');
            if (c) c.scrollTop = c.scrollHeight;
            else window.scrollTo(0, document.body.scrollHeight);
        }""")
        page.wait_for_timeout(5000)

        if check_captcha(page):
            print(f"    🔑 检测到验证码，请手动完成验证...")
            if not wait_for_captcha(page):
                print(f"    ⚠️ 验证码等待超时")

        result = extract_liked_works_from_page(page)

    print(f"    👥 提取 {len(new_authors)} 个新博主 (扫描{scanned}个, 跳过{skipped}个已下载或待确认, 排除{excluded_count}个)")
    for i, a in enumerate(new_authors, 1):
        print(f"       {i}. {a['nickname']} (来自: {a['fromDesc']})")

    return new_authors


def run_extract(page, user_ids, task_id=None, skip_threshold_ids=()):
    all_user_data = []
    explicit_threshold_ids = {str(item) for item in skip_threshold_ids}

    for user_idx, raw_id in enumerate(user_ids, 1):
        if CANCEL_EVENT.is_set():
            print("任务已请求取消，在作者处理边界停止")
            break
        if page.is_closed():
            try:
                page = page.context.new_page()
            except Exception as exc:
                print(f"    ❌ 无法恢复浏览器标签: {exc}")
                save_task_author_result(task_id, str(raw_id), "failed", error=str(exc))
                continue
        initial_state = get_author_threshold_state(raw_id)
        explicitly_bypassed = str(raw_id) in explicit_threshold_ids
        if (initial_state and initial_state["need_confirm"] and not initial_state["threshold_exempt"]
                and not explicitly_bypassed and initial_state["author_id"] not in explicit_threshold_ids):
            print(f"    ⏭️ {initial_state['author_id']} 已在待确认列表，跳过本次提取")
            continue
        print(f"\n{'='*60}")
        print(f"🔍 [{user_idx}/{len(user_ids)}] 提取用户: {raw_id}")
        print(f"{'='*60}")
        record_task_event(task_id,"author_extract_started",str(raw_id),message=f"开始提取作者 {user_idx}/{len(user_ids)}")

        sec_uid = resolve_user_id(page, raw_id)
        if not sec_uid:
            print(f"    ❌ 跳过该用户")
            user_data = {"original_id": raw_id, "sec_uid": "", "works": []}
            save_task_payload(task_id, user_data) if task_id else save_user_data(user_data)
            save_task_author_result(task_id, str(raw_id), "failed", error="无法解析博主")
            record_task_event(task_id,"author_extract_failed",str(raw_id),message="无法解析博主")
            all_user_data.append(user_data)
            continue

        profile_url = f"https://www.douyin.com/user/{sec_uid}"
        try:
            page.goto(profile_url, wait_until="domcontentloaded", timeout=30000)
            page.wait_for_timeout(8000)
        except Exception as e:
            print(f"    ❌ 主页加载失败: {e}")
            user_data = {"original_id": raw_id, "sec_uid": sec_uid, "works": [], "task_status": "failed"}
            save_task_payload(task_id, user_data) if task_id else save_user_data(user_data)
            save_task_author_result(task_id, str(raw_id), "failed", error=str(e))
            all_user_data.append(user_data)
            continue

        if check_login_status(page):
            print(f"    ⚠️ 需要登录才能查看")
            if not wait_for_login(page):
                user_data = {"original_id": raw_id, "sec_uid": sec_uid, "works": [], "task_status": "failed"}
                save_task_payload(task_id, user_data) if task_id else save_user_data(user_data)
                save_task_author_result(task_id, str(raw_id), "failed", error="登录后仍无法继续")
                all_user_data.append(user_data)
                continue

        user_info = extract_user_info_from_page(page)
        nickname = ""
        aweme_count = 0
        unique_id = ""
        short_id = ""
        if user_info:
            nickname = user_info.get("nickname", "")
            aweme_count = user_info.get("awemeCount", 0)
            actual_sec_uid = user_info.get("secUid", sec_uid)
            unique_id = user_info.get("uniqueId", "")
            short_id = user_info.get("shortId", "")
            print(f"    👤 昵称: {nickname}")
            print(f"    📊 作品数: {aweme_count}")
            print(f"    🆔 抖音号: {unique_id or short_id}")
        else:
            actual_sec_uid = sec_uid
            dom_info = extract_user_info_from_dom(page)
            if dom_info:
                if dom_info.get("nickname"):
                    nickname = dom_info["nickname"]
                if dom_info.get("douyinId"):
                    unique_id = dom_info["douyinId"]
                print(f"    👤 昵称: {nickname} (DOM提取)")
                print(f"    🆔 抖音号: {unique_id} (DOM提取)")
            else:
                print(f"    ⚠️ 未能获取用户信息，尝试继续提取作品")

        display_id = unique_id or short_id or raw_id
        record_author(display_id, nickname, actual_sec_uid, aweme_count)
        threshold_state = get_author_threshold_state(display_id)
        explicitly_bypassed = (display_id in explicit_threshold_ids or str(raw_id) in explicit_threshold_ids or
                               bool(threshold_state and threshold_state["author_id"] in explicit_threshold_ids))

        # 增量时间门槛：跳过置顶后，倒序区遇到早于 last_checked 的作品即停止滚动
        last_checked = get_last_checked(display_id)
        save_task_author_result(task_id, display_id, "extracting", last_checked)

        if last_checked:
            print(f"    🕒 增量门槛: 只提取 {last_checked} 之后发布的作品")
        try:
            works = scroll_and_collect(page, since=last_checked)
        except Exception as exc:
            print(f"    ❌ 作品提取失败: {exc}")
            save_task_author_result(task_id, display_id, "failed", last_checked, error=str(exc))
            continue
        record_author_extraction(task_id, display_id, len(works))

        # 阈值只比较归档基准时间后的作品数，不扣除已归档作品 ID。
        confirm_threshold = int(get_config("works_confirm_threshold", "500"))
        threshold_bypassed = (explicitly_bypassed or
                              bool(threshold_state and threshold_state["threshold_exempt"]))
        if len(works) > confirm_threshold and not threshold_bypassed:
            mark_need_confirm(display_id, len(works))
            print(f"    ⚠️ 基准时间后的作品数 {len(works)} > {confirm_threshold}，已标记待确认")
            user_data = {
                "original_id": display_id,
                "sec_uid": actual_sec_uid,
                "nickname": nickname,
                "unique_id": unique_id,
                "short_id": short_id,
                "aweme_count": aweme_count,
                "works": [],
                "task_status": "needs_confirmation",
            }
            save_task_author_result(task_id, display_id, "needs_confirmation", last_checked,
                                    len(works), 0)
            all_user_data.append(user_data)
            continue

        video_count = sum(1 for w in works if work_media_kind(w) == "video")
        image_count = sum(1 for w in works if work_media_kind(w) == "image")
        print(f"    ✅ 提取完成: {len(works)} 个作品 ({video_count} 视频, {image_count} 图集)")

        user_data = {
            "original_id": display_id,
            "sec_uid": actual_sec_uid,
            "nickname": nickname,
            "unique_id": unique_id,
            "short_id": short_id,
            "aweme_count": aweme_count,
            "works": works,
        }
        save_task_payload(task_id, user_data) if task_id else save_user_data(user_data)
        save_task_author_result(task_id, display_id, "extracted", last_checked, len(works), 0)
        all_user_data.append(user_data)

        print("    💾 提取结果已写入 SQLite" if task_id else "    💾 数据已写入 dy_data.txt")

        if user_idx < len(user_ids):
            wait = 5
            print(f"    ⏳ 等待{wait}秒后处理下一个用户...")
            time.sleep(wait)

    return all_user_data


def download_file(url, filepath, max_retries=MAX_RETRIES, quiet=False, *, session=None, cancel_event=None, return_size=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36",
        "Referer": "https://www.douyin.com/",
        "Accept-Encoding": "identity",
    }
    get = session.get if session is not None else requests.get

    for attempt in range(1, max_retries + 1):
        if cancel_event and cancel_event.is_set():
            return False
        temporary_path = None
        try:
            with get(url, headers=headers, stream=True, timeout=(10, 60)) as response:
                if response.status_code != 200:
                    raise ValueError(f"HTTP {response.status_code}")
                content_type = response.headers.get("Content-Type", "").lower()
                if content_type.startswith(("text/", "application/json")):
                    raise ValueError("CDN 未返回媒体文件")
                length = response.headers.get("Content-Length")
                encoding = response.headers.get("Content-Encoding", "identity").lower()
                expected_size = int(length) if length and encoding == "identity" else None
                with tempfile.NamedTemporaryFile(dir=os.path.dirname(os.path.abspath(filepath)),
                                                 prefix=".dy-", suffix=".part", delete=False) as output:
                    temporary_path = output.name
                    size = 0
                    for chunk in response.iter_content(chunk_size=DOWNLOAD_CHUNK_SIZE):
                        if cancel_event and cancel_event.is_set():
                            return False
                        size += output.write(chunk)
            if not size or (expected_size is not None and size != expected_size):
                raise ValueError("媒体文件为空或大小与响应不符")
            if cancel_event and cancel_event.is_set():
                return False
            os.replace(temporary_path, filepath)
            temporary_path = None
            if not quiet:
                print(f"      ✅ {size / 1024:.0f}KB")
            return size if return_size else True
        except (OSError, ValueError, requests.RequestException) as exc:
            if not quiet:
                print(f"      ⚠️ 第{attempt}次失败: {exc}")
        finally:
            if temporary_path is not None:
                try:
                    os.unlink(temporary_path)
                except FileNotFoundError:
                    pass
        if attempt < max_retries:
            if cancel_event:
                if cancel_event.wait(2 ** attempt):
                    return False
            else:
                time.sleep(2 ** attempt)
    return False


def work_has_video_media(work):
    """Return whether the extracted work contains a usable video address."""
    video = work.get("video") or {}
    return any(str(url).strip() for url in (video.get("playAddr") or []))


def media_filename_identity(filename):
    """Read the work ID and, for numbered images, the original image number."""
    stem, ext = os.path.splitext(filename)
    kinds = (("img_", IMAGE_EXTENSIONS), ("video_", VIDEO_EXTENSIONS))
    for prefix, extensions in kinds:
        if ext.lower() not in extensions or not stem.startswith(prefix):
            continue
        work = re.match(r"(\d+)(?=[_(]|$)", stem[len(prefix):])
        if work:
            number = re.search(r"_(\d+)$", stem[work.end() + len(prefix):]) if prefix == "img_" else None
            return work.group(1), int(number.group(1)) if number else None
    return "", None


def work_has_image_media(work):
    """Return whether the extracted work contains at least one image item."""
    return any(
        any(str(url).strip() for url in ((image.get("urlList") or []) +
                                          (image.get("downloadUrlList") or [])))
        for image in (work.get("images") or [])
    )


def work_media_kind(work):
    """Classify by actual media fields, retaining awemeType only as fallback."""
    if work_has_video_media(work):
        return "video"
    if work_has_image_media(work):
        return "image"
    return "image" if work.get("awemeType") == 68 else "video"


def build_download_tasks(work, output_dir):
    tasks = []
    aweme_id = work["awemeId"]
    desc = sanitize_filename(work.get("desc", ""))

    if work_has_video_media(work):
        video = work["video"]
        play_addrs = video.get("playAddr", [])
        if play_addrs:
            url = play_addrs[0]
            suffix = f"({aweme_id})" if not desc else f"_{desc[:40]}"
            filename = f"video_{aweme_id}{suffix}.mp4"
            filepath = os.path.join(output_dir, filename)
            tasks.append(("video", url, filepath, filename))

    if work_has_image_media(work):
        images = work.get("images") or []
        for img in images:
            url_list = img.get("urlList", []) or []
            download_url_list = img.get("downloadUrlList", []) or []
            candidate_urls = url_list + download_url_list

            url = ""
            for u in candidate_urls:
                if u and u.endswith(".jpeg"):
                    url = u
                    break
            if not url:
                for u in candidate_urls:
                    if u and ".webp" in u:
                        url = u
                        break
            if not url and candidate_urls:
                url = candidate_urls[0]

            if not url:
                continue

            ext = ".jpeg" if ".jpeg" in url else ".webp" if ".webp" in url else ".jpg"
            idx = img.get("index", 0) + 1
            suffix = f"({aweme_id})" if not desc else f"_{desc[:30]}"
            filename = f"img_{aweme_id}{suffix}_{idx:02d}{ext}"
            filepath = os.path.join(output_dir, filename)
            tasks.append(("image", url, filepath, filename))

    return tasks


def clear_data_file():
    """清空 dy_data.txt 缓存（写回空 USER_DATA 列表）"""
    os.makedirs(BASE_DIR, exist_ok=True)
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        f.write("USER_DATA = [\n]\n")


def save_user_data(user_data_entry):
    os.makedirs(BASE_DIR, exist_ok=True)

    if not os.path.exists(DATA_FILE):
        with open(DATA_FILE, "w", encoding="utf-8") as f:
            f.write("USER_DATA = [\n]\n")
        return

    with open(DATA_FILE, "r", encoding="utf-8") as f:
        content = f.read()

    entry_str = json.dumps(user_data_entry, ensure_ascii=False, indent=4)
    entry_lines = "\n    " + entry_str.replace("\n", "\n    ").strip()

    if content.rstrip().endswith("]"):
        content = content.rstrip()[:-1].rstrip()
        if content.rstrip().endswith("["):
            new_content = content + entry_lines + "\n]"
        else:
            new_content = content + ",\n" + entry_lines + "\n]"
    else:
        print(f"    ⚠️ dy_data.txt 格式异常，无法追加")
        return

    with open(DATA_FILE, "w", encoding="utf-8") as f:
        f.write(new_content)


def parallel_download(all_download_items, workers=DEFAULT_WORKERS, cancel_event=None, task_id=None):
    if not all_download_items:
        print("📋 没有需要下载的内容")
        return True

    pending = []
    for item in all_download_items:
        path = item["filepath"]
        if not os.path.isfile(path) or os.path.getsize(path) == 0:
            pending.append(item)
    skip_count = len(all_download_items) - len(pending)
    if not pending:
        print(f"✅ {skip_count} 个文件已存在，无需下载")
        return not (cancel_event and cancel_event.is_set())

    total = len(pending)
    print(f"⬇️ 并行下载（{workers} 线程）：待下载 {total} 个文件，已存在 {skip_count} 个", flush=True)
    success_count = fail_count = cancelled_count = 0
    start_time = last_progress = last_event_write = time.monotonic()
    events = []
    items = iter(pending)
    worker_state = threading.local()
    session_lock = threading.Lock()

    with ExitStack() as sessions, ThreadPoolExecutor(max_workers=workers) as executor:
        def download_one(item):
            if not hasattr(worker_state, "session"):
                with session_lock:
                    worker_state.session = sessions.enter_context(requests.Session())
            return download_file(item["url"], item["filepath"], quiet=True,
                                 session=worker_state.session, cancel_event=cancel_event, return_size=True)

        futures = {}

        def fill_workers():
            while len(futures) < workers and not (cancel_event and cancel_event.is_set()):
                item = next(items, None)
                if item is None:
                    break
                futures[executor.submit(download_one, item)] = item

        fill_workers()
        while futures:
            finished, _ = wait(futures, timeout=1, return_when=FIRST_COMPLETED)
            for future in finished:
                item = futures.pop(future)
                message = item.get("filename") or item["filepath"]
                try:
                    downloaded_bytes = future.result()
                except Exception as exc:
                    downloaded_bytes = 0
                    message = f"{message}: {exc}"
                if downloaded_bytes:
                    success_count += 1
                    event_type = "media_downloaded"
                elif cancel_event and cancel_event.is_set():
                    cancelled_count += 1
                    continue
                else:
                    fail_count += 1
                    event_type = "media_failed"
                    print(f"  ❌ {message}")
                if task_id:
                    events.append((event_type, item.get("author_id"), item.get("aweme_id"), message,
                                   int(downloaded_bytes) if downloaded_bytes else None))
            fill_workers()
            now = time.monotonic()
            done_count = success_count + fail_count
            if done_count == total or now - last_progress >= DOWNLOAD_PROGRESS_INTERVAL:
                print(f"  ⬇️ {done_count}/{total} 个文件，成功 {success_count}，失败 {fail_count}", flush=True)
                last_progress = now
            if events and (len(events) >= DOWNLOAD_EVENT_BATCH or now - last_event_write >= DOWNLOAD_EVENT_INTERVAL):
                record_task_events(task_id, events)
                events.clear()
                last_event_write = now
    if events:
        record_task_events(task_id, events)

    cancelled = cancel_event is not None and cancel_event.is_set()
    if cancelled:
        unstarted = total - success_count - fail_count - cancelled_count
        print(f"  ⏹️ 下载已取消，{cancelled_count} 个文件中断，{unstarted} 个文件未开始")
    elapsed = time.monotonic() - start_time
    elapsed_str = f"{int(elapsed//60)}m{int(elapsed%60)}s" if elapsed > 60 else f"{int(elapsed)}s"
    print(f"  📊 下载完成: {success_count} 成功, {fail_count} 失败, {skip_count} 跳过 (耗时{elapsed_str})", flush=True)
    return fail_count == 0 and not cancelled


def run_download(user_data, workers=DEFAULT_WORKERS, task_id=None, force_aweme_ids=()):
    all_download_items = []
    author_targets = {}
    author_baselines = {}
    force_aweme_ids = set(force_aweme_ids)

    for ud in user_data:
        if CANCEL_EVENT.is_set():
            print("下载任务已请求取消，在博主处理边界停止")
            break
        nickname = ud.get("nickname", "")
        original_id = ud.get("original_id", "")
        unique_id = ud.get("unique_id", "")
        short_id = ud.get("short_id", "")
        works = ud.get("works", [])
        author_id = unique_id or short_id or original_id

        if not works:
            if task_id and ud.get("task_status") is None and ud.get("sec_uid"):
                conn = get_db()
                previous = conn.execute("SELECT status FROM task_authors WHERE task_id=? AND author_id=?",
                                        (task_id, author_id)).fetchone()
                conn.close()
                if not previous or previous["status"] == "extracted":
                    save_task_author_result(task_id, author_id, "no_updates", get_last_checked(author_id))
            continue

        # 增量过滤：时间门槛 + 已下载作品去重（都来自数据库）
        last_checked = get_last_checked(author_id)
        author_baselines[author_id] = last_checked
        downloaded = get_downloaded_work_ids(author_id)
        conn = get_db()
        removed_images = {}
        for row in conn.execute("SELECT aweme_id,image_number FROM removed_work_images WHERE author_id=?", (author_id,)):
            removed_images.setdefault(row["aweme_id"], set()).add(row["image_number"])
        conn.close()
        if last_checked:
            print(f"   🕒 增量门槛: 只下载 {last_checked} 之后的作品")
        else:
            print(f"   🕒 首次下载该博主（无时间门槛）")

        configured_dir = os.path.abspath(os.path.expanduser(
            get_config("download_dir", BASE_DIR) or BASE_DIR))
        legacy_default = os.path.normcase(os.path.abspath(BASE_DIR))
        use_configured_root = os.path.normcase(configured_dir) != legacy_default
        existing_dir = get_author_folder(author_id)
        if existing_dir and not use_configured_root:
            user_dir = existing_dir
        else:
            douyin_id = unique_id or short_id or original_id
            if nickname and douyin_id:
                dir_name = sanitize_dirname(f"{nickname} {douyin_id}")
            elif nickname:
                dir_name = sanitize_dirname(nickname)
            else:
                dir_name = sanitize_dirname(douyin_id) if douyin_id else sanitize_dirname(author_id[:20])
            user_dir = os.path.join(configured_dir, dir_name)
            os.makedirs(user_dir, exist_ok=True)
            set_author_folder(author_id, user_dir, overwrite=True)

        print(f"\n👤 {nickname or original_id} ({author_id[:20]}...)")
        print(f"   📁 保存到: {user_dir}")
        print(f"   📦 {len(works)} 个作品")

        skip_old = 0
        skip_done = 0
        for work in works:
            aweme_id = str(work.get("awemeId", ""))
            if not aweme_id:
                continue

            create_time = work.get("createTime", 0)

            # 时间门槛：跳过老作品
            if last_checked and create_time <= last_checked and aweme_id not in force_aweme_ids:
                skip_old += 1
                continue
            # 作品级去重：跳过已成功下载的
            if aweme_id in downloaded and aweme_id not in force_aweme_ids:
                skip_done += 1
                continue

            tasks = build_download_tasks(work, user_dir)
            has_video = work_has_video_media(work)
            images = work.get("images") or []
            if has_video and not work_has_image_media(work):
                images = []
            removed = removed_images.get(aweme_id, set())
            kept_tasks = [(index, task) for index, task in enumerate(tasks)
                          if task[0] != "image" or media_filename_identity(task[3])[1] not in removed]
            remaining_images = sum(image.get("index", 0) + 1 not in removed for image in images)
            if images and not remaining_images and not has_video:
                continue
            author_targets.setdefault(author_id, set()).add(aweme_id)
            if not kept_tasks:
                now = datetime.now().isoformat()
                conn = get_db()
                conn.execute("""INSERT INTO pending_works
                                (author_id,aweme_id,aweme_type,create_time,first_task_id,last_task_id,
                                 status,attempts,last_error,updated_at)
                                VALUES(?,?,?,?,?,?,'manual_review',1,?,?)
                                ON CONFLICT(author_id,aweme_id) DO UPDATE SET
                                  last_task_id=excluded.last_task_id,status='manual_review',
                                  attempts=pending_works.attempts+1,last_error=excluded.last_error,
                                  updated_at=excluded.updated_at""",
                             (author_id, aweme_id, work.get("awemeType", 0), create_time,
                              task_id or "legacy", task_id or "legacy", "未生成可下载的媒体项", now))
                conn.commit(); conn.close()
            # Count the media requests that will actually run. A mixed video
            # and image post has one video plus each downloadable image. Using
            # work_media_kind() here would classify it as a video and expect
            # only one file, while expected counts based on the raw image list
            # can include images with no usable URL.
            expected_media_count = len(kept_tasks)
            for media_index, (task_type, task_url, task_filepath, task_filename) in kept_tasks:
                all_download_items.append({
                    "type": task_type,
                    "url": task_url,
                    "filepath": task_filepath,
                    "filename": task_filename,
                    "author_id": author_id,
                    "aweme_id": aweme_id,
                    "aweme_type": work.get("awemeType", 0),
                    "create_time": create_time,
                    "media_index": media_index,
                    "expected_media_count": expected_media_count,
                    "task_id": task_id,
                })

            aweme_type = work.get("awemeType", 0)
            type_str = "图集" if work_media_kind(work) == "image" else "视频"
            img_count = len(work.get("images", []))
            desc = work.get("desc", "")[:30]
            print(f"    📎 {aweme_id} [{type_str}] {desc} {'(' + str(img_count) + '张)' if img_count else ''}")

        if skip_old or skip_done:
            print(f"   ⏭️ 跳过老作品 {skip_old} 个, 已下载 {skip_done} 个")
        if author_id not in author_targets:
            save_task_author_result(task_id, author_id, "no_updates", last_checked)

    for author_id, targets in author_targets.items():
        save_task_author_result(task_id, author_id, "downloading", author_baselines[author_id], len(targets))

    print(f"\n📡 共 {len(all_download_items)} 个下载项")
    parallel_download(all_download_items, workers, CANCEL_EVENT, task_id)

    # 下载成功后写库 + 更新 last_checked
    recorded = record_works_from_download(all_download_items)
    if recorded:
        print(f"💾 已记录 {recorded} 个作品到数据库")
    total_targets = 0
    total_completed = 0
    ok = True
    for author_id, targets in author_targets.items():
        conn = get_db()
        completed_ids = {row[0] for row in conn.execute(
            "SELECT aweme_id FROM works WHERE author_id=?", (author_id,))}
        pending_ids = {row[0] for row in conn.execute(
            "SELECT aweme_id FROM pending_works WHERE author_id=? AND last_task_id=?",
            (author_id, task_id or "legacy"))}
        conn.close()
        completed = len(targets & completed_ids)
        rate = completed / len(targets) if targets else 1.0
        total_targets += len(targets)
        total_completed += completed
        status = "completed" if completed == len(targets) else (
            "cancelled" if CANCEL_EVENT.is_set() else "partial_complete" if rate >= 0.95 else "retry_pending"
        )
        save_task_author_result(task_id, author_id, status, author_baselines.get(author_id, 0),
                                len(targets), completed,
                                f"{len(pending_ids)} 个作品待继续下载" if pending_ids else "")
        print(f"   📊 {author_id}: {completed}/{len(targets)} 个作品完成 ({rate:.1%})")
        if rate < 0.95:
            ok = False
    if CANCEL_EVENT.is_set():
        ok = False
    return ok


def retry_pending_downloads(author_ids=None, work_ids=None, source_task_id=None,
                            workers=DEFAULT_WORKERS, cdp_port=9222):
    """Refresh expired media URLs from creator pages, then retry only queued works."""
    conn = get_db()
    params = []
    where = "status IN ('retry', 'failed', 'manual_review')"
    if author_ids:
        placeholders = ",".join("?" for _ in author_ids)
        where += f" AND author_id IN ({placeholders})"
        params.extend(author_ids)
    if work_ids:
        placeholders = ",".join("?" for _ in work_ids)
        where += f" AND aweme_id IN ({placeholders})"
        params.extend(str(work_id) for work_id in work_ids)
    if source_task_id:
        where += " AND last_task_id=?"
        params.append(source_task_id)
    pending = conn.execute(f"SELECT author_id,aweme_id,aweme_type,create_time FROM pending_works WHERE {where}", params).fetchall()
    grouped = {}
    for row in pending:
        grouped.setdefault(row["author_id"], {})[row["aweme_id"]] = {
            "aweme_type": row["aweme_type"], "create_time": row["create_time"]
        }
    if not grouped:
        conn.close()
        print("没有待继续下载的作品")
        return True
    author_rows = {row["author_id"]: dict(row) for row in conn.execute(
        "SELECT author_id,sec_uid,nickname,folder_path FROM authors WHERE author_id IN (" +
        ",".join("?" for _ in grouped) + ")", list(grouped))}
    conn.close()

    task_id = create_download_task("retry_pending", len(grouped))
    refreshed_data = []
    forced_ids = set()
    extraction_failed = False
    total_pending = sum(len(items) for items in grouped.values())
    print(f"开始续传 {len(grouped)} 位博主、{total_pending} 个失败作品")
    try:
        with sync_playwright() as playwright:
            browser, context, _ = connect_chrome_cdp(playwright, cdp_port, False)
            page = context.new_page()
            if not ensure_logged_in(page):
                browser.close()
                finish_download_task(task_id, "failed", "需要登录后才能续传")
                return False
            for author_index, (author_id, pending_by_id) in enumerate(grouped.items(), 1):
                if CANCEL_EVENT.is_set():
                    print("续传任务已请求取消，在博主处理边界停止")
                    break
                aweme_ids = set(pending_by_id)
                author = author_rows.get(author_id, {})
                sec_uid = author.get("sec_uid") or author_id
                print(f"\n[{author_index}/{len(grouped)}] {author.get('nickname') or author_id}：重新提取 {len(aweme_ids)} 个指定作品的地址")
                save_task_author_result(task_id, author_id, "extracting", discovered_count=len(aweme_ids))
                try:
                    page.goto(f"https://www.douyin.com/user/{sec_uid}", wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(8000)
                    fresh_works = scroll_and_collect(page, since=0, target_ids=aweme_ids)
                except Exception as exc:
                    print(f"    ❌ 作者页提取失败：{exc}")
                    extraction_failed = True
                    save_task_author_result(task_id, author_id, "failed",
                                            discovered_count=len(aweme_ids), error=str(exc))
                    continue
                selected = [work for work in fresh_works if str(work.get("awemeId", "")) in aweme_ids]
                record_author_extraction(task_id, author_id, len(selected))
                refreshed_ids = {str(work.get("awemeId", "")) for work in selected}
                print(f"    🎯 已重新获取 {len(refreshed_ids)}/{len(aweme_ids)} 个目标作品地址")
                for missing_id in aweme_ids - refreshed_ids:
                    conn = get_db()
                    conn.execute("UPDATE pending_works SET status='manual_review',last_error=?,updated_at=? WHERE author_id=? AND aweme_id=?",
                                 ("重新提取未找到该作品", datetime.now().isoformat(), author_id, missing_id))
                    conn.commit(); conn.close()
                    selected.append({
                        "awemeId": missing_id,
                        "awemeType": pending_by_id[missing_id]["aweme_type"],
                        "createTime": pending_by_id[missing_id]["create_time"],
                        "desc": "",
                    })
                    print(f"    ⚠️ 作品 {missing_id} 未在作者页重新提取结果中找到，保留待人工处理")
                if selected:
                    forced_ids.update(str(work["awemeId"]) for work in selected)
                    refreshed_data.append({
                        "original_id": author_id,
                        "unique_id": author_id,
                        "nickname": author.get("nickname") or "",
                        "sec_uid": sec_uid,
                        "works": selected,
                    })
                    save_task_author_result(task_id, author_id, "extracted", 0, len(selected), 0)
            browser.close()
        print(f"\n开始下载重新提取到地址的作品，共 {sum(len(item['works']) for item in refreshed_data)} 个作品")
        ok = run_download(refreshed_data, workers, task_id, forced_ids)
        cancelled = CANCEL_EVENT.is_set()
        ok = ok and not extraction_failed and not cancelled
        conn = get_db()
        remaining = conn.execute("SELECT COUNT(*) FROM pending_works WHERE status IN ('retry','failed','manual_review')").fetchone()[0]
        conn.close()
        status = "cancelled" if cancelled else "completed" if ok else "needs_attention"
        finish_download_task(task_id, status,
                             f"续传后仍有 {remaining} 个待处理作品")
        return ok
    except Exception as exc:
        finish_download_task(task_id, "failed", str(exc))
        raise


def confirm_pending_work(author_id, aweme_id, note=""):
    conn = get_db()
    row = conn.execute("SELECT status,last_error,last_task_id FROM pending_works WHERE author_id=? AND aweme_id=?",
                       (author_id, aweme_id)).fetchone()
    if not row:
        conn.close()
        return False
    if row["status"] == "manual_confirmed":
        conn.close()
        return True
    conn.execute("""INSERT INTO manual_download_confirmations
                    (author_id,aweme_id,confirmed_at,note,previous_status,previous_error)
                    VALUES (?,?,?,?,?,?)""",
                 (author_id, aweme_id, datetime.now().isoformat(), note[:1000], row["status"], row["last_error"]))
    conn.execute("UPDATE pending_works SET status='manual_confirmed',updated_at=? WHERE author_id=? AND aweme_id=?",
                 (datetime.now().isoformat(), author_id, aweme_id))
    conn.execute("UPDATE pending_media SET status='manual_confirmed',updated_at=? WHERE author_id=? AND aweme_id=?",
                 (datetime.now().isoformat(), author_id, aweme_id))
    task_id = row["last_task_id"]
    task_author = conn.execute("SELECT discovered_count,completed_count FROM task_authors WHERE task_id=? AND author_id=?",
                               (task_id, author_id)).fetchone()
    if task_author and task_author["discovered_count"]:
        completed = min(task_author["discovered_count"], task_author["completed_count"] + 1)
        rate = completed / task_author["discovered_count"]
        status = "completed" if rate == 1 else "partial_complete" if rate >= 0.95 else "retry_pending"
        remaining_count = conn.execute("""SELECT COUNT(*) FROM pending_works
                                          WHERE last_task_id=? AND author_id=?
                                          AND status IN ('retry','failed','manual_review')""",
                                       (task_id, author_id)).fetchone()[0]
        error = f"{remaining_count} 个作品待继续下载" if remaining_count else ""
        conn.execute("""UPDATE task_authors SET completed_count=?,completion_rate=?,status=?,error=?,updated_at=?
                        WHERE task_id=? AND author_id=?""",
                     (completed, rate, status, error, datetime.now().isoformat(), task_id, author_id))
        unresolved_author = conn.execute("""SELECT 1 FROM task_authors
                                          WHERE task_id=? AND status IN ('failed','needs_confirmation','retry_pending')
                                          LIMIT 1""", (task_id,)).fetchone()
        unresolved_work = conn.execute("""SELECT 1 FROM pending_works
                                         WHERE last_task_id=? AND status NOT IN ('completed','manual_confirmed')
                                         LIMIT 1""", (task_id,)).fetchone()
        if not unresolved_author and not unresolved_work:
            conn.execute("UPDATE download_tasks SET status='completed',finished_at=? WHERE task_id=?",
                         (datetime.now().isoformat(), task_id))
    conn.commit()
    conn.close()
    return True


def load_user_data_from_file(data_file):
    with open(data_file, "r", encoding="utf-8") as f:
        content = f.read()

    match = re.search(r'USER_DATA\s*=\s*(\[.+\])', content, re.DOTALL)
    if not match:
        print(f"❌ 无法从 {data_file} 中解析 USER_DATA")
        sys.exit(1)

    try:
        user_data = json.loads(match.group(1))
    except json.JSONDecodeError:
        try:
            user_data = ast.literal_eval(match.group(1))
        except (ValueError, SyntaxError) as e:
            print(f"❌ 解析 USER_DATA 失败: {e}")
            sys.exit(1)
    if not isinstance(user_data, list) or any(not isinstance(entry, dict) for entry in user_data):
        print(f"❌ {data_file} 中的 USER_DATA 不是对象列表")
        sys.exit(1)

    return user_data


def _run_auto_impl(user_ids=None, extract_only=False, download_only=False,
             headless=False, workers=DEFAULT_WORKERS,
             from_likes=False, like_range=None, skip_days=0, cdp_port=9222, loop_count=1,
             like_top_count=0, task_id=None, skip_threshold_ids=()):
    print(f"🚀 连接浏览器 (CDP 端口 {cdp_port})...")

    with sync_playwright() as p:
        browser, context, actual_port = connect_chrome_cdp(p, cdp_port, headless)
        page = context.new_page()

        if not ensure_logged_in(page):
            browser.close()
            return False

        # 前 N 个新博主模式：循环 N 轮，每轮（提取 + 下载）
        if from_likes and like_top_count > 0:
            for loop_i in range(loop_count):
                print(f"\n{'='*60}")
                print(f"🔄 循环第 {loop_i+1}/{loop_count} 轮 (提取前 {like_top_count} 个新博主)")
                print(f"{'='*60}")

                authors = extract_liked_new_authors(page, like_top_count, skip_days)
                if authors is None:
                    browser.close()
                    return False
                if not authors:
                    print(f"   ⚠️ 本轮无新博主，结束循环")
                    break

                user_ids = [a["secUid"] for a in authors]
                print(f"\n🎯 将提取 {len(user_ids)} 个作者的作品")
                batch_data = run_extract(page, user_ids, task_id, skip_threshold_ids)

                if extract_only:
                    continue
                if not run_download(batch_data, workers, task_id):
                    browser.close()
                    return False

            browser.close()
            return True

        # 范围模式 / ID 模式：一轮提取，关闭浏览器后下载
        all_user_data = []
        if from_likes:
            start_idx, end_idx = like_range
            authors = extract_liked_authors(page, start_idx, end_idx)
            if authors is None:
                print(f"❌ 未能从喜欢作品中提取到作者")
                browser.close()
                return False
            if not authors:
                print("✅ 所选范围内没有需要处理的博主")
                browser.close()
                return True

            if skip_days > 0:
                kept = []
                skipped = 0
                for a in authors:
                    if is_recently_checked(a["secUid"], skip_days, a.get("uniqueId", "")):
                        skipped += 1
                        print(f"   ⏭️ 跳过(最近{skip_days}天已下载): {a['nickname']}")
                    else:
                        kept.append(a)
                if skipped:
                    print(f"   📊 过滤: 跳过 {skipped} 个已下载, 保留 {len(kept)} 个")
                authors = kept
                if not authors:
                    print(f"✅ 没有需要更新的博主")
                    browser.close()
                    return True

            user_ids = [a["secUid"] for a in authors]
            print(f"\n🎯 将提取以下 {len(user_ids)} 个作者的作品:")
            for i, a in enumerate(authors, 1):
                print(f"   {i}. {a['nickname']} (来自: {a['fromDesc']})")
            all_user_data = run_extract(page, user_ids, task_id, skip_threshold_ids)
        else:
            all_user_data = run_extract(page, user_ids, task_id, skip_threshold_ids)

        browser.close()

    if not all_user_data:
        print(f"❌ 未提取到任何作品")
        return False

    if extract_only:
        print(f"\n✅ 仅提取模式，不执行下载")
        print(f"   提取结果已保存到 SQLite 任务缓存: {task_id}")
        return True

    return run_download(all_user_data, workers, task_id)


def run_auto(user_ids=None, extract_only=False, download_only=False,
             headless=False, workers=DEFAULT_WORKERS,
             from_likes=False, like_range=None, skip_days=0, cdp_port=9222, loop_count=1,
             like_top_count=0, skip_threshold_ids=(), plan_snapshot=None):
    task_type = "download_only" if download_only else "extract_only" if extract_only else (
        "likes" if from_likes or (plan_snapshot and plan_snapshot.get("mode") == "likes") else "ids")
    task_id = create_download_task(task_type, len(user_ids or []), plan_snapshot)
    try:
        if download_only:
            source_task_id = get_latest_extract_task()
            if not source_task_id:
                print("❌ 没有待下载的 SQLite 提取缓存")
                finish_download_task(task_id, "failed", "没有待下载的提取缓存")
                return False
            user_data = load_task_payload(source_task_id)
            ok = run_download(user_data, workers, task_id)
            conn = get_db()
            conn.execute("""INSERT OR IGNORE INTO task_authors
                            (task_id,author_id,status,baseline_time,discovered_count,completed_count,
                             completion_rate,error,updated_at)
                            SELECT ?,author_id,status,baseline_time,discovered_count,completed_count,
                                   completion_rate,error,updated_at
                            FROM task_authors WHERE task_id=?""", (source_task_id, task_id))
            conn.commit(); conn.close()
            finish_download_task(task_id, "completed" if ok else "needs_attention",
                                 f"来源提取任务 {source_task_id}")
            if ok:
                conn = get_db()
                conn.execute("DELETE FROM task_payloads WHERE task_id=?", (source_task_id,))
                conn.execute("UPDATE download_tasks SET status='completed',finished_at=? WHERE task_id=?",
                             (datetime.now().isoformat(), source_task_id))
                conn.commit(); conn.close()
            return ok

        ok = _run_auto_impl(user_ids=user_ids, extract_only=extract_only, download_only=False,
                            headless=headless, workers=workers, from_likes=from_likes,
                            like_range=like_range, skip_days=skip_days, cdp_port=cdp_port,
                            loop_count=loop_count, like_top_count=like_top_count,
                            task_id=task_id, skip_threshold_ids=skip_threshold_ids)
        if extract_only and ok:
            finish_download_task(task_id, "awaiting_download", "提取完成，等待下载")
        else:
            conn = get_db()
            pending_count = conn.execute("SELECT COUNT(*) FROM pending_works WHERE last_task_id=? AND status NOT IN ('completed','manual_confirmed')", (task_id,)).fetchone()[0]
            unresolved = conn.execute("SELECT COUNT(*) FROM task_authors WHERE task_id=? AND status IN ('failed','needs_confirmation','retry_pending')", (task_id,)).fetchone()[0]
            if not CANCEL_EVENT.is_set():
                conn.execute("DELETE FROM task_payloads WHERE task_id=?", (task_id,))
            conn.commit()
            conn.close()
            status = "cancelled" if CANCEL_EVENT.is_set() else "completed" if ok and not unresolved else "needs_attention"
            finish_download_task(task_id, status,
                                 f"待续传作品 {pending_count} 个，未完成作者 {unresolved} 位")
            if unresolved:
                ok = False
        return ok
    except Exception as exc:
        finish_download_task(task_id, "failed", str(exc))
        raise


def main():
    parser = argparse.ArgumentParser(description="抖音作品提取+下载一体化流水线 v1.0")
    sub = parser.add_subparsers(dest="command")

    auto_p = sub.add_parser("auto", help="一体化: 提取+下载")
    auto_p.add_argument("--ids", nargs="+", help="用户ID列表 (抖音号或secUid)")
    auto_p.add_argument("--ids-file", help="从文件读取用户ID (每行一个)")
    auto_p.add_argument("--from-likes", action="store_true", help="从自己的喜欢作品中提取作者")
    auto_p.add_argument("--like-range", type=str, help="喜欢作品范围 (如: 6-20 表示第6到第20个)")
    auto_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")
    auto_p.add_argument("--extract-only", action="store_true", help="仅提取不下载")
    auto_p.add_argument("--download-only", action="store_true", help="仅下载(读取 SQLite 中最近的提取任务)")
    auto_p.add_argument("--headless", action="store_true", help="无头模式(不显示浏览器窗口)")
    auto_p.add_argument("--cdp-port", type=int, default=9222, help="Chrome调试端口(默认9222, 0=启动新浏览器)")

    dl_p = sub.add_parser("download", help="仅下载(从数据文件)")
    dl_p.add_argument("--data", default=DATA_FILE, help="数据文件路径")
    dl_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")

    retry_p = sub.add_parser("retry", help="重新提取媒体地址并续传失败作品")
    retry_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    retry_p.add_argument("--cdp-port", type=int, default=9222)

    scan_p = sub.add_parser("scan", help="扫描已下载的博主文件夹，入库")
    scan_p.add_argument("--dir", default=BASE_DIR, help=f"扫描目录(默认{BASE_DIR})")

    args = parser.parse_args()
    init_db()
    if not args.command:
        parser.print_help()
        sys.exit(1)

    if args.command == "auto":
        user_ids = []
        from_likes = getattr(args, 'from_likes', False)
        like_range = None

        if from_likes:
            range_str = getattr(args, 'like_range', None)
            if not range_str:
                print("❌ 使用 --from-likes 时必须指定 --like-range (如: 6-20)")
                sys.exit(1)
            try:
                parts = range_str.replace('～', '-').replace('~', '-').split('-')
                start_idx = int(parts[0].strip())
                end_idx = int(parts[1].strip())
                if start_idx < 1 or end_idx < start_idx:
                    print(f"❌ 无效范围: {range_str} (起始需>=1, 结尾需>=起始)")
                    sys.exit(1)
                like_range = (start_idx, end_idx)
            except (ValueError, IndexError):
                print(f"❌ 无效范围格式: {range_str} (正确格式: 6-20)")
                sys.exit(1)
        else:
            if args.ids:
                user_ids.extend(args.ids)
            if args.ids_file:
                with open(args.ids_file, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith("#"):
                            user_ids.append(line)

            if not user_ids and not args.download_only:
                print("❌ 请提供用户ID (--ids 或 --ids-file) 或使用 --from-likes")
                sys.exit(1)

        workers = getattr(args, 'workers', DEFAULT_WORKERS)

        if args.download_only:
            print("📖 仅下载模式，读取 SQLite 中最近的提取任务")
            ok = run_auto(download_only=True, workers=workers)
            sys.exit(0 if ok else 1)

        ok = run_auto(user_ids if user_ids else None,
                      extract_only=args.extract_only,
                      headless=args.headless,
                      workers=workers,
                      from_likes=from_likes,
                      like_range=like_range,
                      cdp_port=args.cdp_port)
        sys.exit(0 if ok else 1)

    elif args.command == "download":
        workers = getattr(args, 'workers', DEFAULT_WORKERS)
        user_data = load_user_data_from_file(args.data)
        ok = run_download(user_data, workers)
        sys.exit(0 if ok else 1)

    elif args.command == "retry":
        ok = retry_pending_downloads(workers=args.workers, cdp_port=args.cdp_port)
        sys.exit(0 if ok else 1)

    elif args.command == "scan":
        scan_and_import(args.dir)


if __name__ == "__main__":
    main()
