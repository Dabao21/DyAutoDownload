"""ks_manager.py - 快手博主管理 + 增量下载系统

依赖 ks_pipeline.py（不修改原脚本），复用其浏览器/提取/下载能力。
新增 SQLite 博主管理 + 作品去重 + 增量下载。

用法:
  # 从喜欢列表提取作者 (默认不标记喜欢)
  python ks_manager.py liked --my-id 3xs57fq36w77qny --range 1-30 --cdp-port 9222

  # 从喜欢列表提取 + 自动标记喜欢 + 自动增量下载
  python ks_manager.py liked --my-id 3xs57fq36w77qny --range 1-30 --cdp-port 9222 --favorite --download

  # 标记/取消特别喜欢
  python ks_manager.py favorite HeyYoYoda9
  python ks_manager.py unfavorite HeyYoYoda9

  # 列出所有博主
  python ks_manager.py list

  # 增量下载所有特别喜欢的博主（只下新作品）
  python ks_manager.py incremental --cdp-port 9222

  # 增量下载指定博主
  python ks_manager.py incremental --ids HeyYoYoda9 4849898994 --cdp-port 9222

Chrome 调试端口启动:
  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" --remote-debugging-port=9222 --user-data-dir=C:\\temp\\chrome-debug
"""
import sqlite3
import argparse
import os
import re
import sys
import json
import time
import random
import socket
import subprocess
import threading
from datetime import datetime
from pathlib import Path

from playwright.sync_api import sync_playwright

# 复用 ks_pipeline 的函数和常量
from .legacy_pipeline import (
    run_extract, collect_download_urls, parallel_download,
    fetch_liked_authors, ensure_logged_in, _get_browser_context,
    sanitize_dirname,
    BASE_DIR, DEFAULT_WORKERS, COOKIE_FILE,
)

PROJECT_DIR = Path(__file__).resolve().parents[1]
LEGACY_DB_PATH = PROJECT_DIR / "ks_manager.db"
DEFAULT_DB_PATH = PROJECT_DIR / "data" / "ks_manager.db"
DB_PATH = os.getenv("KS_DB_PATH") or str(LEGACY_DB_PATH if LEGACY_DB_PATH.is_file() else DEFAULT_DB_PATH)

# 全局停止信号：Web 层点"停止"时 set，提取/下载循环检查到就中断
task_stop_event = threading.Event()


def request_task_stop():
    """请求停止当前任务"""
    task_stop_event.set()


def reset_task_stop():
    """任务开始前重置停止信号"""
    task_stop_event.clear()


def is_task_stopped():
    return task_stop_event.is_set()


# ========== Chrome 调试端口自动管理 ==========

CHROME_PATH = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
CHROME_DEBUG_USER_DATA = r"C:\temp\chrome-debug"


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


def ensure_chrome_debug(port=9222):
    """确保 Chrome 调试端口已启动；未启动则自动启动。返回是否就绪。"""
    if port <= 0:
        return True  # 未指定端口，走 launch 模式
    if is_port_open(port):
        return True  # 已在运行
    if not os.path.exists(CHROME_PATH):
        print(f"❌ 未找到 Chrome: {CHROME_PATH}")
        return False
    os.makedirs(CHROME_DEBUG_USER_DATA, exist_ok=True)
    try:
        options = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
        if os.name == "nt":
            options["creationflags"] = 0x00000008
        else:
            options["start_new_session"] = True
        subprocess.Popen(
            [CHROME_PATH, f"--remote-debugging-port={port}",
             f"--user-data-dir={CHROME_DEBUG_USER_DATA}"], **options
        )
    except Exception as e:
        print(f"❌ 启动 Chrome 失败: {e}")
        return False
    print(f"🔧 检测到调试端口 {port} 未启动，已自动启动 Chrome...")
    # 等待端口就绪
    for i in range(20):
        time.sleep(1)
        if is_port_open(port):
            time.sleep(2)  # 再等2秒确保 DevTools 完全就绪
            print(f"✅ Chrome 调试端口 {port} 已就绪")
            return True
    print(f"❌ Chrome 调试端口启动超时")
    return False


def _find_available_port(start=9223, end=9300):
    """找一个可用端口"""
    for port in range(start, end):
        if not is_port_open(port):
            return port
    return start


def kill_chrome_on_port(port):
    """杀掉占用指定调试端口的 Chrome 主进程（只杀带 --remote-debugging-port 的，不杀日常 Chrome）"""
    try:
        result = subprocess.run(
            ['powershell', '-NoProfile', '-Command',
             f"Get-CimInstance Win32_Process -Filter \"Name='chrome.exe'\" | "
             f"Where-Object {{ $_.CommandLine -match 'remote-debugging-port={port}' -and "
             f"$_.CommandLine -notmatch '--type=' }} | "
             f"ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force; Write-Output $_.ProcessId }}"],
            capture_output=True, text=True, timeout=10
        )
        pids = result.stdout.strip()
        if pids:
            print(f"🔪 已杀掉端口 {port} 的旧 Chrome 进程 (PID: {pids})")
            # 等待端口释放
            for _ in range(10):
                time.sleep(1)
                if not is_port_open(port):
                    return True
        return False
    except Exception as e:
        print(f"⚠️ 杀进程失败: {e}")
        return False


def connect_chrome_cdp(p, cdp_port, headless=False, cookie_str=""):
    """带超时检测的 CDP 连接。

    若端口被其他工具占用（如 Chrome MCP），杀掉旧进程后重启 Chrome 用同一端口。
    返回 (browser, context, actual_port)
    """
    # 非 CDP 模式，走 launch
    if not cdp_port:
        browser, context = _get_browser_context(p, 0, headless, cookie_str)
        return browser, context, 0

    # 端口开着 → 尝试短超时连接，检测是否被占用
    if is_port_open(cdp_port):
        print(f"🔗 连接 Chrome (端口 {cdp_port})...")
        try:
            browser = p.chromium.connect_over_cdp(
                f"http://127.0.0.1:{cdp_port}", timeout=8000)
            context = browser.contexts[0] if browser.contexts else browser.new_context()
            return browser, context, cdp_port
        except Exception:
            print(f"⚠️ 端口 {cdp_port} 被占用（可能被其他工具连接），杀掉旧进程后重启...")
            kill_chrome_on_port(cdp_port)

    # 启动新 Chrome 实例
    new_port = _find_available_port(cdp_port if cdp_port else 9222)
    user_data = CHROME_DEBUG_USER_DATA
    os.makedirs(user_data, exist_ok=True)
    try:
        subprocess.Popen(
            [CHROME_PATH, f"--remote-debugging-port={new_port}",
             f"--user-data-dir={user_data}"],
            creationflags=0x00000008
        )
    except Exception as e:
        print(f"❌ 启动 Chrome 失败: {e}")
        raise
    print(f"🔧 已启动新 Chrome (端口 {new_port}, 数据目录 {user_data})")
    print(f"   首次使用需在新浏览器中登录快手，登录后自动复用")

    # 等待端口就绪
    for i in range(20):
        time.sleep(1)
        if is_port_open(new_port):
            time.sleep(2)
            break
    else:
        raise Exception(f"Chrome 端口 {new_port} 启动超时")

    browser = p.chromium.connect_over_cdp(
        f"http://127.0.0.1:{new_port}", timeout=15000)
    context = browser.contexts[0] if browser.contexts else browser.new_context()
    return browser, context, new_port


# ========== Clash 自动换IP ==========

def _clash_headers():
    secret = get_config("clash_api_secret", "")
    h = {"Content-Type": "application/json"}
    if secret:
        h["Authorization"] = f"Bearer {secret}"
    return h


def _clash_url(path):
    base = get_config("clash_api_url", "http://127.0.0.1:9090").rstrip("/")
    return f"{base}{path}"


def clash_switch_proxy():
    """切换 Clash 代理到下一个节点，返回是否成功"""
    import requests as req
    try:
        # 获取/确定 selector
        selector = get_config("clash_selector", "")
        if not selector:
            resp = req.get(_clash_url("/proxies"), headers=_clash_headers(), timeout=5)
            proxies = resp.json().get("proxies", {})
            for name, info in proxies.items():
                if info.get("type") == "Selector":
                    selector = name
                    break
            if not selector:
                print("   ⚠️ Clash: 未找到 Selector 代理组")
                return False
            set_config("clash_selector", selector)

        # 获取当前节点和全部节点
        resp = req.get(_clash_url(f"/proxies/{selector}"), headers=_clash_headers(), timeout=5)
        data = resp.json()
        current = data.get("now", "")
        all_nodes = data.get("all", [])
        if not all_nodes:
            print("   ⚠️ Clash: 代理组无节点")
            return False

        # 选下一个可用节点（跳过 DIRECT/REJECT/PASS/当前）
        skip = {"DIRECT", "REJECT", "PASS", current}
        usable = [n for n in all_nodes if n not in skip]
        if not usable:
            print("   ⚠️ Clash: 无可切换的节点")
            return False
        # 尽量按顺序切换
        try:
            idx = all_nodes.index(current)
            next_node = None
            candidates = list(range(idx + 1, len(all_nodes))) + list(range(0, idx))
            for i in candidates:
                if all_nodes[i] not in skip:
                    next_node = all_nodes[i]
                    break
            if not next_node:
                next_node = usable[0]
        except ValueError:
            next_node = usable[0]

        # 切换
        resp = req.put(_clash_url(f"/proxies/{selector}"),
                       headers=_clash_headers(), json={"name": next_node}, timeout=5)
        if resp.status_code in (200, 204):
            print(f"   🔄 Clash 切换节点: {current} → {next_node}")
            time.sleep(3)  # 等待新节点生效
            return True
        else:
            print(f"   ⚠️ Clash 切换失败: HTTP {resp.status_code}")
            return False
    except Exception as e:
        print(f"   ⚠️ Clash API 调用失败: {e}")
        return False


# ========== SQLite 数据库管理 ==========

def init_db():
    """初始化数据库（不存在则创建表，旧库自动迁移加列）"""
    if DB_PATH == str(DEFAULT_DB_PATH):
        DEFAULT_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS authors (
        id TEXT PRIMARY KEY,
        name TEXT,
        favorite INTEGER DEFAULT 0,
        first_seen TEXT,
        last_checked TEXT,
        downloaded_count INTEGER DEFAULT 0,
        created_at TEXT,
        tags TEXT,
        author_type TEXT,
        photo_count INTEGER DEFAULT 0,
        video_count INTEGER DEFAULT 0,
        folder_size INTEGER DEFAULT 0,
        folder_path TEXT,
        need_confirm INTEGER DEFAULT 0,
        works_count INTEGER DEFAULT 0
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS works (
        work_id TEXT PRIMARY KEY,
        author_id TEXT,
        work_type TEXT,
        downloaded_at TEXT,
        file_path TEXT
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS tags_config (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL,
        color TEXT DEFAULT '#00d4ff',
        created_at TEXT
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS types_config (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL,
        color TEXT DEFAULT '#27ae60',
        created_at TEXT
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS system_config (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TEXT
    )""")
    # 插入默认标签和类型
    now = datetime.now().isoformat()
    # 默认配置
    default_configs = [
        ("liked_update_days", "7"),  # 博主超过N天没更新才重新提取
        ("tracking_update_days", "7"),
        ("random_update_account_id", ""),  # 当前随机增量更新绑定的快手主页 ID
        ("random_update_warmup_enabled", "1"),  # 随机更新时随机浏览少量作品
        ("random_update_warmup_count", "2"),
        ("random_update_warmup_seconds", "20"),
        ("random_update_auto_like", "1"),  # 每位博主最多点赞一次
        ("random_update_like_min", "1"),
        ("random_update_like_max", "2"),
        ("random_update_auto_follow", "0"),  # 新增关注动作默认关闭
        ("works_confirm_threshold", "400"),  # 作品数超过此值需人工确认
        ("task_retention_days", "30"),  # 已结束任务记录保留天数，0=不自动清理
        ("clash_api_url", "http://127.0.0.1:9090"),  # Clash API地址
        ("clash_api_secret", ""),  # Clash API密钥(可选)
        ("clash_selector", ""),  # Clash代理选择器名称(空=自动检测)
        ("clash_auto_switch", "1"),  # 风控时自动换IP
        # 防风控延迟参数（秒）- 可在Web /settings 调整探索风控边界
        ("delay_page_min", "5"),    # 作品翻页最小延迟
        ("delay_page_max", "10"),   # 作品翻页最大延迟
        ("delay_author_min", "8"),  # 博主间最小延迟
        ("delay_author_max", "15"), # 博主间最大延迟
        ("delay_liked_min", "3"),   # 喜欢列表翻页最小延迟
        ("delay_liked_max", "6"),   # 喜欢列表翻页最大延迟
    ]
    for key, val in default_configs:
        c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES (?, ?, ?)", (key, val, now))
    default_tags = [("颜值", "#e91e63"), ("游戏", "#9c27b0"), ("美食", "#ff5722"),
                    ("风景", "#4caf50"), ("音乐", "#00bcd4"), ("舞蹈", "#ff9800")]
    default_types = [("颜值博主", "#e91e63"), ("游戏博主", "#9c27b0"),
                     ("美食博主", "#ff5722"), ("生活博主", "#4caf50")]
    for name, color in default_tags:
        c.execute("INSERT OR IGNORE INTO tags_config (name, color, created_at) VALUES (?, ?, ?)", (name, color, now))
    for name, color in default_types:
        c.execute("INSERT OR IGNORE INTO types_config (name, color, created_at) VALUES (?, ?, ?)", (name, color, now))
    # 迁移：为旧数据库添加新列
    c.execute("PRAGMA table_info(authors)")
    existing_cols = {row[1] for row in c.fetchall()}
    new_cols = {
        "created_at": "TEXT",
        "tags": "TEXT",
        "author_type": "TEXT",
        "photo_count": "INTEGER DEFAULT 0",
        "video_count": "INTEGER DEFAULT 0",
        "folder_size": "INTEGER DEFAULT 0",
        "folder_path": "TEXT",
        "need_confirm": "INTEGER DEFAULT 0",
        "works_count": "INTEGER DEFAULT 0",
    }
    for col, col_type in new_cols.items():
        if col not in existing_cols:
            c.execute(f"ALTER TABLE authors ADD COLUMN {col} {col_type}")
    conn.commit()
    conn.close()


def get_download_root():
    configured = get_config("download_root")
    return os.path.expanduser(configured) if configured else BASE_DIR


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def record_author(author_id, name=""):
    """记录博主（不存在则插入）"""
    conn = get_db()
    c = conn.cursor()
    c.execute("INSERT OR IGNORE INTO authors (id, name, first_seen) VALUES (?, ?, ?)",
              (author_id, name, datetime.now().isoformat()))
    if name:
        c.execute("UPDATE authors SET name = ? WHERE id = ? AND (name IS NULL OR name = '' OR name = '(未知)')",
                  (name, author_id))
    conn.commit()
    conn.close()


def set_favorite(author_id, favorite=True):
    """标记/取消标记特别喜欢"""
    conn = get_db()
    c = conn.cursor()
    fav = 1 if favorite else 0
    c.execute("UPDATE authors SET favorite = ? WHERE id = ?", (fav, author_id))
    if c.rowcount == 0:
        # 博主不在数据库，自动添加
        c.execute("INSERT INTO authors (id, name, favorite, first_seen) VALUES (?, '', ?, ?)",
                  (author_id, fav, datetime.now().isoformat()))
    conn.commit()
    conn.close()
    action = "⭐ 标记" if favorite else "取消标记"
    print(f"✅ {action} {author_id}")


def delete_author(author_id):
    """删除博主及其作品记录（不删本地文件）"""
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM works WHERE author_id = ?", (author_id,))
    works_deleted = c.rowcount
    c.execute("DELETE FROM authors WHERE id = ?", (author_id,))
    author_deleted = c.rowcount
    conn.commit()
    conn.close()
    print(f"✅ 删除博主 {author_id} (authors={author_deleted}, works={works_deleted})")
    return author_deleted > 0


def list_authors():
    """列出所有博主"""
    conn = get_db()
    c = conn.cursor()
    c.execute("""SELECT id, name, favorite, downloaded_count, last_checked,
                        photo_count, video_count, folder_size, tags, author_type
                 FROM authors ORDER BY favorite DESC, downloaded_count DESC""")
    rows = c.fetchall()
    conn.close()

    if not rows:
        print("📭 暂无博主记录")
        return

    fav_count = sum(1 for r in rows if r["favorite"])
    total_photos = sum(r["photo_count"] for r in rows)
    total_videos = sum(r["video_count"] for r in rows)
    total_size = sum(r["folder_size"] for r in rows)

    print(f"\n{'='*100}")
    print(f"📋 博主列表 (共{len(rows)}个, {fav_count}个特别喜欢)")
    print(f"   总图片: {total_photos} | 总视频: {total_videos} | 总大小: {format_size(total_size)}")
    print(f"{'='*100}")
    print(f"{'':>2} {'ID':<22} {'昵称':<15} {'图':>4} {'视':>4} {'大小':>10} {'标签':<10} {'最后检查'}")
    print(f"{'-'*100}")
    for r in rows:
        fav = "⭐" if r["favorite"] else "  "
        name = r["name"] or "(未知)"
        last = r["last_checked"][:19] if r["last_checked"] else "从未"
        size = format_size(r["folder_size"]) if r["folder_size"] else "0 B"
        tags = r["tags"] or ""
        print(f"{fav} {r['id']:<22} {name:<15} {r['photo_count']:>4} {r['video_count']:>4} {size:>10} {tags:<10} {last}")
    print(f"{'-'*100}")


def get_downloaded_work_ids(author_id):
    """获取博主已下载的作品ID集合"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT work_id FROM works WHERE author_id = ?", (author_id,))
    ids = {row[0] for row in c.fetchall()}
    conn.close()
    return ids


def record_works_from_download(download_items):
    """从下载结果记录到works表（检查文件是否存在判断成功）"""
    conn = get_db()
    c = conn.cursor()
    now = datetime.now().isoformat()
    recorded = 0
    for item in download_items:
        # 检查文件是否存在（判断是否下载成功）
        if os.path.exists(item["filepath"]) and os.path.getsize(item["filepath"]) > 0:
            c.execute("""INSERT OR REPLACE INTO works
                         (work_id, author_id, work_type, downloaded_at, file_path)
                         VALUES (?, ?, ?, ?, ?)""",
                      (item["video_id"], item["profile_id"], item["type"], now, item["filepath"]))
            recorded += 1
    # 更新博主的downloaded_count
    if download_items:
        author_id = download_items[0]["profile_id"]
        c.execute("""UPDATE authors SET downloaded_count =
                     (SELECT COUNT(DISTINCT work_id) FROM works WHERE author_id = ?)
                     WHERE id = ?""", (author_id, author_id))
    conn.commit()
    conn.close()
    return recorded


def update_last_checked(author_id):
    """更新博主最后检查时间"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET last_checked = ? WHERE id = ?",
              (datetime.now().isoformat(), author_id))
    conn.commit()
    conn.close()


def get_last_checked(author_id):
    """获取博主最后检查时间 (ISO字符串或None)"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT last_checked FROM authors WHERE id = ?", (author_id,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else None


def get_config(key, default=None):
    """获取系统配置"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT value FROM system_config WHERE key = ?", (key,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else default


def set_config(key, value):
    """设置系统配置"""
    conn = get_db()
    c = conn.cursor()
    c.execute("INSERT OR REPLACE INTO system_config (key, value, updated_at) VALUES (?, ?, ?)",
              (key, str(value), datetime.now().isoformat()))
    conn.commit()
    conn.close()


def author_needs_update(author_id):
    """检查博主是否需要更新：数据库中不存在 或 超过P天没更新"""
    p_days = int(get_config("liked_update_days", "7"))
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT last_checked FROM authors WHERE id = ?", (author_id,))
    row = c.fetchone()
    conn.close()

    if not row:
        return True  # 数据库中不存在，需要更新

    last_checked = row[0]
    if not last_checked:
        return True  # 没有记录检查时间，需要更新

    try:
        last_dt = datetime.fromisoformat(last_checked)
        days_passed = (datetime.now() - last_dt).days
        return days_passed >= p_days
    except:
        return True  # 时间解析失败，需要更新


def get_favorite_authors():
    """获取所有特别喜欢的博主ID列表"""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT id FROM authors WHERE favorite = 1 ORDER BY last_checked ASC")
    rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]


def mark_need_confirm(author_id, works_count):
    """标记博主为待人工确认（作品数超阈值）"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET need_confirm = 1, works_count = ? WHERE id = ?",
              (works_count, author_id))
    if c.rowcount == 0:
        c.execute("INSERT INTO authors (id, need_confirm, works_count, first_seen) VALUES (?, 1, ?, ?)",
                  (author_id, works_count, datetime.now().isoformat()))
    conn.commit()
    conn.close()


def clear_need_confirm(author_id):
    """清除待确认标记"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET need_confirm = 0 WHERE id = ?", (author_id,))
    conn.commit()
    conn.close()


def clear_last_checked(author_id):
    """清除博主的最后检查时间 (last_checked 设为 NULL)"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET last_checked = NULL WHERE id = ?", (author_id,))
    conn.commit()
    conn.close()


def get_pending_authors():
    """获取所有待人工确认的博主"""
    conn = get_db()
    c = conn.cursor()
    c.execute("""SELECT id, name, works_count, last_checked, first_seen
                 FROM authors WHERE need_confirm = 1
                 ORDER BY works_count DESC""")
    rows = c.fetchall()
    conn.close()
    return rows


# ========== 扫描录入 ==========

MEDIA_EXTS = ('.jpg', '.jpeg', '.png', '.webp', '.mp4', '.mov', '.avi')
PHOTO_EXTS = ('.jpg', '.jpeg', '.png', '.webp')
VIDEO_EXTS = ('.mp4', '.mov', '.avi')


def format_size(size_bytes):
    """格式化文件大小"""
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    elif size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MB"
    else:
        return f"{size_bytes / (1024 * 1024 * 1024):.2f} GB"


def update_author_stats(author_id, author_name=""):
    """扫描单个博主文件夹，更新统计字段 (photo_count/video_count/folder_size/folder_path/downloaded_count)"""
    if author_name:
        dir_name = sanitize_dirname(f"{author_name} {author_id}")
    else:
        dir_name = author_id
    user_dir = os.path.join(get_download_root(), dir_name)
    if not os.path.isdir(user_dir):
        return False

    files = os.listdir(user_dir)
    media_files = [f for f in files if f.lower().endswith(MEDIA_EXTS)]
    photo_count = sum(1 for f in media_files if f.lower().endswith(PHOTO_EXTS))
    video_count = sum(1 for f in media_files if f.lower().endswith(VIDEO_EXTS))

    folder_size = 0
    for f in files:
        fp = os.path.join(user_dir, f)
        if os.path.isfile(fp):
            try:
                folder_size += os.path.getsize(fp)
            except OSError:
                pass

    conn = get_db()
    conn.execute("""UPDATE authors SET
                    photo_count = ?, video_count = ?,
                    folder_size = ?, folder_path = ?,
                    downloaded_count = ?
                    WHERE id = ?""",
                 (photo_count, video_count, folder_size, user_dir,
                  photo_count + video_count, author_id))
    conn.commit()
    conn.close()
    return True


def scan_and_import(base_dir):
    """扫描 base_dir 下的博主文件夹，录入到数据库"""
    print(f"\n{'='*60}")
    print(f"📁 扫描已有下载文件夹")
    print(f"   扫描目录: {base_dir}")
    print(f"{'='*60}")

    results = []
    skipped = 0

    for root, dirs, files in os.walk(base_dir):
        # 跳过根目录本身
        if os.path.normpath(root) == os.path.normpath(base_dir):
            continue

        media_files = [f for f in files if f.lower().endswith(MEDIA_EXTS)]

        # 博主文件夹判断：有媒体文件 或 有同名txt
        folder_name = os.path.basename(root)
        has_same_name_txt = any(
            os.path.splitext(f)[0] == folder_name
            for f in files if f.lower().endswith('.txt')
        )

        if not media_files and not has_same_name_txt:
            continue

        # 跳过非博主文件夹（如只有 .py .json .dat 的）
        if not media_files and not has_same_name_txt:
            skipped += 1
            continue

        # 解析文件夹名: "快手名 快手ID" 或纯ID
        if ' ' in folder_name:
            parts = folder_name.rsplit(' ', 1)
            name, author_id = parts[0], parts[1]
        else:
            name = ''
            author_id = folder_name

        # 跳过无效ID（如 "下载"、"TEXT" 等分类文件夹里恰好有媒体文件的情况）
        if author_id in ('TEXT', '下载', '下载诊断'):
            skipped += 1
            continue

        # 统计
        photo_count = sum(1 for f in media_files if f.lower().endswith(PHOTO_EXTS))
        video_count = sum(1 for f in media_files if f.lower().endswith(VIDEO_EXTS))

        # 文件夹大小
        folder_size = 0
        for f in files:
            fp = os.path.join(root, f)
            if os.path.isfile(fp):
                try:
                    folder_size += os.path.getsize(fp)
                except OSError:
                    pass

        # 目录修改时间仅作为归档目录时间，博主收录时间单独记录。
        mtime = os.path.getmtime(root)
        created_at = datetime.fromtimestamp(mtime).isoformat()
        first_seen = datetime.now().isoformat()

        results.append({
            'author_id': author_id,
            'name': name,
            'photo_count': photo_count,
            'video_count': video_count,
            'total_count': photo_count + video_count,
            'folder_size': folder_size,
            'folder_path': root,
            'created_at': created_at,
            'first_seen': first_seen,
        })

    # 写入数据库
    conn = get_db()
    c = conn.cursor()
    imported = 0
    updated = 0

    for r in results:
        c.execute("SELECT id, created_at, name FROM authors WHERE id = ?", (r['author_id'],))
        existing = c.fetchone()

        if existing:
            # 已存在：更新统计信息，保留 created_at 和手动维护的字段(tags/author_type)
            old_name = existing["name"] if existing["name"] else r['name']
            c.execute("""UPDATE authors SET
                        name = ?, photo_count = ?, video_count = ?,
                        folder_size = ?, folder_path = ?,
                        downloaded_count = ?
                        WHERE id = ?""",
                      (old_name, r['photo_count'], r['video_count'],
                       r['folder_size'], r['folder_path'],
                       r['total_count'], r['author_id']))
            updated += 1
        else:
            # 新增
            c.execute("""INSERT INTO authors
                        (id, name, first_seen, created_at, photo_count, video_count,
                         downloaded_count, folder_size, folder_path)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                      (r['author_id'], r['name'], r['first_seen'], r['created_at'],
                       r['photo_count'], r['video_count'], r['total_count'],
                       r['folder_size'], r['folder_path']))
            imported += 1

    conn.commit()
    conn.close()

    # 打印结果
    print(f"\n📊 扫描结果:")
    print(f"   新增博主: {imported} 个")
    print(f"   更新博主: {updated} 个")
    print(f"   跳过: {skipped} 个非博主文件夹")
    print(f"   总计: {imported + updated} 个博主")

    if results:
        total_photos = sum(r['photo_count'] for r in results)
        total_videos = sum(r['video_count'] for r in results)
        total_size = sum(r['folder_size'] for r in results)
        print(f"\n   总图片: {total_photos} 张")
        print(f"   总视频: {total_videos} 个")
        print(f"   总大小: {format_size(total_size)}")

    print(f"\n{'='*60}")
    return results


# ========== 增量下载 ==========

def extract_work_date(url):
    """从快手作品URL中提取发布时间，返回 'YYYY-MM-DD' 字符串。

    快手作品URL形如 .../upic/2026/07/25/19/... ，其中 2026/07/25 为上传日期。
    返回 '' 表示无法识别。
    """
    m = re.search(r'/upic/(\d{4})/(\d{2})/(\d{2})/', url)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    return ""


def fetch_works_via_api(page, author_id, max_count=0, since=""):
    """通过 profile/public API 一次性获取博主所有作品的URL（支持翻页）

    返回: (works, author_name, works_count)
      works = [{work_id, work_type, img_urls, play_url, like_count}, ...]
      works_count = 博主总作品数(来自DOM)
      max_count > 0 时: 若 DOM 作品数 > max_count，不翻页直接返回空列表(用于跳过超量博主)
      since: 'YYYY-MM-DD' 只提取该日期之后的作品；因列表按时间倒序，
             遇到早于 since 的作品即停止翻页（后续更旧，无需再翻）
    """
    # 先导航到博主主页（确保cookie和上下文正确）
    page.goto(f"https://live.kuaishou.com/profile/{author_id}", wait_until="domcontentloaded", timeout=30000)
    page.wait_for_timeout(2000)

    # 从 DOM 拿总作品数
    works_count_dom = 0
    try:
        works_count_dom = int(page.evaluate("""() => {
            const m = document.body.innerText.match(/(\\d+)\\s*作品/);
            return m ? parseInt(m[1]) : 0;
        }""") or 0)
    except Exception:
        pass

    # 超阈值: 不翻页，直接返回空列表
    if max_count > 0 and works_count_dom > max_count:
        return [], "", works_count_dom

    all_works = []
    author_name = ""
    pcursor = ""

    while True:
        if is_task_stopped():
            print("   ⏹️ 收到停止信号，中断翻页")
            break
        result = page.evaluate("""async (params) => {
            try {
                const resp = await fetch(
                    `https://live.kuaishou.com/live_api/profile/public?principalId=${params.authorId}&privacy=public&count=30&hasMore=true&pcursor=${params.pcursor}`,
                    {credentials: 'include'}
                );
                const data = await resp.json();
                return JSON.stringify(data);
            } catch(e) {
                return 'ERROR: ' + e.message;
            }
        }""", {"authorId": author_id, "pcursor": pcursor})

        if result.startswith('ERROR'):
            print(f"   ⚠️ fetch失败: {result}")
            break

        data = json.loads(result)
        d = data.get('data', {})

        if d.get('result') != 1:
            err_code = d.get('result')
            print(f"   ⚠️ API返回失败: result={err_code}")
            if err_code == 2:
                # result=2 通常是IP风控
                # 优先：Clash 自动换IP（如果启用）
                switched = False
                if get_config("clash_auto_switch", "1") == "1":
                    print(f"   🚫 疑似IP风控(result=2)，尝试 Clash 自动换IP...")
                    switched = clash_switch_proxy()
                if switched:
                    wait_sec = 5
                else:
                    wait_sec = random.randint(60, 90)
                    print(f"   🚫 风控，暂停 {wait_sec}秒 后重试...")
                    print(f"   💡 建议：换IP(VPN/代理)后继续，或等风控解除")
                page.wait_for_timeout(wait_sec * 1000)
                # 重试一次
                result = page.evaluate("""async (params) => {
                    try {
                        const resp = await fetch(
                            `https://live.kuaishou.com/live_api/profile/public?principalId=${params.authorId}&privacy=public&count=30&hasMore=true&pcursor=${params.pcursor}`,
                            {credentials: 'include'}
                        );
                        const data = await resp.json();
                        return JSON.stringify(data);
                    } catch(e) { return 'ERROR: ' + e.message; }
                }""", {"authorId": author_id, "pcursor": pcursor})
                if result.startswith('ERROR'):
                    print(f"   ❌ 重试失败: {result}")
                    break
                data = json.loads(result)
                d = data.get('data', {})
                if d.get('result') != 1:
                    print(f"   ❌ 重试仍失败: result={d.get('result')}，跳过此博主 (下次自动重试)")
                    return [], "", -1  # -1 = 风控失败，不更新 last_checked
                print(f"   ✅ 重试成功 (换IP后恢复)")
            else:
                break

        items = d.get('list', [])
        if not items:
            break

        stop_paging = False
        for item in items:
            work_id = item.get('id', '')
            work_type = item.get('workType', 'unknown')
            img_urls = item.get('imgUrls', []) or []
            play_url = item.get('playUrl', '') or ''
            poster = item.get('poster', '') or ''
            author = item.get('author', {})
            if not author_name:
                author_name = author.get('name', '')
            counts = item.get('counts', {})
            like_count = counts.get('like', 0) if isinstance(counts, dict) else 0

            # 提取作品发布时间 (从视频/封面/图片URL路径里解析)
            work_date = extract_work_date(play_url) or extract_work_date(poster)
            if not work_date:
                for u in img_urls:
                    work_date = extract_work_date(u)
                    if work_date:
                        break

            # 时间过滤: 作品早于 since 则停止翻页 (列表按时间倒序，后面更旧)
            if since and work_date and work_date < since:
                stop_paging = True
                break

            if img_urls or play_url:
                all_works.append({
                    'work_id': work_id,
                    'work_type': work_type,
                    'img_urls': img_urls,
                    'play_url': play_url,
                    'author_name': author_name,
                    'like_count': like_count,
                    'work_date': work_date,
                })

        if stop_paging:
            print(f"   ⏹️ 遇到早于 {since} 的作品，停止翻页 (已收集{len(all_works)}个)")
            break

        # 翻页
        pcursor = d.get('pcursor', '')
        if not pcursor or pcursor == 'no_more':
            break

        # 随机延迟防风控（可配置）
        d_min = int(get_config("delay_page_min", "5"))
        d_max = int(get_config("delay_page_max", "10"))
        delay_ms = random.randint(d_min * 1000, d_max * 1000)
        print(f"   📄 翻页: 累计{len(all_works)}个作品 (等待{delay_ms}ms)")
        page.wait_for_timeout(delay_ms)

    # 优先用 DOM 的作品数，拿不到则用实际获取数
    final_count = works_count_dom if works_count_dom > 0 else len(all_works)
    return all_works, author_name, final_count


def incremental_download(author_ids, cookie_str, cdp_port=0, headless=False,
                         workers=DEFAULT_WORKERS, delay=1.5):
    """增量下载：通过API直接获取URL，不需要逐个打开视频页"""
    # 作品数超阈值的博主标记待确认，不下载
    confirm_threshold = int(get_config("works_confirm_threshold", "400"))

    print(f"\n{'='*60}")
    print(f"🚀 增量下载模式 (API直取URL)")
    print(f"   博主数: {len(author_ids)}")
    print(f"   CDP端口: {cdp_port or '未使用(启动新浏览器)'}")
    print(f"   待确认阈值: 作品数 > {confirm_threshold}")
    print(f"{'='*60}")

    with sync_playwright() as p:
        browser, context, actual_port = connect_chrome_cdp(p, cdp_port, headless, cookie_str)
        page = context.new_page()

        # 检查登录
        page.goto("https://live.kuaishou.com", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(3000)
        if not ensure_logged_in(page):
            print("❌ 未登录，请先在浏览器里登录快手")
            if not cdp_port:
                browser.close()
            return False

        print("✅ 已登录")

        # 阶段1: 通过API获取所有博主的作品URL + 过滤已下载
        print(f"\n📡 阶段1: 通过API获取作品URL...")
        all_download_items = []
        total_new = 0
        total_skip = 0
        pending_count = 0

        for idx, author_id in enumerate(author_ids, 1):
            if is_task_stopped():
                print("\n⏹️ 收到停止信号，中断下载")
                break
            # 博主间随机延迟防风控（第1个不等，可配置）
            if idx > 1:
                a_min = float(get_config("delay_author_min", "8"))
                a_max = float(get_config("delay_author_max", "15"))
                gap = random.uniform(a_min, a_max)
                print(f"   ⏳ 防风控等待 {gap:.1f}秒...")
                page.wait_for_timeout(int(gap * 1000))
            print(f"\n👤 [{idx}/{len(author_ids)}] {author_id}")

            record_author(author_id)

            # 时间门槛: 只提取该博主 last_checked 之后的作品 (增量)
            last_checked = get_last_checked(author_id)
            since = last_checked[:10] if last_checked else ""
            if since:
                print(f"   🕒 增量门槛: 只提取 {since} 之后的作品")

            # 通过API获取所有作品URL（传 max_count 跳过超量博主，不翻页）
            works, author_name, works_count = fetch_works_via_api(page, author_id, max_count=confirm_threshold, since=since)

            # 超阈值: 标记待确认，跳过下载
            if works_count > confirm_threshold:
                mark_need_confirm(author_id, works_count)
                pending_count += 1
                if author_name:
                    record_author(author_id, author_name)
                print(f"   ⚠️ 作品数 {works_count} > {confirm_threshold}，已标记待人工确认，跳过下载")
                print(f"   📋 可在 Web 管理页 → 待确认博主 中处理")
                continue

            if not works:
                if works_count == -1:
                    # 风控失败：跳过后续所有博主，直接开始下载已提取的
                    print(f"   🚫 风控失败，终止提取 (已收集 {len(all_download_items)} 个文件，直接开始下载)")
                    break
                else:
                    print(f"   ⚠️ 无作品或API失败 (作品数={works_count})")
                continue

            # 更新作品数到数据库
            conn = get_db()
            conn.execute("UPDATE authors SET works_count = ? WHERE id = ?", (works_count, author_id))
            conn.commit()
            conn.close()

            # 获取已下载的作品ID
            downloaded = get_downloaded_work_ids(author_id)

            # 创建下载目录
            if author_name:
                dir_name = sanitize_dirname(f"{author_name} {author_id}")
            else:
                dir_name = author_id
            user_dir = os.path.join(get_download_root(), dir_name)
            os.makedirs(user_dir, exist_ok=True)

            new_count = 0
            skip_count = 0

            for work in works:
                work_id = work['work_id']

                if work_id in downloaded:
                    skip_count += 1
                    continue

                new_count += 1

                # 视频作品
                if work['play_url']:
                    filename = f"{work_id}.mp4"
                    filepath = os.path.join(user_dir, filename)
                    all_download_items.append({
                        'type': 'video',
                        'url': work['play_url'],
                        'filepath': filepath,
                        'filename': filename,
                        'profile_id': author_id,
                        'video_id': work_id,
                        'like_count': work['like_count'],
                    })

                # 图片作品
                if work['img_urls']:
                    for img_idx, img_url in enumerate(work['img_urls']):
                        ext = 'webp' if '.webp' in img_url else 'jpg'
                        filename = f"{work_id}_{img_idx + 1}.{ext}"
                        filepath = os.path.join(user_dir, filename)
                        all_download_items.append({
                            'type': 'image',
                            'url': img_url,
                            'filepath': filepath,
                            'filename': filename,
                            'profile_id': author_id,
                            'video_id': work_id,
                            'like_count': work['like_count'],
                        })

            total_new += new_count
            total_skip += skip_count
            print(f"   📦 共{len(works)}作品, 已下载{skip_count}, 新{new_count}")

            if new_count == 0:
                print(f"   ✅ 无新作品")

            update_last_checked(author_id)

            if idx < len(author_ids):
                time.sleep(delay)

        print(f"\n📊 汇总: {total_new}个新作品, 跳过{total_skip}个已下载, {pending_count}个待确认")

        if not all_download_items:
            print("✅ 所有博主均无新作品")
            if not cdp_port:
                browser.close()
            return True

        # 阶段2: 并发下载
        print(f"\n📡 阶段2: 并发下载 ({len(all_download_items)}个文件)...")
        success = parallel_download(all_download_items, cookie_str, workers)

        # 阶段3: 记录下载结果到SQLite
        recorded = record_works_from_download(all_download_items)
        print(f"\n💾 记录 {recorded} 个已下载作品到数据库")

        # 阶段4: 更新本次涉及博主的统计字段 (作品总数/图片/视频/大小)
        involved_ids = []
        seen = set()
        for item in all_download_items:
            if item["profile_id"] not in seen:
                seen.add(item["profile_id"])
                involved_ids.append(item["profile_id"])
        conn = get_db()
        for aid in involved_ids:
            row = conn.execute("SELECT name FROM authors WHERE id = ?", (aid,)).fetchone()
            aname = row["name"] if row and row["name"] else ""
            update_author_stats(aid, aname)
        conn.close()
        print(f"📊 已更新 {len(involved_ids)} 个博主的统计字段")

        if not cdp_port:
            browser.close()

        print(f"\n{'='*60}")
        print(f"✅ 增量下载完成")
        print(f"{'='*60}")
        return success


# ========== liked + 自动标记 ==========

def fetch_liked_authors_smart(cookie_str, my_profile_id, target_count, cdp_port=0, headless=False):
    """智能提取：从喜欢列表提取N个不重复且需要更新的博主

    需要更新 = 数据库中不存在 或 超过P天没更新 (P由系统配置 liked_update_days 控制)
    会自动翻页直到拿够N个或没有更多喜欢作品
    """
    p_days = get_config("liked_update_days", "7")
    print(f"📥 智能提取 {target_count} 个需要更新的博主 (超过{p_days}天未更新或新博主)")
    print(f"🔗 连接 Chrome (调试端口 {cdp_port})...")

    authors = []
    seen = set()
    pcursor = ""
    page_num = 0
    per_page = 12
    scanned = 0
    skipped = 0

    with sync_playwright() as p:
        browser, context, actual_port = connect_chrome_cdp(p, cdp_port, headless, cookie_str)
        page = context.new_page()

        # 导航到用户主页
        page.goto(f"https://live.kuaishou.com/profile/{my_profile_id}",
                  wait_until="domcontentloaded")
        page.wait_for_timeout(3000)
        ensure_logged_in(page)

        # 重新导航回用户主页 (ensure_logged_in 会导航到首页)
        page.goto(f"https://live.kuaishou.com/profile/{my_profile_id}",
                  wait_until="domcontentloaded")
        page.wait_for_timeout(3000)

        # 点击"喜欢"标签
        try:
            like_tab = page.locator("text=喜欢").first
            like_tab.wait_for(state="visible", timeout=5000)
            like_tab.click()
            page.wait_for_timeout(2000)
            print("  📋 已跳转到喜欢列表")
        except Exception as e:
            print(f"  ⚠️ 未找到喜欢标签({e})，继续调API")

        while len(authors) < target_count:
            if is_task_stopped():
                print("  ⏹️ 收到停止信号，中断提取")
                break
            url = (f"https://live.kuaishou.com/live_api/profile/liked"
                   f"?count={per_page}&hasMore=true"
                   f"&principalId={my_profile_id}&privacy=liked")
            if pcursor:
                url += f"&pcursor={pcursor}"

            try:
                data = page.evaluate("""async (url) => {
                    const resp = await fetch(url, {
                        credentials: 'include',
                        headers: {'accept': 'application/json, text/plain, */*'}
                    });
                    return await resp.json();
                }""", url)
            except Exception as e:
                print(f"  ❌ 第{page_num+1}页请求失败: {e}")
                break

            lst = (data.get("data") or {}).get("list", [])
            if not lst:
                result_code = (data.get("data") or {}).get("result")
                if result_code and result_code != 1:
                    print(f"  ❌ API 返回错误码 result={result_code}")
                else:
                    print(f"  📋 第{page_num+1}页无数据，结束")
                break

            for item in lst:
                author = item.get("author", {})
                aid = author.get("id", "")
                aname = author.get("name", "")
                if not aid or aid in seen:
                    continue
                seen.add(aid)
                scanned += 1

                # 检查是否需要更新
                if author_needs_update(aid):
                    authors.append({"id": aid, "name": aname})
                    print(f"  ✅ +{aname}({aid}) [{len(authors)}/{target_count}]")
                    if len(authors) >= target_count:
                        break
                else:
                    skipped += 1

            pcursor = (data.get("data") or {}).get("pcursor", "")
            page_num += 1
            print(f"  📊 第{page_num}页: 扫描{scanned}个, 符合{len(authors)}个, 跳过{skipped}个")

            if not pcursor:
                print(f"  📋 无更多数据，结束")
                break
            # 随机延迟防风控（可配置）
            l_min = int(get_config("delay_liked_min", "3"))
            l_max = int(get_config("delay_liked_max", "6"))
            page.wait_for_timeout(random.randint(l_min * 1000, l_max * 1000))

        if not cdp_port:
            browser.close()

    print(f"\n🔒 浏览器已关闭")
    print(f"✅ 提取 {len(authors)} 个需要更新的博主 (扫描{scanned}个, 跳过{skipped}个)")
    return authors


def liked_and_favorite(cookie_str, my_profile_id, start, end, cdp_port=0, headless=False,
                       auto_favorite=False, auto_download=False, workers=DEFAULT_WORKERS, delay=1.5,
                       smart_filter=False):
    """从喜欢列表提取作者ID + 自动标记 + 可选增量下载

    smart_filter=True 时启用智能过滤: 提取N个不重复且需要更新的博主
    """
    if smart_filter:
        target_count = end - start + 1
        authors = fetch_liked_authors_smart(cookie_str, my_profile_id, target_count,
                                            cdp_port=cdp_port, headless=headless)
    else:
        authors = fetch_liked_authors(cookie_str, my_profile_id, start, end,
                                      headless=headless, cdp_port=cdp_port)

    if not authors:
        print("❌ 未提取到作者")
        return False

    print(f"\n📋 提取到 {len(authors)} 个作者")

    # 记录并自动标记
    # 注意: 这里不更新 last_checked，last_checked 只在真正下载完成后由 incremental_download 更新，
    #       避免"只提取不下载"时误标记导致后续增量门槛跳过老作品。
    for a in authors:
        record_author(a["id"], a["name"])
        if auto_favorite:
            set_favorite(a["id"], True)

    if auto_favorite:
        print(f"✅ 已自动标记 {len(authors)} 个博主为特别喜欢")

    if auto_download:
        print(f"\n🚀 开始增量下载...")
        author_ids = [a["id"] for a in authors]
        return incremental_download(author_ids, cookie_str, cdp_port, headless, workers, delay)

    return True


# ========== 命令行 ==========

def parse_range(range_str):
    """解析范围字符串 '1-30' -> (1, 30)"""
    parts = str(range_str).split("-")
    if len(parts) == 2:
        return int(parts[0]), int(parts[1])
    if len(parts) == 1:
        n = int(parts[0])
        return n, n
    return 1, 30


def load_cookie_str():
    """加载cookie字符串"""
    if os.path.exists(COOKIE_FILE):
        with open(COOKIE_FILE, "r", encoding="utf-8") as f:
            return f.read().strip()
    return ""


def main():
    parser = argparse.ArgumentParser(
        description="快手博主管理 + 增量下载系统",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Chrome 调试端口启动:
  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" --remote-debugging-port=9222 --user-data-dir=C:\\temp\\chrome-debug
        """)

    subparsers = parser.add_subparsers(dest="command")

    # liked 命令
    p_liked = subparsers.add_parser("liked", help="从喜欢列表提取作者ID + 自动标记")
    p_liked.add_argument("--my-id", required=True, help="你的profile ID")
    p_liked.add_argument("--range", default="1-30", help="提取范围, 如 1-30 (默认1-30)")
    p_liked.add_argument("--cdp-port", type=int, default=0, help="Chrome调试端口(推荐9222)")
    p_liked.add_argument("--headless", action="store_true", help="无头模式(不推荐)")
    p_liked.add_argument("--favorite", action="store_true", dest="auto_favorite",
                         help="提取后自动标记为特别喜欢(默认不标记)")
    p_liked.add_argument("--download", action="store_true", help="提取后自动增量下载")
    p_liked.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="并发下载线程数(默认4)")
    p_liked.add_argument("--delay", type=float, default=1.5, help="请求延迟秒数(默认1.5)")
    p_liked.add_argument("--smart-filter", action="store_true", dest="smart_filter",
                         help="智能过滤: 只提取数据库中不存在或超过P天未更新的博主(P在Web配置)")

    # favorite 命令
    p_fav = subparsers.add_parser("favorite", help="标记博主为特别喜欢")
    p_fav.add_argument("author_id", help="博主ID")

    # unfavorite 命令
    p_unfav = subparsers.add_parser("unfavorite", help="取消特别喜欢标记")
    p_unfav.add_argument("author_id", help="博主ID")

    # list 命令
    subparsers.add_parser("list", help="列出所有博主")

    # incremental 命令
    p_inc = subparsers.add_parser("incremental", help="增量下载(只下新作品)")
    p_inc.add_argument("--ids", nargs="*", help="指定博主ID(不指定则下载所有favorite)")
    p_inc.add_argument("--cdp-port", type=int, default=0, help="Chrome调试端口(推荐9222)")
    p_inc.add_argument("--headless", action="store_true", help="无头模式(不推荐)")
    p_inc.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="并发下载线程数(默认4)")
    p_inc.add_argument("--delay", type=float, default=1.5, help="请求延迟秒数(默认1.5)")

    # scan 命令
    p_scan = subparsers.add_parser("scan", help="扫描已有下载文件夹，录入数据库")
    p_scan.add_argument("--dir", help="扫描目录，默认使用配置的下载目录")

    args = parser.parse_args()

    # 初始化数据库
    init_db()

    if args.command == "liked":
        start, end = parse_range(args.range)
        cookie_str = load_cookie_str()
        liked_and_favorite(
            cookie_str, args.my_id, start, end,
            cdp_port=args.cdp_port, headless=args.headless,
            auto_favorite=args.auto_favorite,
            auto_download=args.download,
            workers=args.workers, delay=args.delay,
            smart_filter=args.smart_filter
        )

    elif args.command == "favorite":
        set_favorite(args.author_id, True)

    elif args.command == "unfavorite":
        set_favorite(args.author_id, False)

    elif args.command == "list":
        list_authors()

    elif args.command == "incremental":
        cookie_str = load_cookie_str()
        if args.ids:
            author_ids = args.ids
        else:
            author_ids = get_favorite_authors()
            if not author_ids:
                print("❌ 没有特别喜欢的博主")
                print("   先用 favorite <id> 标记，或用 --ids 指定博主ID")
                return
            print(f"📋 将增量下载 {len(author_ids)} 个特别喜欢的博主")

        incremental_download(
            author_ids, cookie_str,
            cdp_port=args.cdp_port, headless=args.headless,
            workers=args.workers, delay=args.delay
        )

    elif args.command == "scan":
        scan_and_import(args.dir if args.dir is not None else get_download_root())

    else:
        parser.print_help()


if __name__ == "__main__":
    main()
