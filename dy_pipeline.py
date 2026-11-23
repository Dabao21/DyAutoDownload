#!/usr/bin/env python3
"""
抖音作品提取+下载一体化流水线 v2.0
技术方案:
  - 提取阶段: Playwright打开用户主页，从React Fiber树提取defaultDataList获取所有作品数据
  - 下载阶段: 关闭浏览器，用requests并行下载视频和图片
  - 支持视频作品(awemeType=0)和图集作品(awemeType=68)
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
import json
import os
import re
import sys
import time
import threading
import socket
import subprocess
import sqlite3
import requests
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from playwright.sync_api import sync_playwright

BASE_DIR = r"K:\DY autoDownload"
DATA_FILE = os.path.join(BASE_DIR, "dy_data.txt")
DB_PATH = os.path.join(BASE_DIR, "dy_manager.db")
MAX_RETRIES = 3
DEFAULT_WORKERS = 4

# Chrome 调试端口（CDP 模式，连接已有 Chrome 复用登录态）
CHROME_PATH = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
CHROME_DEBUG_USER_DATA = r"C:\temp\douyin-debug"

_progress_lock = threading.RLock()


def init_db():
    """初始化 SQLite 数据库（博主表 + 作品表）"""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS authors (
        author_id TEXT PRIMARY KEY,
        nickname TEXT,
        sec_uid TEXT,
        aweme_count INTEGER DEFAULT 0,
        last_checked INTEGER DEFAULT 0,
        downloaded_count INTEGER DEFAULT 0,
        photo_count INTEGER DEFAULT 0,
        video_count INTEGER DEFAULT 0,
        first_seen TEXT,
        folder_path TEXT,
        created_at TEXT,
        need_confirm INTEGER DEFAULT 0
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS works (
        aweme_id TEXT PRIMARY KEY,
        author_id TEXT,
        aweme_type INTEGER,
        create_time INTEGER,
        downloaded_at TEXT,
        file_path TEXT
    )""")
    c.execute("""CREATE TABLE IF NOT EXISTS system_config (
        key TEXT PRIMARY KEY,
        value TEXT,
        updated_at TEXT
    )""")
    # 迁移：旧表加列
    c.execute("PRAGMA table_info(authors)")
    existing_cols = {row[1] for row in c.fetchall()}
    for col in ("need_confirm", "photo_count", "video_count"):
        if col not in existing_cols:
            c.execute(f"ALTER TABLE authors ADD COLUMN {col} INTEGER DEFAULT 0")
    # 默认配置
    c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES ('skip_downloaded_days', '3', ?)",
              (datetime.now().isoformat(),))
    c.execute("INSERT OR IGNORE INTO system_config (key, value, updated_at) VALUES ('works_confirm_threshold', '500', ?)",
              (datetime.now().isoformat(),))
    conn.commit()
    conn.close()


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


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


def set_author_folder(author_id, folder_path):
    """记录博主的文件夹路径（仅在原记录为空时更新，不覆盖已有）"""
    if not author_id or not folder_path:
        return
    conn = get_db()
    c = conn.cursor()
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
    """下载后把成功（文件存在）的作品写入 works 表，并更新各博主的统计字段"""
    if not download_items:
        return 0
    conn = get_db()
    c = conn.cursor()
    now = datetime.now().isoformat()
    now_ts = int(time.time())  # 最后检查时间 = 本次下载时间（Unix 秒），语义=检查时间
    recorded = 0
    authors = set()   # 本次有成功下载作品的 author_id
    folders = {}      # author_id -> 文件夹路径
    for item in download_items:
        if os.path.exists(item["filepath"]) and os.path.getsize(item["filepath"]) > 0:
            c.execute("""INSERT OR REPLACE INTO works
                         (aweme_id, author_id, aweme_type, create_time, downloaded_at, file_path)
                         VALUES (?,?,?,?,?,?)""",
                      (item["aweme_id"], item["author_id"], item.get("aweme_type", 0),
                       item.get("create_time", 0), now, item["filepath"]))
            recorded += 1
            authors.add(item["author_id"])
            folders[item["author_id"]] = os.path.dirname(item["filepath"])
    # 更新每个博主的统计字段
    for author_id in authors:
        c.execute("UPDATE authors SET downloaded_count = (SELECT COUNT(*) FROM works WHERE author_id=?) WHERE author_id=?",
                  (author_id, author_id))
        # last_checked = 本次下载时间（检查时间语义，而非作品发布时间）
        c.execute("UPDATE authors SET last_checked = ? WHERE author_id=?",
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
        subprocess.Popen(
            [CHROME_PATH, f"--remote-debugging-port={new_port}",
             f"--user-data-dir={user_data}"],
            creationflags=0x00000008
        )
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
    c.execute("UPDATE authors SET need_confirm = 1, aweme_count = ? WHERE author_id = ?",
              (works_count, author_id))
    conn.commit()
    conn.close()


def clear_need_confirm(author_id):
    """清除待确认标记"""
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET need_confirm = 0 WHERE author_id = ?", (author_id,))
    conn.commit()
    conn.close()


def get_pending_authors():
    """获取所有待人工确认的博主"""
    conn = get_db()
    c = conn.cursor()
    c.execute("""SELECT author_id, nickname, aweme_count, last_checked, first_seen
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


def scroll_and_collect(page, max_rounds=10, since=0):
    """滚动收集作品，倒序区遇到 createTime <= since 时提前停止。

    - 置顶作品通过 DOM 的"置顶"标签动态识别，不参与时间门槛。
    - 其余作品按时间倒序，遇到早于 since 即停止（后面更旧，无需继续）。
    """
    all_works = []
    seen_ids = set()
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
        return []

    absorb(result)
    print(f"    📊 初始提取: {len(all_works)} 个作品")

    if stopped or not result.get("hasMore"):
        return all_works

    for round_num in range(1, max_rounds + 1):
        page.evaluate("""() => {
            const c = document.querySelector('.route-scroll-container');
            if (c) c.scrollTop = c.scrollHeight;
            else window.scrollTo(0, document.body.scrollHeight);
        }""")
        page.wait_for_timeout(8000)

        if check_captcha(page):
            print(f"    🔑 检测到验证码，请手动完成验证...")
            if not wait_for_captcha(page):
                print(f"    ⚠️ 验证码等待超时")

        result = extract_works_from_page(page)
        prev_count = len(all_works)
        absorb(result)
        new_count = len(all_works) - prev_count
        print(f"    📊 第{round_num}轮滚动: +{new_count} 个, 共 {len(all_works)} 个")

        if stopped or not result.get("hasMore"):
            if not result.get("hasMore"):
                print(f"    📊 没有更多作品了")
            break

        if new_count == 0:
            no_new_rounds += 1
            if no_new_rounds >= 3:
                print(f"    📊 连续{no_new_rounds}轮无新作品，停止滚动")
                break
            page.wait_for_timeout(4000)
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
        return []

    if check_login_status(page):
        print(f"    ⚠️ 需要登录才能查看喜欢作品")
        if not wait_for_login(page):
            return []

    target_count = end_idx
    all_works = scroll_and_collect_liked(page, target_count)

    if not all_works:
        print(f"    ❌ 未能提取到任何喜欢作品")
        return []

    selected = all_works[start_idx - 1:end_idx]
    print(f"\n    📋 选中第{start_idx}~第{min(end_idx, len(all_works))}个, 共{len(selected)}个作品")

    seen_sec_uids = set()
    unique_authors = []
    for work in selected:
        author = work.get("authorInfo", {})
        sec_uid = author.get("secUid", "")
        if sec_uid and sec_uid not in seen_sec_uids:
            seen_sec_uids.add(sec_uid)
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

    return unique_authors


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
        return []

    if check_login_status(page):
        print(f"    ⚠️ 需要登录才能查看喜欢作品")
        if not wait_for_login(page):
            return []

    new_authors = []
    seen_sec_uids = set()
    seen_aweme_ids = set()
    scanned = 0
    skipped = 0
    no_new_rounds = 0

    page.wait_for_timeout(3000)
    result = extract_liked_works_from_page(page)

    while True:
        if result.get("error"):
            print(f"    ❌ 提取失败: {result['error']}")
            break

        new_works = 0
        for work in result.get("works", []):
            aweme_id = work.get("awemeId", "")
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

    print(f"    👥 提取 {len(new_authors)} 个新博主 (扫描{scanned}个, 跳过{skipped}个已下载)")
    for i, a in enumerate(new_authors, 1):
        print(f"       {i}. {a['nickname']} (来自: {a['fromDesc']})")

    return new_authors


def run_extract(page, user_ids):
    all_user_data = []

    for user_idx, raw_id in enumerate(user_ids, 1):
        print(f"\n{'='*60}")
        print(f"🔍 [{user_idx}/{len(user_ids)}] 提取用户: {raw_id}")
        print(f"{'='*60}")

        sec_uid = resolve_user_id(page, raw_id)
        if not sec_uid:
            print(f"    ❌ 跳过该用户")
            user_data = {"original_id": raw_id, "sec_uid": "", "works": []}
            save_user_data(user_data)
            all_user_data.append(user_data)
            continue

        profile_url = f"https://www.douyin.com/user/{sec_uid}"
        try:
            page.goto(profile_url, wait_until="domcontentloaded", timeout=30000)
            page.wait_for_timeout(8000)
        except Exception as e:
            print(f"    ❌ 主页加载失败: {e}")
            user_data = {"original_id": raw_id, "sec_uid": sec_uid, "works": []}
            save_user_data(user_data)
            all_user_data.append(user_data)
            continue

        if check_login_status(page):
            print(f"    ⚠️ 需要登录才能查看")
            if not wait_for_login(page):
                user_data = {"original_id": raw_id, "sec_uid": sec_uid, "works": []}
                save_user_data(user_data)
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

        # 增量时间门槛：跳过置顶后，倒序区遇到早于 last_checked 的作品即停止滚动
        last_checked = get_last_checked(display_id)

        # 作品数超阈值 → 标记待确认，跳过提取/下载
        confirm_threshold = int(get_config("works_confirm_threshold", "500"))
        if aweme_count > confirm_threshold:
            mark_need_confirm(display_id, aweme_count)
            print(f"    ⚠️ 作品数 {aweme_count} > {confirm_threshold}，已标记待确认，跳过下载")
            user_data = {
                "original_id": display_id,
                "sec_uid": actual_sec_uid,
                "nickname": nickname,
                "unique_id": unique_id,
                "short_id": short_id,
                "aweme_count": aweme_count,
                "works": [],
            }
            save_user_data(user_data)
            all_user_data.append(user_data)
            continue

        if last_checked:
            print(f"    🕒 增量门槛: 只提取 {last_checked} 之后发布的作品")
        works = scroll_and_collect(page, since=last_checked)

        video_count = sum(1 for w in works if w.get("awemeType") == 0)
        image_count = sum(1 for w in works if w.get("awemeType") == 68)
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
        save_user_data(user_data)
        all_user_data.append(user_data)

        print(f"    💾 数据已写入 dy_data.txt")

        if user_idx < len(user_ids):
            wait = 5
            print(f"    ⏳ 等待{wait}秒后处理下一个用户...")
            time.sleep(wait)

    return all_user_data


def download_file(url, filepath, max_retries=MAX_RETRIES, quiet=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36",
        "Referer": "https://www.douyin.com/",
    }

    for attempt in range(1, max_retries + 1):
        try:
            req_headers = dict(headers)
            existing_size = 0
            if os.path.exists(filepath):
                existing_size = os.path.getsize(filepath)
                if existing_size > 0:
                    req_headers["Range"] = f"bytes={existing_size}-"

            resp = requests.get(url, headers=req_headers, timeout=60)

            if resp.status_code == 416:
                if not quiet:
                    print(f"      ⏭️ 跳过(已完整下载)")
                return True

            if resp.status_code not in (200, 206):
                if not quiet:
                    print(f"      ❌ HTTP {resp.status_code}")
                if attempt < max_retries:
                    time.sleep(2 ** attempt)
                    continue
                return False

            content_type = resp.headers.get("Content-Type", "")
            if "text/html" in content_type and not url.endswith(".html"):
                if not quiet:
                    print(f"      ❌ 返回HTML而非文件 (URL可能已过期)")
                if attempt < max_retries:
                    time.sleep(2 ** attempt)
                    continue
                return False

            content_length = len(resp.content)
            if resp.status_code == 206:
                with open(filepath, "ab") as f:
                    f.write(resp.content)
                total = existing_size + content_length
            else:
                with open(filepath, "wb") as f:
                    f.write(resp.content)
                total = content_length

            size_str = f"{total/1048576:.1f}MB" if total > 1048576 else f"{total/1024:.0f}KB"
            if not quiet:
                print(f"      ✅ {size_str}")
            return True

        except requests.exceptions.Timeout:
            if not quiet:
                print(f"      ⚠️ 请求超时(第{attempt}次)")
            if attempt < max_retries:
                time.sleep(2 ** attempt)
            else:
                if os.path.exists(filepath) and os.path.getsize(filepath) == 0:
                    os.remove(filepath)
                return False

        except Exception as e:
            if not quiet:
                print(f"      ⚠️ 第{attempt}次失败: {e}")
            if attempt < max_retries:
                time.sleep(2 ** attempt)
            else:
                if not quiet:
                    print(f"    ❌ 下载失败({max_retries}次重试后): {e}")
                if os.path.exists(filepath) and os.path.getsize(filepath) == 0:
                    os.remove(filepath)
                return False


def build_download_tasks(work, output_dir):
    tasks = []
    aweme_id = work["awemeId"]
    aweme_type = work.get("awemeType", 0)
    desc = sanitize_filename(work.get("desc", ""))

    if aweme_type == 0 and work.get("video"):
        video = work["video"]
        play_addrs = video.get("playAddr", [])
        if play_addrs:
            url = play_addrs[0]
            suffix = f"({aweme_id})" if not desc else f"_{desc[:40]}"
            filename = f"video_{aweme_id}{suffix}.mp4"
            filepath = os.path.join(output_dir, filename)
            tasks.append(("video", url, filepath, filename))

    if aweme_type == 68 and work.get("images"):
        images = work["images"]
        for img in images:
            url_list = img.get("urlList", [])
            download_url_list = img.get("downloadUrlList", [])

            url = ""
            for u in url_list:
                if u and u.endswith(".jpeg"):
                    url = u
                    break
            if not url:
                for u in url_list:
                    if u and ".webp" in u:
                        url = u
                        break
            if not url and url_list:
                url = url_list[0]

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


def parallel_download(all_download_items, workers=DEFAULT_WORKERS):
    if not all_download_items:
        print(f"\n📋 没有需要下载的内容")
        return True

    print(f"\n{'='*60}")
    print(f"⬇️ 并行下载 ({workers} 线程)")
    print(f"{'='*60}")

    pending = []

    for item in all_download_items:
        if os.path.exists(item["filepath"]) and os.path.getsize(item["filepath"]) > 0:
            print(f"  ⏭️ 跳过(已存在): {item['filename']}")
            continue
        pending.append(item)

    if not pending:
        print(f"\n✅ 所有文件已存在，无需下载")
        return True

    print(f"  📋 待下载: {len(pending)} 个文件")

    success_count = 0
    fail_count = 0
    skip_count = 0
    done_count = 0
    total = len(pending)
    start_time = time.time()

    for item in all_download_items:
        if os.path.exists(item["filepath"]) and os.path.getsize(item["filepath"]) > 0:
            skip_count += 1

    if skip_count > 0:
        print(f"  ⏭️ 跳过已存在: {skip_count} 个文件")

    def download_one(item):
        nonlocal success_count, fail_count, done_count
        with _progress_lock:
            started = done_count + 1
            print(f"  ⬇️ [{started}~] {item['filename']}")
        ok = download_file(item["url"], item["filepath"], quiet=True)
        with _progress_lock:
            done_count += 1
            elapsed = time.time() - start_time
            speed = done_count / elapsed if elapsed > 0 else 0
            eta = (total - done_count) / speed if speed > 0 else 0
            eta_str = f"{int(eta//60)}m{int(eta%60)}s" if eta > 60 else f"{int(eta)}s"
            if ok:
                success_count += 1
                size_str = ""
                if os.path.exists(item["filepath"]):
                    sz = os.path.getsize(item["filepath"])
                    size_str = f" ({sz/1048576:.1f}MB)" if sz > 1048576 else f" ({sz/1024:.0f}KB)"
                print(f"  ✅ [{done_count}/{total}] {item['filename']}{size_str} ETA:{eta_str}")
            else:
                fail_count += 1
                print(f"  ❌ [{done_count}/{total}] {item['filename']} ETA:{eta_str}")
        return ok

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(download_one, item): item for item in pending}
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                item = futures[future]
                with _progress_lock:
                    done_count += 1
                    fail_count += 1
                print(f"  ❌ [{done_count}/{total}] {item['filename']}: {e}")

    elapsed = time.time() - start_time
    elapsed_str = f"{int(elapsed//60)}m{int(elapsed%60)}s" if elapsed > 60 else f"{int(elapsed)}s"
    print(f"\n  📊 下载完成: {success_count} 成功, {fail_count} 失败, {skip_count} 跳过 (耗时{elapsed_str})")
    return fail_count == 0


def run_download(user_data, workers=DEFAULT_WORKERS):
    all_download_items = []

    for ud in user_data:
        nickname = ud.get("nickname", "")
        original_id = ud.get("original_id", "")
        unique_id = ud.get("unique_id", "")
        short_id = ud.get("short_id", "")
        works = ud.get("works", [])

        if not works:
            continue

        author_id = unique_id or short_id or original_id

        # 增量过滤：时间门槛 + 已下载作品去重（都来自数据库）
        last_checked = get_last_checked(author_id)
        downloaded = get_downloaded_work_ids(author_id)
        if last_checked:
            print(f"   🕒 增量门槛: 只下载 {last_checked} 之后的作品")
        else:
            print(f"   🕒 首次下载该博主（无时间门槛）")

        # 优先用数据库里记录的文件夹（增量下载到原文件夹，可能在内层）
        user_dir = get_author_folder(author_id)
        if not user_dir:
            # 无记录 → 默认最外层，按 nickname + id 构造；存在则复用，不存在则新建
            douyin_id = unique_id or short_id or original_id
            if nickname and douyin_id:
                dir_name = sanitize_dirname(f"{nickname} {douyin_id}")
            elif nickname:
                dir_name = sanitize_dirname(nickname)
            else:
                dir_name = sanitize_dirname(douyin_id) if douyin_id else sanitize_dirname(author_id[:20])
            user_dir = os.path.join(BASE_DIR, dir_name)
            os.makedirs(user_dir, exist_ok=True)
            set_author_folder(author_id, user_dir)

        print(f"\n👤 {nickname or original_id} ({author_id[:20]}...)")
        print(f"   📁 保存到: {user_dir}")
        print(f"   📦 {len(works)} 个作品")

        skip_old = 0
        skip_done = 0
        for work in works:
            aweme_id = work.get("awemeId", "")
            if not aweme_id:
                continue

            create_time = work.get("createTime", 0)

            # 时间门槛：跳过老作品
            if last_checked and create_time <= last_checked:
                skip_old += 1
                continue
            # 作品级去重：跳过已成功下载的
            if aweme_id in downloaded:
                skip_done += 1
                continue

            tasks = build_download_tasks(work, user_dir)
            for task_type, task_url, task_filepath, task_filename in tasks:
                all_download_items.append({
                    "type": task_type,
                    "url": task_url,
                    "filepath": task_filepath,
                    "filename": task_filename,
                    "author_id": author_id,
                    "aweme_id": aweme_id,
                    "aweme_type": work.get("awemeType", 0),
                    "create_time": create_time,
                })

            aweme_type = work.get("awemeType", 0)
            type_str = "图集" if aweme_type == 68 else "视频"
            img_count = len(work.get("images", []))
            desc = work.get("desc", "")[:30]
            print(f"    📎 {aweme_id} [{type_str}] {desc} {'(' + str(img_count) + '张)' if img_count else ''}")

        if skip_old or skip_done:
            print(f"   ⏭️ 跳过老作品 {skip_old} 个, 已下载 {skip_done} 个")

    print(f"\n📡 共 {len(all_download_items)} 个下载项")
    ok = parallel_download(all_download_items, workers)

    # 下载成功后写库 + 更新 last_checked
    recorded = record_works_from_download(all_download_items)
    if recorded:
        print(f"💾 已记录 {recorded} 个作品到数据库")
    return ok


def load_user_data_from_file(data_file):
    with open(data_file, "r", encoding="utf-8") as f:
        content = f.read()

    match = re.search(r'USER_DATA\s*=\s*(\[.+\])', content, re.DOTALL)
    if not match:
        print(f"❌ 无法从 {data_file} 中解析 USER_DATA")
        sys.exit(1)

    try:
        user_data = json.loads(match.group(1).replace("'", '"'))
    except Exception:
        try:
            user_data = eval(match.group(1))
        except Exception as e:
            print(f"❌ 解析 USER_DATA 失败: {e}")
            sys.exit(1)

    return user_data


def run_auto(user_ids=None, extract_only=False, download_only=False,
             headless=False, workers=DEFAULT_WORKERS,
             from_likes=False, like_range=None, skip_days=0, cdp_port=9222, loop_count=1,
             like_top_count=0):
    print(f"🚀 连接浏览器 (CDP 端口 {cdp_port})...")

    clear_data_file()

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
                if not authors:
                    print(f"   ⚠️ 本轮无新博主，结束循环")
                    break

                user_ids = [a["secUid"] for a in authors]
                print(f"\n🎯 将提取 {len(user_ids)} 个作者的作品")
                batch_data = run_extract(page, user_ids)

                if extract_only:
                    continue
                run_download(batch_data, workers)

            browser.close()
            clear_data_file()
            return True

        # 范围模式 / ID 模式：一轮提取，关闭浏览器后下载
        all_user_data = []
        if from_likes:
            start_idx, end_idx = like_range
            authors = extract_liked_authors(page, start_idx, end_idx)
            if not authors:
                print(f"❌ 未能从喜欢作品中提取到作者")
                browser.close()
                return False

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
            all_user_data = run_extract(page, user_ids)
        else:
            all_user_data = run_extract(page, user_ids)

        browser.close()

    if not all_user_data:
        print(f"❌ 未提取到任何作品")
        return False

    if extract_only:
        print(f"\n✅ 仅提取模式，不执行下载")
        print(f"   数据已保存到: {DATA_FILE}")
        return True

    ok = run_download(all_user_data, workers)
    clear_data_file()
    return ok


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
    auto_p.add_argument("--download-only", action="store_true", help="仅下载(从dy_data.txt读取)")
    auto_p.add_argument("--headless", action="store_true", help="无头模式(不显示浏览器窗口)")
    auto_p.add_argument("--cdp-port", type=int, default=9222, help="Chrome调试端口(默认9222, 0=启动新浏览器)")

    dl_p = sub.add_parser("download", help="仅下载(从数据文件)")
    dl_p.add_argument("--data", default=DATA_FILE, help="数据文件路径")
    dl_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")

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
            print(f"📖 仅下载模式，读取数据: {DATA_FILE}")
            user_data = load_user_data_from_file(DATA_FILE)
            ok = run_download(user_data, workers)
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

    elif args.command == "scan":
        scan_and_import(args.dir)


if __name__ == "__main__":
    main()
