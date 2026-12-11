#!/usr/bin/env python3
"""
快手一体化流水线 v2.0 — 提取 + 下载，一条命令搞定
v2.0 改进:
  - 下载阶段分两步: 浏览器收集URL → 关闭浏览器 → requests并行下载
  - 支持 --workers 参数控制并行下载数
  - 浏览器仅在提取和URL收集阶段使用，实际下载不需要浏览器
用法:
    python ks_pipeline.py auto --ids yqa770909 4462172715 2831371661
    python ks_pipeline.py auto --ids-file ids.txt
    python ks_pipeline.py auto --download-only
    python ks_pipeline.py download --data preData.txt
    python ks_pipeline.py cookie-check
    python ks_pipeline.py liked --my-id 3xs57fq36w77qny --range 1-30
    python ks_pipeline.py liked --my-id 3xs57fq36w77qny --range 1-30 --extract-only
"""

import argparse
import json
import os
import re
import sys
import time
import threading
from pathlib import Path
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from playwright.sync_api import sync_playwright

_legacy_windows_root = Path(r"K:\KS autoDownload")
if os.getenv("KS_DOWNLOAD_ROOT"):
    BASE_DIR = os.path.expanduser(os.environ["KS_DOWNLOAD_ROOT"])
elif os.name == "nt" and _legacy_windows_root.is_dir():
    BASE_DIR = str(_legacy_windows_root)
else:
    BASE_DIR = str(Path.home() / "Downloads" / "快手归档")
COOKIE_FILE = os.path.join(BASE_DIR, "cookie.txt")
DATA_FILE = os.path.join(BASE_DIR, "preData.txt")
PROGRESS_FILE = os.path.join(BASE_DIR, "download_progress.json")
DOWNLOAD_TIMEOUT = 30
MAX_RETRIES = 3
DEFAULT_WORKERS = 4
MAX_DOWNLOAD_TIME = 300

_progress_lock = threading.RLock()


def load_cookie():
    if os.path.exists(COOKIE_FILE):
        with open(COOKIE_FILE, "r", encoding="utf-8") as f:
            cookie = f.read().strip()
        if cookie:
            return cookie
    print(f"❌ Cookie 文件不存在或为空: {COOKIE_FILE}")
    print(f"   请将 Cookie 字符串写入该文件（从浏览器 F12 → Network → 任意请求的 Cookie 头复制）")
    sys.exit(1)


def cookie_string_to_list(cookie_str, domain=".kuaishou.com"):
    cookies = []
    for pair in cookie_str.split(";"):
        pair = pair.strip()
        if "=" in pair:
            name, value = pair.split("=", 1)
            cookies.append({
                "name": name.strip(),
                "value": value.strip(),
                "domain": domain,
                "path": "/",
            })
    return cookies


def check_cookie_valid(cookie_str):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://live.kuaishou.com/",
        "Cookie": cookie_str,
    }
    try:
        resp = requests.get(
            "https://live.kuaishou.com/graphql",
            headers=headers,
            json={"operationName": "sensitiveUserInfo", "variables": {},
                  "query": "query sensitiveUserInfo { sensitiveUserInfo { userId } }"},
            timeout=10,
        )
        data = resp.json()
        if data.get("data", {}).get("sensitiveUserInfo"):
            print("✅ Cookie 有效")
            return True
        else:
            print("❌ Cookie 已过期或无效")
            return False
    except Exception as e:
        print(f"⚠️ Cookie 检测失败: {e}")
        return False


def load_progress():
    if os.path.exists(PROGRESS_FILE):
        try:
            with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_progress(progress):
    with _progress_lock:
        with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(progress, f, indent=2, ensure_ascii=False)


def is_video_done(progress, profile_id, video_id):
    key = f"{profile_id}/{video_id}"
    return progress.get(key, {}).get("status") == "done"


def mark_video(progress, profile_id, video_id, status, info=""):
    key = f"{profile_id}/{video_id}"
    progress[key] = {"status": status, "time": time.time(), "info": info}
    save_progress(progress)


def resolve_numeric_id(page, numeric_id):
    search_url = f"https://live.kuaishou.com/search?keyword={numeric_id}"
    try:
        page.goto(search_url, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(5000)
    except Exception as e:
        print(f"    ❌ 搜索页面加载失败: {e}")
        return None

    result = page.evaluate("""() => {
        const sections = document.querySelectorAll('[class*="user"], [class*="User"], [class*="search-user"]');
        for (const section of sections) {
            const link = section.querySelector('a[href*="profile"]');
            if (link) return { url: link.href, source: 'user-section' };
        }
        const allLinks = document.querySelectorAll('a[href*="profile"]');
        if (allLinks.length > 0) return { url: allLinks[0].href, source: 'global-fallback' };
        return { url: null, error: '未找到任何 profile 链接' };
    }""")

    if result.get("url"):
        match = re.search(r'/profile/([^/?]+)', result["url"])
        if match:
            resolved = match.group(1)
            print(f"    🔗 数字ID {numeric_id} → {resolved} (来源: {result['source']})")
            return resolved
    print(f"    ❌ 无法解析数字ID: {numeric_id}")
    return None


def check_login_status(page):
    result = page.evaluate("""() => {
        // 登录状态检测 (2026-08 复核):
        //   已登录: .no-login 元素 display:none, 且存在 .user-info-profile 头像
        //   未登录: .no-login 元素可见 (display 不为 none)
        const noLoginEl = document.querySelector('.no-login');
        const noLoginVisible = !!(noLoginEl && getComputedStyle(noLoginEl).display !== 'none');
        const hasUserAvatar = !!document.querySelector('.user-info-profile');
        const needLogin = noLoginVisible || !hasUserAvatar;
        return { needLogin, noLoginVisible, hasUserAvatar };
    }""")
    return result.get("needLogin", False)


def wait_for_login(page, max_wait=300):
    print(f"\n{'!'*60}")
    print(f"🔐 检测到需要登录！")
    print(f"   请在弹出的浏览器窗口中手动登录快手")
    print(f"   登录成功后脚本将自动继续...")
    print(f"   最多等待 {max_wait} 秒")
    print(f"{'!'*60}")

    for i in range(max_wait):
        page.wait_for_timeout(1000)
        if not check_login_status(page):
            print(f"\n✅ 登录成功！继续执行...")
            return True
        if i % 10 == 0 and i > 0:
            print(f"   ⏳ 仍在等待登录... ({i}/{max_wait}s)")

    print(f"\n❌ 等待登录超时({max_wait}秒)，退出")
    return False


def check_page_status(page):
    result = page.evaluate("""() => {
        const body = document.body.innerText;
        const isEmpty = body.includes('暂无作品') || body.includes('用户不存在') || body.includes('该页面不存在');
        const worksMatch = body.match(/(\\d+)\\s*作品/);
        const worksCount = worksMatch ? parseInt(worksMatch[1]) : -1;
        return { isEmpty, worksCount };
    }""")
    return result


def click_works_tab(page):
    result = page.evaluate("""() => {
        const els = Array.from(document.querySelectorAll('*')).filter(
            e => e.textContent.trim() === '作品' && e.children.length === 0
        );
        if (els.length >= 2) { els[1].click(); return { clicked: 2 }; }
        else if (els.length > 0) { els[0].click(); return { clicked: 1 }; }
        return { clicked: 0 };
    }""")
    return result.get("clicked", 0)


def extract_video_ids(page, works_count):
    ids = set()
    prev_count = 0
    stable_rounds = 0
    round_num = 1
    start_index = 0

    if works_count <= 50:
        delay = 500
    elif works_count <= 200:
        delay = 300
    else:
        delay = 200

    print(f"    📜 开始滚动提取 (worksCount={works_count}, delay={delay}ms)")

    while stable_rounds < 2:
        result = page.evaluate("""async ([delay, round, cumulativeIds, startIndex]) => {
            const ids = new Set(cumulativeIds);
            const maxTime = 150000;
            const startTime = Date.now();

            if (round % 2 === 1) {
                let currentStart = startIndex;
                let lastCount = 0;
                while (true) {
                    const items = document.querySelectorAll('.feed-list-item-card');
                    if (items.length === lastCount && currentStart >= items.length) break;
                    lastCount = items.length;
                    for (let i = currentStart; i < items.length; i++) {
                        if (Date.now() - startTime > maxTime) {
                            await new Promise(r => setTimeout(r, 3000));
                            const allItems1 = document.querySelectorAll('.feed-list-item-card');
                            allItems1.forEach(item => {
                                const img = item.querySelector('img');
                                if (img) { const src = img.getAttribute('src'); if (src) { const match = src.match(/clientCacheKey=([^.]+)/); if (match) ids.add(match[1]); } }
                            });
                            return { domCount: allItems1.length, cumulativeCount: ids.size, cumulativeIds: [...ids], nextStartIndex: i, timedOut: true };
                        }
                        items[i].scrollIntoView({ behavior: 'auto', block: 'center' });
                        await new Promise(r => setTimeout(r, delay));
                    }
                    currentStart = items.length;
                    window.scrollTo(0, document.body.scrollHeight);
                    await new Promise(r => setTimeout(r, 1500));
                }
            } else {
                const items = document.querySelectorAll('.feed-list-item-card');
                for (let i = items.length - 1; i >= 0; i--) {
                    if (Date.now() - startTime > maxTime) break;
                    items[i].scrollIntoView({ behavior: 'auto', block: 'center' });
                    await new Promise(r => setTimeout(r, delay));
                }
                window.scrollTo(0, 0);
                await new Promise(r => setTimeout(r, 1000));
            }

            await new Promise(r => setTimeout(r, 3000));
            const allItems = document.querySelectorAll('.feed-list-item-card');
            allItems.forEach(item => {
                const img = item.querySelector('img');
                if (img) { const src = img.getAttribute('src'); if (src) { const match = src.match(/clientCacheKey=([^.]+)/); if (match) ids.add(match[1]); } }
            });

            return {
                domCount: allItems.length,
                cumulativeCount: ids.size,
                cumulativeIds: [...ids],
                nextStartIndex: allItems.length,
                timedOut: false
            };
        }""", [delay, round_num, list(ids), start_index])

        ids = set(result.get("cumulativeIds", []))
        current_count = result.get("cumulativeCount", 0)

        if result.get("timedOut"):
            start_index = result.get("nextStartIndex", 0)
            print(f"      ⏱️ 超时续滚: 已收集 {current_count} 个ID, 从第 {start_index} 项继续")
            continue

        if works_count > 0 and current_count >= works_count:
            print(f"      ✅ 已收集 {current_count} >= worksCount {works_count}")
            break

        if current_count == prev_count:
            stable_rounds += 1
            print(f"      📊 第{round_num}轮完成: {current_count} 个ID (连续{stable_rounds}轮无增长)")
        else:
            stable_rounds = 0
            print(f"      📊 第{round_num}轮完成: {current_count} 个ID (+{current_count - prev_count})")

        prev_count = current_count
        round_num += 1
        start_index = 0

    return list(ids)


def extract_via_api_intercept(page, url):
    captured_data = {}

    def handle_response(response):
        if "feedbyid" in response.url or "feed/by/id" in response.url:
            try:
                data = response.json()
                work = data.get("data", {}).get("currentWork")
                if work:
                    captured_data["work"] = work
            except Exception:
                pass

    page.on("response", handle_response)

    try:
        page.goto(url, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(3000)
    except Exception as e:
        print(f"    ❌ 页面加载失败: {e}")
        return None
    finally:
        page.remove_listener("response", handle_response)

    if "work" not in captured_data:
        print(f"    ⚠️ 未捕获到 feedbyid 响应")
        return None

    work = captured_data["work"]
    like_count = work.get("counts", {}).get("like", 0)
    author_name = work.get("author", {}).get("name", "")
    work_type = work.get("workType", "")

    info = {
        "author_name": author_name,
        "like_count": like_count,
        "work_type": work_type,
        "music_name": (work.get("musicName") or "").strip(),
        "video_id": work.get("photoId", ""),
        "videos": [],
        "images": [],
    }

    play_url = work.get("playUrl", "")
    if play_url:
        info["videos"].append(play_url)

    for u in work.get("imgUrls", []):
        if isinstance(u, str) and u:
            info["images"].append(u)

    return info


def sanitize_filename(name, max_length=80):
    name = re.sub(r'[<>:"/\\|?*\n\r\t]', '', name)
    name = re.sub(r'#\S*', '', name)
    name = name.strip(". ")
    return name[:max_length].strip() if len(name) > max_length else (name or "untitled")


def sanitize_dirname(name):
    name = re.sub(r'[<>:"/\\|?*\n\r\t]', '', name)
    name = name.strip(". ")
    return name if name else "unknown"


def download_file(url, filepath, cookie, max_retries=MAX_RETRIES, quiet=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://live.kuaishou.com/",
        "Cookie": cookie,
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
                mode = "ab"
                with open(filepath, mode) as f:
                    f.write(resp.content)
                total = existing_size + content_length
            else:
                mode = "wb"
                with open(filepath, mode) as f:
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


def build_download_tasks(info, output_dir, known_video_id=""):
    tasks = []
    like_count = info["like_count"]
    video_id = known_video_id or info.get("video_id", "")
    music_name = sanitize_filename(info.get("music_name", ""))

    for i, v_url in enumerate(info["videos"]):
        suffix = f"({i+1})" if len(info["videos"]) > 1 else ""
        short_id = video_id[:12] if video_id else str(like_count)
        filename = f"like {like_count}_{short_id}{suffix}.mp4"
        filepath = os.path.join(output_dir, filename)
        tasks.append(("video", v_url, filepath, filename))

    for i, img_url in enumerate(info["images"]):
        suffix = f"({i+1})" if len(info["images"]) > 1 else ""
        ext = ".webp" if ".webp" in img_url else ".png" if ".png" in img_url else ".jpg"
        short_id = video_id[:12] if video_id else str(like_count)
        if music_name:
            filename = f"like {like_count}_{short_id} {music_name}{suffix}{ext}"
        else:
            filename = f"like {like_count}_{short_id}{suffix}{ext}"
        filepath = os.path.join(output_dir, filename)
        tasks.append(("image", img_url, filepath, filename))

    return tasks


def save_user_data(user_data_entry):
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
        print(f"    ⚠️ preData.txt 格式异常，无法追加")
        return

    with open(DATA_FILE, "w", encoding="utf-8") as f:
        f.write(new_content)


def ensure_logged_in(page):
    print(f"🌐 访问快手首页，检测登录状态...")
    try:
        page.goto("https://live.kuaishou.com/", wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(5000)
    except Exception as e:
        print(f"⚠️ 首页加载超时，尝试继续: {e}")

    if check_login_status(page):
        if not wait_for_login(page):
            print(f"❌ 未登录，无法继续")
            return False
        page.wait_for_timeout(2000)
    else:
        print(f"✅ 已登录")
    return True


def fetch_liked_authors(cookie_str, my_profile_id, start=1, end=30, headless=True, cdp_port=0):
    """从喜欢列表提取作者ID (用 Playwright 在浏览器里调 liked API)

    快手 API 有 TLS 指纹检测, requests 直接调会返回 result=109。
    改用浏览器内 fetch 绕过检测, 同时复用浏览器登录态。

    Args:
        cookie_str: cookie 字符串 (cdp_port 模式下可为空)
        my_profile_id: 自己的 profile id
        start: 起始序号 (1-based)
        end: 结束序号 (含)
        headless: 浏览器是否无头 (cdp_port 模式下忽略)
        cdp_port: Chrome 调试端口, 传了就连用户已登录的 Chrome (推荐)
    Returns:
        list of {"id": ..., "name": ...} 去重后保持顺序
    """
    authors = []
    seen = set()
    pcursor = ""
    page_num = 0
    per_page = 12
    print(f"📥 从喜欢列表提取作者ID (范围 {start}-{end})")

    with sync_playwright() as p:
        if cdp_port:
            # 方案B: 连接用户已启动的 Chrome (带登录态, 绕过反自动化检测)
            print(f"🔗 连接 Chrome (调试端口 {cdp_port})...")
            browser = p.chromium.connect_over_cdp(f"http://127.0.0.1:{cdp_port}")
            context = browser.contexts[0] if browser.contexts else browser.new_context()
        else:
            browser = p.chromium.launch(channel="chrome", args=["--disable-blink-features=AutomationControlled"], headless=headless)
            context = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/125.0.0.0 Safari/537.36"
                ),
                viewport={"width": 1280, "height": 800},
            )
            if cookie_str:
                cookies = cookie_string_to_list(cookie_str)
                context.add_cookies(cookies)
        page = context.new_page()
        # 导航到主页, 设置 referer 上下文
        page.goto(f"https://live.kuaishou.com/profile/{my_profile_id}",
                  wait_until="domcontentloaded")
        page.wait_for_timeout(3000)
        # 检查登录, 未登录则等待用户手动登录 (cdp 模式下通常已登录)
        ensure_logged_in(page)

        # ensure_logged_in 会导航到首页，需要重新导航回用户主页
        page.goto(f"https://live.kuaishou.com/profile/{my_profile_id}",
                  wait_until="domcontentloaded")
        page.wait_for_timeout(3000)

        # 点击"喜欢"标签，视觉上跳到喜欢列表
        try:
            like_tab = page.locator("text=喜欢").first
            like_tab.wait_for(state="visible", timeout=5000)
            like_tab.click()
            page.wait_for_timeout(2000)
            print("  📋 已跳转到喜欢列表")
        except Exception as e:
            print(f"  ⚠️ 未找到喜欢标签({e})，继续调API")

        while len(authors) < end:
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
                    print(f"  ❌ API 返回错误码 result={result_code} (Cookie 可能已过期)")
                else:
                    print(f"  📋 第{page_num+1}页无数据，结束")
                break

            for item in lst:
                author = item.get("author", {})
                aid = author.get("id", "")
                aname = author.get("name", "")
                if aid and aid not in seen:
                    seen.add(aid)
                    authors.append({"id": aid, "name": aname})
                    if len(authors) >= end:
                        break

            pcursor = (data.get("data") or {}).get("pcursor", "")
            page_num += 1
            print(f"  📊 第{page_num}页: 累计 {len(authors)} 个唯一作者")

            if not pcursor:
                print(f"  📋 无更多数据，结束")
                break
            page.wait_for_timeout(500)

        browser.close()

    print(f"  🔒 浏览器已关闭")
    result = authors[start-1:end] if start > 1 else authors[:end]
    actual_end = min(end, len(authors))
    print(f"  ✅ 提取 {len(result)} 个作者 (范围 {start}-{actual_end})")
    return result


def run_extract(page, user_ids):
    all_user_data = []

    for user_idx, raw_id in enumerate(user_ids, 1):
        print(f"\n{'='*60}")
        print(f"🔍 [{user_idx}/{len(user_ids)}] 提取用户: {raw_id}")
        print(f"{'='*60}")

        is_numeric = raw_id.isdigit()
        profile_id = raw_id

        if is_numeric:
            print(f"    🔢 检测到纯数字ID，通过搜索解析...")
            profile_id = resolve_numeric_id(page, raw_id)
            if not profile_id:
                print(f"    ❌ 跳过该用户")
                user_data = {"original_id": raw_id, "profile_id": raw_id, "video_ids": []}
                save_user_data(user_data)
                all_user_data.append(user_data)
                continue

        profile_url = f"https://live.kuaishou.com/profile/{profile_id}"
        try:
            page.goto(profile_url, wait_until="domcontentloaded", timeout=30000)
            page.wait_for_timeout(5000)
        except Exception as e:
            print(f"    ❌ 主页加载失败: {e}")
            user_data = {"original_id": raw_id, "profile_id": profile_id, "video_ids": []}
            save_user_data(user_data)
            all_user_data.append(user_data)
            continue

        status = check_page_status(page)
        if status.get("isEmpty"):
            print(f"    ⚠️ 该主页无作品或用户不存在")
            user_data = {"original_id": raw_id, "profile_id": profile_id, "video_ids": []}
            save_user_data(user_data)
            all_user_data.append(user_data)
            continue

        works_count = status.get("worksCount", -1)
        print(f"    📊 作品数量: {works_count}")

        clicked = click_works_tab(page)
        print(f"    🖱️ 点击作品标签: 第{clicked}个元素")
        page.wait_for_timeout(2000)

        video_ids = extract_video_ids(page, works_count)
        print(f"    ✅ 提取完成: {len(video_ids)} 个视频ID")

        user_data = {
            "original_id": raw_id,
            "profile_id": profile_id,
            "video_ids": video_ids,
        }
        save_user_data(user_data)
        all_user_data.append(user_data)

        print(f"    💾 数据已写入 preData.txt")

        if user_idx < len(user_ids):
            wait = 10
            print(f"    ⏳ 等待{wait}秒后处理下一个用户...")
            time.sleep(wait)

    return all_user_data


def collect_download_urls(page, user_data, cookie_str, delay=1.5):
    print(f"\n{'='*60}")
    print(f"📡 阶段1: 浏览器收集下载URL")
    print(f"{'='*60}")

    progress = load_progress()
    all_download_items = []

    for user_idx, ud in enumerate(user_data, 1):
        original_id = ud["original_id"]
        profile_id = ud["profile_id"]
        video_ids = ud["video_ids"]

        print(f"\n👤 [{user_idx}/{len(user_data)}] {original_id} ({profile_id})")
        print(f"   📦 {len(video_ids)} 个作品")

        user_dir = None
        author_name = ""

        for vid_idx, video_id in enumerate(video_ids, 1):
            if is_video_done(progress, profile_id, video_id):
                continue

            url = f"https://live.kuaishou.com/u/{profile_id}/{video_id}"
            print(f"  [{vid_idx}/{len(video_ids)}] {video_id} → 收集URL中...")

            info = extract_via_api_intercept(page, url)

            if info and not user_dir:
                author_name = info.get("author_name", "")
                if author_name:
                    dir_name = sanitize_dirname(f"{author_name} {original_id}")
                else:
                    dir_name = original_id
                user_dir = os.path.join(BASE_DIR, dir_name)
                os.makedirs(user_dir, exist_ok=True)

            if not user_dir:
                user_dir = os.path.join(BASE_DIR, original_id)
                os.makedirs(user_dir, exist_ok=True)

            if info and (info["videos"] or info["images"]):
                tasks = build_download_tasks(info, user_dir, known_video_id=video_id)
                for task_type, task_url, task_filepath, task_filename in tasks:
                    all_download_items.append({
                        "type": task_type,
                        "url": task_url,
                        "filepath": task_filepath,
                        "filename": task_filename,
                        "profile_id": profile_id,
                        "video_id": video_id,
                        "like_count": info["like_count"],
                    })
                print(f"    ✅ {len(info['videos'])}个视频, {len(info['images'])}张图片")
            else:
                print(f"    ⚠️ 未找到可下载内容")
                mark_video(progress, profile_id, video_id, "failed", "no content")

            if vid_idx < len(video_ids):
                time.sleep(delay)

        if user_dir:
            ud["_user_dir"] = user_dir
            ud["_author_name"] = author_name

    print(f"\n📡 URL收集完成: 共 {len(all_download_items)} 个下载项")
    return all_download_items


def parallel_download(all_download_items, cookie_str, workers=DEFAULT_WORKERS):
    if not all_download_items:
        print(f"\n📋 没有需要下载的内容")
        return True

    print(f"\n{'='*60}")
    print(f"⬇️ 阶段2: 并行下载 ({workers} 线程)")
    print(f"{'='*60}")

    progress = load_progress()
    pending = []

    for item in all_download_items:
        if os.path.exists(item["filepath"]) and os.path.getsize(item["filepath"]) > 0:
            print(f"  ⏭️ 跳过(已存在): {item['filename']}")
            mark_video(progress, item["profile_id"], item["video_id"], "done")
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
        ok = download_file(item["url"], item["filepath"], cookie_str, quiet=True)
        with _progress_lock:
            done_count += 1
            elapsed = time.time() - start_time
            speed = done_count / elapsed if elapsed > 0 else 0
            eta = (total - done_count) / speed if speed > 0 else 0
            eta_str = f"{int(eta//60)}m{int(eta%60)}s" if eta > 60 else f"{int(eta)}s"
            if ok:
                success_count += 1
                mark_video(progress, item["profile_id"], item["video_id"], "done")
                size_str = ""
                if os.path.exists(item["filepath"]):
                    sz = os.path.getsize(item["filepath"])
                    size_str = f" ({sz/1048576:.1f}MB)" if sz > 1048576 else f" ({sz/1024:.0f}KB)"
                print(f"  ✅ [{done_count}/{total}] {item['filename']}{size_str} ETA:{eta_str}")
            else:
                fail_count += 1
                mark_video(progress, item["profile_id"], item["video_id"], "failed")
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


def run_download_v2(page, user_data, base_dir, cookie_str, delay=1.5, workers=DEFAULT_WORKERS):
    all_download_items = collect_download_urls(page, user_data, cookie_str, delay)

    print(f"\n🔒 关闭浏览器，开始并行下载...")
    return parallel_download(all_download_items, cookie_str, workers)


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


def _get_browser_context(p, cdp_port=0, headless=False, cookie_str=""):
    """获取浏览器 context, 支持 CDP 连接(推荐)或 launch 新浏览器"""
    if cdp_port:
        browser = p.chromium.connect_over_cdp(f"http://127.0.0.1:{cdp_port}")
        context = browser.contexts[0] if browser.contexts else browser.new_context()
    else:
        browser = p.chromium.launch(channel="chrome", args=["--disable-blink-features=AutomationControlled"], headless=headless)
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
            viewport={"width": 1280, "height": 800},
        )
        if cookie_str:
            cookies = cookie_string_to_list(cookie_str)
            context.add_cookies(cookies)
    return browser, context


def run_auto(user_ids, base_dir, cookie_str, delay=1.5, extract_only=False,
             download_only=False, headless=False, workers=DEFAULT_WORKERS, cdp_port=0):
    cookies = cookie_string_to_list(cookie_str)

    if download_only:
        print(f"🚀 启动浏览器(无头模式)收集下载URL...")
        with sync_playwright() as p:
            browser, context = _get_browser_context(p, cdp_port, headless=True, cookie_str=cookie_str)
            page = context.new_page()

            print(f"📖 仅下载模式，读取数据: {DATA_FILE}")
            user_data = load_user_data_from_file(DATA_FILE)
            all_download_items = collect_download_urls(page, user_data, cookie_str, delay)
            browser.close()
        print(f"🔒 浏览器已关闭")
        ok = parallel_download(all_download_items, cookie_str, workers)
        return ok

    use_headless = headless
    print(f"🚀 启动浏览器... ({'无头模式' if use_headless else '有头模式'})")
    with sync_playwright() as p:
        browser, context = _get_browser_context(p, cdp_port, headless=use_headless, cookie_str=cookie_str)
        page = context.new_page()

        if not ensure_logged_in(page):
            browser.close()
            sys.exit(1)

        user_data = run_extract(page, user_ids)
        browser.close()

    if extract_only:
        print(f"\n✅ 仅提取模式，不执行下载")
        print(f"   数据已保存到: {DATA_FILE}")
        return True

    print(f"\n{'='*60}")
    print(f"📥 提取完成，启动无头浏览器收集下载URL...")
    print(f"{'='*60}")

    with sync_playwright() as p:
        browser, context = _get_browser_context(p, cdp_port, headless=True, cookie_str=cookie_str)
        page = context.new_page()
        all_download_items = collect_download_urls(page, user_data, cookie_str, delay)
        browser.close()
    print(f"🔒 浏览器已关闭")

    ok = parallel_download(all_download_items, cookie_str, workers)
    return ok


def main():
    parser = argparse.ArgumentParser(description="快手一体化流水线 v2.0")
    sub = parser.add_subparsers(dest="command")

    auto_p = sub.add_parser("auto", help="一体化: 提取+下载")
    auto_p.add_argument("--ids", nargs="+", help="用户ID列表")
    auto_p.add_argument("--ids-file", help="从文件读取用户ID (每行一个)")
    auto_p.add_argument("--base", default=BASE_DIR, help=f"下载根目录")
    auto_p.add_argument("--cookie-file", default=COOKIE_FILE, help="Cookie文件路径")
    auto_p.add_argument("--delay", type=float, default=1.5, help="URL收集间隔秒数")
    auto_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")
    auto_p.add_argument("--extract-only", action="store_true", help="仅提取不下载")
    auto_p.add_argument("--download-only", action="store_true", help="仅下载(从preData.txt读取)")
    auto_p.add_argument("--headless", action="store_true", help="无头模式(不显示浏览器窗口，Cookie有效时使用)")

    dl_p = sub.add_parser("download", help="仅下载(从数据文件)")
    dl_p.add_argument("--data", default=DATA_FILE, help="数据文件路径")
    dl_p.add_argument("--base", default=BASE_DIR, help="下载根目录")
    dl_p.add_argument("--cookie-file", default=COOKIE_FILE, help="Cookie文件路径")
    dl_p.add_argument("--delay", type=float, default=1.5, help="URL收集间隔秒数")
    dl_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")

    ck_p = sub.add_parser("cookie-check", help="检测Cookie是否有效")
    ck_p.add_argument("--cookie-file", default=COOKIE_FILE, help="Cookie文件路径")

    liked_p = sub.add_parser("liked", help="从喜欢列表提取作者ID并下载")
    liked_p.add_argument("--my-id", required=True, help="你自己的 profile id (主页 URL /profile/xxx 里的 xxx)")
    liked_p.add_argument("--range", default="1-30", help="作者序号范围，如 1-30 (默认 1-30)")
    liked_p.add_argument("--base", default=BASE_DIR, help=f"下载根目录")
    liked_p.add_argument("--cookie-file", default=COOKIE_FILE, help="Cookie文件路径")
    liked_p.add_argument("--delay", type=float, default=1.5, help="URL收集间隔秒数")
    liked_p.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"并行下载线程数 (默认{DEFAULT_WORKERS})")
    liked_p.add_argument("--extract-only", action="store_true", help="只提取作者ID不下载")
    liked_p.add_argument("--headless", action="store_true", help="无头模式(不显示浏览器窗口，Cookie有效时使用)")
    liked_p.add_argument("--cdp-port", type=int, default=0, help="连接已启动的Chrome调试端口(如9222), 绕过反自动化登录检测")

    args = parser.parse_args()
    if not args.command:
        parser.print_help()
        sys.exit(1)

    if args.command == "cookie-check":
        cookie = ""
        cookie_file = getattr(args, 'cookie_file', COOKIE_FILE)
        if os.path.exists(cookie_file):
            with open(cookie_file, "r", encoding="utf-8") as f:
                cookie = f.read().strip()
        if not cookie:
            print(f"❌ Cookie 文件为空: {cookie_file}")
            sys.exit(1)
        check_cookie_valid(cookie)
        return

    cookie_str = ""
    cookie_file = getattr(args, 'cookie_file', COOKIE_FILE)
    if os.path.exists(cookie_file):
        with open(cookie_file, "r", encoding="utf-8") as f:
            cookie_str = f.read().strip()
    if not cookie_str:
        cdp_port = getattr(args, 'cdp_port', 0) if args.command == "liked" else 0
        if cdp_port:
            print(f"ℹ️ Cookie 为空, 将通过 CDP 端口 {cdp_port} 连接已登录的 Chrome")
        else:
            print(f"❌ Cookie 为空，请写入: {cookie_file}")
            sys.exit(1)

    if args.command == "liked":
        # 解析 range，如 "1-30" 或 "30"
        rng = args.range
        try:
            if "-" in rng:
                parts = rng.split("-")
                start, end = int(parts[0]), int(parts[1])
            else:
                start, end = 1, int(rng)
            if start < 1 or end < start:
                raise ValueError
        except Exception:
            print(f"❌ 无效的 range: {rng} (格式: 1-30 或 30)")
            sys.exit(1)

        authors = fetch_liked_authors(cookie_str, args.my_id, start, end, headless=args.headless, cdp_port=args.cdp_port)
        if not authors:
            print(f"❌ 未提取到任何作者 (Cookie 可能已过期，先跑 cookie-check 确认)")
            sys.exit(1)

        print(f"\n📋 提取到的作者ID:")
        for i, a in enumerate(authors, 1):
            print(f"  {i}. {a['id']}  ({a['name']})")

        if args.extract_only:
            print(f"\n✅ 仅提取模式，不执行下载")
            return

        user_ids = [a["id"] for a in authors]
        base_dir = getattr(args, 'base', BASE_DIR)
        delay = getattr(args, 'delay', 1.5)
        workers = getattr(args, 'workers', DEFAULT_WORKERS)
        print(f"\n🚀 开始提取作品 + 并发下载 (workers={workers})")
        ok = run_auto(user_ids, base_dir, cookie_str, delay,
                      extract_only=False,
                      download_only=False,
                      headless=args.headless,
                      workers=workers,
                      cdp_port=args.cdp_port)
        sys.exit(0 if ok else 1)

    if args.command == "auto":
        user_ids = []
        if args.ids:
            user_ids.extend(args.ids)
        if args.ids_file:
            with open(args.ids_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        user_ids.append(line)

        if not user_ids and not args.download_only:
            print("❌ 请提供用户ID (--ids 或 --ids-file)")
            sys.exit(1)

        base_dir = getattr(args, 'base', BASE_DIR)
        delay = getattr(args, 'delay', 1.5)
        workers = getattr(args, 'workers', DEFAULT_WORKERS)
        ok = run_auto(user_ids, base_dir, cookie_str, delay,
                      extract_only=args.extract_only,
                      download_only=args.download_only,
                      headless=args.headless,
                      workers=workers)
        sys.exit(0 if ok else 1)

    elif args.command == "download":
        base_dir = getattr(args, 'base', BASE_DIR)
        delay = getattr(args, 'delay', 1.5)
        workers = getattr(args, 'workers', DEFAULT_WORKERS)
        user_data = load_user_data_from_file(args.data)

        cookies = cookie_string_to_list(cookie_str)
        print(f"🚀 启动浏览器(无头模式)收集下载URL...")
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="chrome", args=["--disable-blink-features=AutomationControlled"], headless=True)
            context = browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
            )
            context.add_cookies(cookies)
            page = context.new_page()
            all_download_items = collect_download_urls(page, user_data, cookie_str, delay)
            browser.close()
        print(f"🔒 浏览器已关闭")
        ok = parallel_download(all_download_items, cookie_str, workers)
        sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
