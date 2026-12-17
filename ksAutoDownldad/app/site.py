"""Read creator profiles and liked works using the application's Chrome session."""

import os
import random
import re
import signal
import shutil
import subprocess
import time
import unicodedata
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from playwright.sync_api import sync_playwright

from . import manager as legacy
from .library import db, identities, is_numeric, mark_unavailable, parse_id, register, unavailable
from .legacy_pipeline import check_login_status, cookie_string_to_list

ORIGIN = "https://live.kuaishou.com"


class SiteError(Exception):
    pass


class BrowserDisconnected(SiteError):
    """The Playwright driver or its browser connection is no longer usable."""


class Missing(SiteError):
    pass


class Stopped(SiteError):
    pass


class Ambiguous(SiteError):
    def __init__(self, candidates, message="候选主页归属需要确认"):
        super().__init__(message)
        self.candidates = candidates


def check_stop():
    if legacy.is_task_stopped():
        raise Stopped("收到停止信号")


def pause(seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        check_stop()
        time.sleep(min(0.25, max(0, end - time.monotonic())))


_BROWSER_DISCONNECT_MARKERS = (
    "connection closed while reading from the driver",
    "target page, context or browser has been closed",
    "browser has been closed",
    "target closed",
    "browser.new_page: browser has been closed",
)


def is_browser_disconnect(exc):
    text = str(exc).lower()
    return any(marker in text for marker in _BROWSER_DISCONNECT_MARKERS)


def raise_browser_disconnect(operation, exc):
    if is_browser_disconnect(exc):
        raise BrowserDisconnected(f"{operation} · 浏览器连接已断开 · {exc}") from exc
    raise exc


def login_required(page, operation):
    try:
        return check_login_status(page)
    except Exception as exc:
        raise_browser_disconnect(operation, exc)


def connect_cdp(playwright, port, log):
    """Connect to Chrome, restarting a stuck dedicated debug process when needed."""
    endpoint = f"http://127.0.0.1:{port}"
    last_error = None
    for attempt in range(1, 3):
        try:
            return playwright.chromium.connect_over_cdp(endpoint, timeout=20000)
        except Exception as exc:
            last_error = exc
            if attempt == 2:
                break
            log(f"Chrome 调试端口 {port} 暂时没有返回浏览器上下文，2 秒后重试（{attempt}/2）")
            pause(2)
    log(f"Chrome 调试端口 {port} 已连接但浏览器无响应，准备重启调试 Chrome")
    if not restart_debug_chrome(port, log):
        raise BrowserDisconnected(
            f"连接 Chrome 调试端口 {port} 失败，且没有找到可安全重启的调试 Chrome 进程：{last_error}"
        ) from last_error
    for attempt in range(1, 4):
        try:
            return playwright.chromium.connect_over_cdp(endpoint, timeout=30000)
        except Exception as exc:
            last_error = exc
            if attempt < 3:
                pause(2)
    raise BrowserDisconnected(f"调试 Chrome 重启后仍无法连接端口 {port}：{last_error}") from last_error


def _debug_chrome_processes(port):
    """Find only Chrome parents explicitly started with this debugging port."""
    marker = f"--remote-debugging-port={port}"
    if os.name == "nt":
        command = ["powershell", "-NoProfile", "-Command",
                   "Get-CimInstance Win32_Process -Filter \"Name='chrome.exe'\" | "
                   "Select-Object ProcessId,CommandLine | ConvertTo-Csv -NoTypeInformation"]
        try:
            output = subprocess.run(command, capture_output=True, text=True, timeout=10,
                                    check=True).stdout.splitlines()
        except (OSError, subprocess.SubprocessError):
            return []
        return [(int(parts[0].strip('"')), parts[1].strip('"')) for parts in
                (line.split('","', 1) for line in output[1:] if '","' in line)
                if marker in parts[1] and "--type=" not in parts[1]]
    try:
        output = subprocess.run(["ps", "-axo", "pid=,command="], capture_output=True,
                                text=True, timeout=10, check=True).stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        return []
    processes = []
    for line in output:
        match = re.match(r"\s*(\d+)\s+(.+)$", line)
        if match and marker in match.group(2) and "--type=" not in match.group(2):
            processes.append((int(match.group(1)), match.group(2)))
    return processes


def restart_debug_chrome(port, log):
    """Restart only the dedicated Chrome process that owns the requested CDP port."""
    processes = _debug_chrome_processes(port)
    if not processes:
        return False
    for pid, _ in processes:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except OSError as exc:
            log(f"无法结束调试 Chrome（PID {pid}）：{exc}")
            return False
    for _ in range(40):
        if not legacy.is_port_open(port):
            break
        pause(0.25)
    if legacy.is_port_open(port):
        for pid, _ in processes:
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, OSError):
                pass
        for _ in range(20):
            if not legacy.is_port_open(port):
                break
            pause(0.25)
    if legacy.is_port_open(port):
        return False
    chrome = _chrome_executable()
    profile = _process_profile(processes) or _chrome_profile()
    if not chrome:
        return False
    profile.mkdir(parents=True, exist_ok=True)
    options = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    if os.name == "nt":
        options["creationflags"] = 0x00000008
    else:
        options["start_new_session"] = True
    subprocess.Popen([chrome, f"--remote-debugging-port={port}", f"--user-data-dir={profile}"], **options)
    log(f"已重启调试 Chrome（端口 {port}）")
    for _ in range(60):
        if legacy.is_port_open(port):
            return True
        pause(0.25)
    return False


def _chrome_profile():
    default = (legacy.CHROME_DEBUG_USER_DATA if os.name == "nt" else
               str(Path.home() / ".ks-auto-download" / "chrome"))
    return Path(os.getenv("KS_CHROME_PROFILE", default)).expanduser()


def _process_profile(processes):
    for _, command in processes:
        match = re.search(r"--user-data-dir=(?:\"([^\"]+)\"|([^\s]+))", command)
        if match:
            return Path(match.group(1) or match.group(2)).expanduser()
    return None


def _chrome_executable():
    candidates = [os.getenv("KS_CHROME"), shutil.which("google-chrome"),
                  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"]
    if os.name == "nt":
        candidates.extend([legacy.CHROME_PATH, str(Path(os.getenv("LOCALAPPDATA", "")) /
                          "Google/Chrome/Application/chrome.exe")])
    return next((str(candidate) for candidate in candidates if candidate and Path(candidate).is_file()), None)


@contextmanager
def session(port=9222, log=print, headless=False):
    with sync_playwright() as p:
        browser = None
        if port:
            if not legacy.is_port_open(port):
                chrome = _chrome_executable()
                if not chrome:
                    raise SiteError("找不到 Google Chrome，可通过 KS_CHROME 指定可执行文件")
                profile = _chrome_profile()
                profile.mkdir(parents=True, exist_ok=True)
                launch_args = [chrome, f"--remote-debugging-port={port}", f"--user-data-dir={profile}"]
                process_options = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
                if os.name == "nt":
                    process_options["creationflags"] = 0x00000008
                else:
                    process_options["start_new_session"] = True
                subprocess.Popen(launch_args, **process_options)
                log(f"已启动快手专用 Chrome，端口 {port}")
                for _ in range(60):
                    if legacy.is_port_open(port):
                        break
                    pause(0.25)
            log(f"正在连接 Chrome 调试端口 {port}")
            browser = connect_cdp(p, port, log)
            context = browser.contexts[0] if browser.contexts else browser.new_context()
        else:
            browser = p.chromium.launch(channel="chrome", headless=headless)
            context = browser.new_context()
        cookie = legacy.load_cookie_str()
        if cookie and not context.cookies(ORIGIN):
            context.add_cookies(cookie_string_to_list(cookie))
        login = next((tab for tab in context.pages if
                      urlsplit(tab.url).hostname == "live.kuaishou.com" and
                      urlsplit(tab.url).path in ("", "/")), None)
        if login is None:
            login = context.new_page()
            login.goto(ORIGIN, wait_until="domcontentloaded", timeout=30000)
            login.wait_for_timeout(2000)
        page = None
        try:
            if login_required(login, "检查快手登录状态失败"):
                if headless and not port:
                    raise SiteError("无头浏览器需要已有登录 Cookie")
                log("等待登录，请在快手专用 Chrome 窗口登录")
                login.bring_to_front()
            while login_required(login, "检查快手登录状态失败"):
                check_stop()
                login.wait_for_timeout(1000)
            log("快手登录已就绪")
            page = context.new_page()
            yield Site(page, log), context
        finally:
            if page and not page.is_closed():
                page.close()
            if not port:
                browser.close()


class Site:
    def __init__(self, page, log):
        self.page = page
        self.log = log

    def navigate(self, path, delay=1500):
        check_stop()
        try:
            response = self.page.goto(ORIGIN + path, wait_until="domcontentloaded", timeout=30000)
            self.page.wait_for_timeout(delay)
        except Exception as exc:
            raise_browser_disconnect(f"打开 {path} 失败", exc)
        return response

    def public_page(self, route, author_id, cursor="", missing_profile=False):
        check_stop()
        query = urlencode({"principalId": author_id, "privacy": route, "count": 30 if route == "public" else 12,
                           "hasMore": "true", "pcursor": cursor})
        try:
            result = self.page.evaluate("""async (url) => {
                const response = await fetch(url, {credentials: 'include', signal: AbortSignal.timeout(25000)});
                if (!response.ok) return {http: response.status};
                return await response.json();
            }""", f"/live_api/profile/{route}?{query}")
        except Exception as exc:
            raise_browser_disconnect(f"读取 {author_id} 的作品列表失败", exc)
        data = result.get("data") or {} if isinstance(result, dict) else {}
        if route == "public" and missing_profile and data.get("result") == 22 and data.get("list") == []:
            raise Missing("主页只显示空档案，且作品接口返回主页不可用（22）")
        if data.get("result") != 1 or not isinstance(data.get("list"), list):
            label = "喜欢列表" if route == "liked" else f"{author_id} 的作品列表"
            code = data.get("result")
            if code is not None:
                raise SiteError(f"{label}接口未返回有效列表（result={code}）")
            status = result.get("http") if isinstance(result, dict) else None
            if status is not None:
                raise SiteError(f"{label}请求失败（HTTP {status}）")
            raise SiteError(f"{label}接口未返回有效列表")
        return data

    def profile(self, profile_id):
        self.log(f"正在打开博主主页 {profile_id}")
        response = self.navigate(f"/profile/{profile_id}")
        try:
            body = self.page.locator("body").inner_text(timeout=10000)
        except Exception as exc:
            raise_browser_disconnect(f"读取 {profile_id} 主页失败", exc)
        if (response and response.status == 404) or any(
            line.strip() in {"用户不存在", "该用户不存在", "该页面不存在", "账号已注销", "该账号已注销"}
            for line in body.splitlines()
        ):
            raise Missing("快手明确显示该主页不存在")
        if login_required(self.page, f"检查 {profile_id} 登录状态失败"):
            raise SiteError("快手登录已失效或主页未加载")
        empty_shell = re.search(r"(?m)^0\s*粉丝\s*0\s*关注\s*0\s*作品(?:\s|$)", body) and "没有作品" in body
        self.log(f"{profile_id} · 正在读取作品列表第 1 页")
        data = self.public_page("public", profile_id, missing_profile=bool(empty_shell))
        # The profile page exposes the total count even though the public works
        # endpoint only returns one cursor page.
        count_match = re.search(r"(?m)^\s*([\d,.]+\s*[万亿wW]?)\s*作品\s*$", body)
        if count_match:
            raw = count_match.group(1).replace(",", "").replace(" ", "")
            try:
                multiplier = 10000 if raw.endswith(("万", "w", "W")) else 100000000 if raw.endswith("亿") else 1
                data["total_count"] = int(float(raw.rstrip("万亿wW")) * multiplier)
                self.log(f"{profile_id} · 主页作品总数 {data['total_count']}")
            except ValueError:
                pass
        name = next((item.get("author", {}).get("name") for item in data["list"]
                     if (item.get("author") or {}).get("name")), "")
        owners = {str(item["author"]["id"]) for item in data["list"]
                  if (item.get("author") or {}).get("id")}
        if owners and owners != {profile_id}:
            raise SiteError(f"主页返回了不同的作者 ID：{', '.join(sorted(owners))}")
        return name, data

    def current_account_id(self):
        """Return the signed-in account ID reported by the live site."""
        try:
            value = self.page.evaluate("""() => window.__INITIAL_STATE__?.user?.userInfoQuery?.ownerInfo?.id || null""")
        except Exception as exc:
            raise_browser_disconnect("读取当前登录账号 ID 失败", exc)
        if value and re.fullmatch(r"[A-Za-z0-9_-]{1,100}", str(value)):
            return str(value)
        return None

    def follow_if_needed(self, profile_id):
        """Follow a creator only after an explicit random-update setting enables it."""
        try:
            state = self.page.evaluate(r"""async (profileId) => {
              const response = await fetch(`/live_api/baseuser/userinfo/byid?principalId=${encodeURIComponent(profileId)}`,
                {credentials: 'include'});
              if (!response.ok) throw new Error(`读取关注状态失败 HTTP ${response.status}`);
              const payload = await response.json();
              const values = [];
              const visit = (value) => {
                if (!value || typeof value !== 'object') return;
                for (const [key, item] of Object.entries(value)) {
                  if (key.toLowerCase() === 'followstatus') values.push(String(item).toUpperCase());
                  if (item && typeof item === 'object') visit(item);
                }
              };
              visit(payload);
              return {payload, statuses: values};
            }""", profile_id)
        except Exception as exc:
            raise_browser_disconnect("读取博主关注状态失败", exc)
        if any(value in {"FOLLOWING", "FOLLOWED", "1", "TRUE"} for value in state["statuses"]):
            return "当前账号已关注，未重复操作"
        if not any(value in {"UN_FOLLOWED", "UNFOLLOWED", "0", "FALSE"} for value in state["statuses"]):
            raise SiteError("快手没有返回可识别的关注状态，已跳过关注操作")
        try:
            result = self.page.evaluate(r"""async (profileId) => {
              const response = await fetch(`/live_api/baseuser/userinfo/follow/change?principalId=${encodeURIComponent(profileId)}&type=1`,
                {credentials: 'include'});
              const text = await response.text();
              if (!response.ok) throw new Error(`关注请求失败 HTTP ${response.status} ${text.slice(0, 200)}`);
              let payload;
              try { payload = JSON.parse(text); } catch { payload = text; }
              return payload;
            }""", profile_id)
        except Exception as exc:
            raise_browser_disconnect("执行关注操作失败", exc)
        return f"已发送关注请求 · {str(result)[:200]}"

    def like_work(self, profile_id, work_id):
        """Like the currently opened work if it is not already liked."""
        self.navigate(f"/u/{profile_id}/{work_id}", delay=1000)
        control = self.page.locator(".swiper-slide-active .item.like").first
        if control.count() == 0:
            raise SiteError("作品页没有找到点赞控件")
        unlike_icon = control.locator(".unlike-icon")
        if unlike_icon.count() and unlike_icon.is_visible():
            return "already_liked"
        control.click(timeout=5000)
        try:
            self.page.wait_for_function("""() => {
              const e=document.querySelector('.swiper-slide-active .item.like .unlike-icon');
              return !!e && getComputedStyle(e).display !== 'none';
            }""", timeout=5000)
        except Exception:
            raise SiteError("已点击作品点赞，但页面没有确认点赞成功")
        return "liked"

    def warmup_works(self, profile_id, works, count=2, seconds=20, like_count=0):
        """Open a small random sample of works so the account sees normal browsing.

        This is deliberately best-effort. A failed warm-up must never turn a
        successful archive scan into a failed download task.
        """
        candidates = [item for item in works if item.get("id")]
        if not candidates:
            self.log(f"{profile_id} · 回温没有可打开的作品")
            return {"opened": 0, "liked": [], "already_liked": []}
        selected = random.sample(candidates, min(count, len(candidates)))
        completed = 0
        liked = []
        already_liked = []
        like_targets = set()
        if like_count:
            if any(item.get("liked") for item in selected):
                already_liked = [str(item.get("id")) for item in selected if item.get("liked")]
            else:
                like_targets = {str(item.get("id")) for item in random.sample(
                    selected, min(like_count, len(selected)))}
        for index, item in enumerate(selected, 1):
            check_stop()
            work_id = str(item.get("id"))
            owner = str((item.get("author") or {}).get("id") or profile_id)
            try:
                self.log(f"{profile_id} · 回温 {index}/{len(selected)} · 打开作品 {work_id}")
                self.navigate(f"/u/{owner}/{work_id}", delay=1200)
                video_count = self.page.locator("video").count()
                if video_count:
                    video = self.page.locator("video").first
                    try:
                        video.evaluate("""(v) => { v.muted = true; const p = v.play();
                            if (p && p.catch) p.catch(() => {}); }""")
                    except Exception:
                        pass
                    self.log(f"{profile_id} · 回温 {index}/{len(selected)} · 视频停留 {seconds} 秒")
                else:
                    self.log(f"{profile_id} · 回温 {index}/{len(selected)} · 图文停留 {seconds} 秒")
                pause(seconds)
                completed += 1
                self.log(f"{profile_id} · 回温 {index}/{len(selected)} · 停留完成")
                if work_id in like_targets:
                    control = self.page.locator(".swiper-slide-active .item.like").first
                    if control.count() == 0:
                        raise SiteError("作品页没有找到点赞控件")
                    if control.locator(".unlike-icon").count() and control.locator(".unlike-icon").is_visible():
                        already_liked.append(work_id)
                    else:
                        control.click(timeout=5000)
                        self.page.wait_for_function("""() => {
                          const e=document.querySelector('.swiper-slide-active .item.like .unlike-icon');
                          return !!e && getComputedStyle(e).display !== 'none';
                        }""", timeout=5000)
                        liked.append(work_id)
                        self.log(f"{profile_id} · 回温 · 已点赞作品 {work_id}")
            except Stopped:
                raise
            except Exception as exc:
                self.log(f"{profile_id} · 回温 {index}/{len(selected)} 失败（已跳过）· {exc}")
        try:
            self.navigate(f"/profile/{profile_id}", delay=800)
        except Exception as exc:
            self.log(f"{profile_id} · 回温后返回主页失败（不影响任务）· {exc}")
        return {"opened": completed, "liked": liked, "already_liked": already_liked}

    def search(self, numeric, known_name=""):
        self.log(f"正在搜索数字 ID {numeric} 对应的主页")
        self.navigate("/search?" + urlencode({"keyword": numeric}), delay=3000)
        if login_required(self.page, "检查快手登录状态失败"):
            raise SiteError("快手登录已失效或搜索未加载")
        try:
            result = self.page.evaluate(r"""(numeric) => {
                const candidates = {};
                for (const a of document.querySelectorAll('a[href*="/profile/"]')) {
                    const path = new URL(a.href).pathname.match(/^\/profile\/([A-Za-z0-9_-]+)\/?$/);
                    if (!path || !a.getClientRects().length) continue;
                    const card = a.closest('.section-list-authors .profile-card,[class*="search-user"],[class*="user-item"],[class*="UserItem"]');
                    if (!card) continue;
                    const name = (card.querySelector('.intro')?.innerText || '').trim();
                    const text = (card.innerText || '').trim().slice(0, 400);
                    const exact = new RegExp('(?:快手号|快手ID|用户ID|用户号)\\s*[：:]?\\s*' + numeric + '(?![0-9A-Za-z_-])', 'i').test(text);
                    const old = candidates[path[1]];
                    if (!old || exact) candidates[path[1]] = {id: path[1], label: text, name, exact};
                }
                const empty = document.body.innerText.split('\n').some(s =>
                    /^(未找到相关用户|没有找到相关用户|暂无搜索结果|未找到相关结果|暂无相关结果|没有搜索到相关内容)[。！!]?$/.test(s.trim()));
                return {candidates: Object.values(candidates), empty};
            }""", numeric)
        except Exception as exc:
            raise_browser_disconnect(f"搜索数字 ID {numeric} 失败", exc)
        exact = [c for c in result["candidates"] if c["exact"] and not is_numeric(c["id"])]
        if len(exact) == 1:
            return exact[0]["id"]
        if len(result["candidates"]) == 1 and known_name:
            candidate = result["candidates"][0]
            normalize = lambda name: unicodedata.normalize("NFKC", name).strip()
            if not is_numeric(candidate["id"]) and normalize(known_name) == normalize(candidate["name"]):
                return candidate["id"]
        if result["candidates"]:
            raise Ambiguous(result["candidates"])
        if result["empty"]:
            raise Missing("数字 ID 搜索未找到匹配主页")
        raise SiteError("搜索页面没有给出可确认的结果")

    def pages(self, route, author_id, first=None):
        label = "喜欢列表" if route == "liked" else f"{author_id} · 作品列表"
        cursor = ""
        visited = set()
        total = 0
        page_number = 0
        while True:
            page_number += 1
            if page_number == 1 and first is not None:
                data = first
            else:
                self.log(f"{label} · 正在读取第 {page_number} 页")
                try:
                    data = self.public_page(route, author_id, cursor)
                except Stopped:
                    raise
                except BrowserDisconnected:
                    raise
                except SiteError as exc:
                    raise SiteError(f"{label}第 {page_number} 页读取失败 · {exc}") from exc
            total += len(data["list"])
            self.log(f"{label} · 第 {page_number} 页返回 {len(data['list'])} 条，累计读取 {total} 条")
            yield data["list"]
            cursor = data.get("pcursor")
            if cursor == "no_more" or (not cursor and data.get("hasMore") is not True):
                self.log(f"{label} · 已读到末页，共 {page_number} 页")
                return
            if not cursor or cursor in visited or not data["list"]:
                raise SiteError(f"{label}第 {page_number} 页的游标无效，检查范围未完整覆盖")
            visited.add(cursor)
            prefix = "delay_liked" if route == "liked" else "delay_page"
            lower = float(legacy.get_config(prefix + "_min", "3"))
            upper = float(legacy.get_config(prefix + "_max", "6"))
            wait = random.uniform(lower, upper)
            self.log(f"{label} · 等待 {wait:.1f} 秒后读取第 {page_number + 1} 页")
            pause(wait)


def resolve(site, input_id, *, force=False, chosen=None, anchor=None, folder=None, use_folder=False):
    with db() as conn:
        author_id, alias, identity, author = identities(conn, input_id)
        if anchor:
            anchor_author, _, anchor_identity, anchor_row = identities(conn, anchor)
            if author and author_id != anchor_author:
                raise Ambiguous([{"id": input_id, "label": f"已有档案 {author_id}", "owner": author_id, "anchor": anchor_author}],
                                "两个本地档案发生冲突")
            author_id, identity, author = anchor_author, anchor_identity, anchor_row
        current = identity.get("profile_id") if alias.get("kind") != "historical" or force else None
        skipped = unavailable(conn, input_id, current)
        numeric = input_id if is_numeric(input_id) else next((row[0] for row in conn.execute(
            "SELECT id FROM ks_alias WHERE author_id=? AND kind='numeric' ORDER BY verified_at DESC,id",
            (author_id,))), None)
    if skipped and not force:
        raise Missing(skipped["reason"])
    if folder and author.get("folder_path") and folder != author["folder_path"] and not use_folder:
        raise Ambiguous([], f"同一 ID 已登记目录 {author['folder_path']}，请指定写入目录")
    if folder and not author:
        parts = Path(folder).name.rsplit(maxsplit=1)
        nickname = parts[0] if len(parts) == 2 and parts[1] == input_id else ""
        register(input_id, author_id, None, name=nickname, folder=folder)
        with db() as conn:
            author = get(conn, "SELECT * FROM authors WHERE id=?", (author_id,))
    new_numeric = None
    known_name = author.get("name") or ""
    if chosen:
        proposed = parse_id(chosen)
        if is_numeric(proposed):
            new_numeric = proposed
            proposed = site.search(proposed, known_name)
        name, first = site.profile(proposed)
    else:
        proposed = current or (None if is_numeric(input_id) else input_id)
        dead_profile = None
        if proposed:
            try:
                name, first = site.profile(proposed)
            except Missing as exc:
                dead_profile = proposed
                if not numeric:
                    mark_unavailable(input_id, author_id if author else None, str(exc))
                    raise
        if not proposed or dead_profile:
            try:
                proposed = site.search(numeric, known_name)
                name, first = site.profile(proposed)
            except Missing as exc:
                for value in {numeric, input_id, dead_profile} - {None}:
                    mark_unavailable(value, author_id if author else None, str(exc))
                raise
            if dead_profile and dead_profile != proposed:
                mark_unavailable(dead_profile, author_id if author else None, "旧主页已失效，已找到新主页")
        if alias.get("kind") == "historical" and not force:
            raise Ambiguous([{"id": proposed, "label": name}], "历史字符 ID 需要确认归属")
    with db() as conn:
        owner_id, _, _, owner = identities(conn, proposed)
    if owner and owner_id != author_id and (author or folder or anchor):
        raise Ambiguous([{"id": proposed, "label": name, "owner": owner_id, "anchor": author_id}],
                        "同一个快手主页对应两个本地档案，请先核对归属")
    if owner and owner_id != author_id:
        author_id, author = owner_id, owner
    try:
        register(input_id, author_id, proposed, name, folder, extra_id=new_numeric)
    except ValueError as exc:
        raise Ambiguous([{"id": proposed, "label": name}], str(exc)) from exc
    site.log(f"{input_id} → {proposed} · {name or author_id}")
    return author_id, proposed, name, first


def work_date(item):
    for key in ("timestamp", "createTime", "publishTime", "uploadTime"):
        try:
            stamp = int(item.get(key))
            if stamp > 100000000000:
                stamp /= 1000
            if 946684800 <= stamp <= 4102444800:
                return datetime.fromtimestamp(stamp).date().isoformat()
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    for url in [item.get("poster"), item.get("playUrl"), *(item.get("imgUrls") or [])]:
        value = legacy.extract_work_date(url) if isinstance(url, str) else ""
        if value:
            return value
    return ""
