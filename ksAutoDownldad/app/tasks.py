"""Runs recoverable archive jobs. Download URLs live only for the current scan."""

import json
import os
import random
import re
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import requests

from . import manager as legacy
from .library import (archive_paths, archive_root, cleanup, db, excluded, get, identities, now,
                      official_stats, parse_id, pending_for, register, settle_work, unavailable)
from .site import (Ambiguous, BrowserDisconnected, Missing, SiteError, Stopped, check_stop, pause,
                   resolve, session, work_date)

LOCK = threading.Lock()
PAUSE = threading.Event()
PROGRESS = {"id": None, "log": "", "message": "空闲"}
RANDOM_ACCOUNT_CONFIRM = threading.Event()
RANDOM_ACCOUNT_CONFIRM_TASK = None
IDLE_AUTHOR_STATES = {"no_updates", "complete", "preview", "skipped", "registered", "ignored", "approved", "not_due"}
RESUME_AUTHOR_STATES = {"interrupted", "failed", "running", "waiting"}
COMPLETED_AUTHOR_STATES = {"complete", "registered", "preview", "approval", "threshold_met",
                          "pending", "no_updates", "not_due", "skipped", "ignored", "approved"}
DETAILS = {
    "complete": "已完成", "partial": "存在待处理项", "failed": "失败",
    "stopped": "已停止", "no_updates": "无新作品", "approval": "超阈值，待确认",
    "threshold_met": "达到 95% 完成线，仍有作品待续传", "pending": "低于 95% 完成线，待继续下载",
    "ambiguous": "身份或目录待确认", "baseline": "需要选择增量起点", "interrupted": "检查中断",
    "registered": "身份已确认", "preview": "预览完成", "skipped": "已跳过", "ignored": "已忽略",
    "approved": "已批准", "conflict": "作品归属待核对",
    "running": "处理中", "waiting": "等待处理", "unavailable": "主页不可用 ID",
    "not_due": "未到追更时间", "nothing_due": "本轮没有到期博主",
}


def request_pause(paused):
    if paused:
        PAUSE.set()
    else:
        PAUSE.clear()


def check_pause():
    while PAUSE.is_set():
        check_stop()
        PROGRESS["message"] = "任务已暂停"
        time.sleep(0.25)
    check_stop()


def log(message):
    print(message, flush=True)
    history = PROGRESS["log"] + message + "\n"
    PROGRESS["log"] = history[-30000:].partition("\n")[2] if len(history) > 30000 else history
    PROGRESS["message"] = message


def status():
    return {"running": LOCK.locked(), "task_id": PROGRESS["id"], "log": PROGRESS["log"],
            "message": PROGRESS["message"],
            "waiting_random_account": PROGRESS["message"].startswith("随机增量更新等待账号确认")}


def confirm_random_account(task_id):
    if not LOCK.locked() or PROGRESS.get("id") != task_id or RANDOM_ACCOUNT_CONFIRM_TASK != task_id:
        raise ValueError("当前没有等待账号确认的随机增量更新任务")
    RANDOM_ACCOUNT_CONFIRM.set()


def wait_for_random_update_account(site, task_id, expected_id):
    """Verify account identity, then wait for explicit user confirmation on mismatch."""
    global RANDOM_ACCOUNT_CONFIRM_TASK
    RANDOM_ACCOUNT_CONFIRM.clear()
    RANDOM_ACCOUNT_CONFIRM_TASK = task_id
    # Load the site once to identify the current account. Re-navigating while
    # waiting would interrupt the user's manual account switch/login flow.
    site.navigate("/", delay=500)
    actual_id = site.current_account_id()
    if actual_id and expected_id and actual_id == expected_id:
        log(f"随机增量更新账号校验通过 · {actual_id}")
        RANDOM_ACCOUNT_CONFIRM_TASK = None
        return actual_id
    expected_label = expected_id or "尚未设置"
    actual_label = actual_id or "未识别到已登录账号"
    log(f"随机增量更新等待账号确认 · 设置账号 {expected_label} · 当前账号 {actual_label}。请切换到目标账号后，在本任务页点击确认")
    while True:
        check_stop()
        if RANDOM_ACCOUNT_CONFIRM.wait(timeout=0.5):
            RANDOM_ACCOUNT_CONFIRM.clear()
            site.navigate("/", delay=500)
            actual_id = site.current_account_id()
            if not actual_id:
                log("仍未识别到已登录账号，请确认快手已登录后再点确认")
                continue
            legacy.set_config("random_update_account_id", actual_id)
            log(f"用户确认使用当前登录账号 · {actual_id} · 已回填随机增量更新账号设置")
            RANDOM_ACCOUNT_CONFIRM_TASK = None
            return actual_id


def _checkpoint_row(conn, task_id):
    return get(conn, "SELECT * FROM ks_task WHERE id=?", (task_id,))


def save_checkpoint(task_id, input_id, *, position=None, index=None):
    """Persist the author currently being processed before browser work starts."""
    with db() as conn:
        task = _checkpoint_row(conn, task_id)
        current_id = task.get("checkpoint_input_id")
        if current_id:
            current = get(conn, "SELECT state FROM ks_task_author WHERE task_id=? AND input_id=?",
                          (task_id, current_id))
            if current.get("state") in RESUME_AUTHOR_STATES and current_id != input_id:
                return
        conn.execute("""UPDATE ks_task SET checkpoint_input_id=?,checkpoint_position=?,
                     checkpoint_index=?,checkpoint_state='processing',checkpoint_updated_at=? WHERE id=?""",
                     (input_id, position, index, now(), task_id))


def advance_checkpoint(task_id, input_id, *, position=None, index=None):
    """Move the durable cursor only after the current author reaches a terminal state."""
    with db() as conn:
        row = get(conn, "SELECT state FROM ks_task_author WHERE task_id=? AND input_id=?",
                   (task_id, input_id))
        if row.get("state") in RESUME_AUTHOR_STATES:
            return
        conn.execute("""UPDATE ks_task SET checkpoint_input_id=NULL,
                     checkpoint_position=?,checkpoint_index=?,checkpoint_state='next',
                     checkpoint_updated_at=? WHERE id=? AND checkpoint_input_id=?""",
                     (position + 1 if position is not None else None,
                      index + 1 if index is not None else None, now(), task_id, input_id))


def save_likes_position(task_id, position):
    """Persist the liked-list cursor while the next author card is being read."""
    with db() as conn:
        conn.execute("""UPDATE ks_task SET checkpoint_input_id=NULL,checkpoint_position=?,
                     checkpoint_index=NULL,checkpoint_state='list_reading',checkpoint_updated_at=?
                     WHERE id=? AND state='running'""", (position, now(), task_id))


def launch(kind, params):
    if not LOCK.acquire(blocking=False):
        raise ValueError("已有快手任务在运行")
    try:
        legacy.reset_task_stop()
        PAUSE.clear()
        PROGRESS.update(log="", message="正在启动")
        with db() as conn:
            task_id = conn.execute("INSERT INTO ks_task(kind,params,state,started_at) VALUES (?,?,'running',?)",
                                   (kind, json.dumps(params, ensure_ascii=False), now())).lastrowid
        PROGRESS["id"] = task_id
        threading.Thread(target=run, args=(task_id, kind, params), daemon=True).start()
        return task_id
    except BaseException:
        LOCK.release()
        raise


def continuation_info(task_id):
    """Return the durable checkpoint, with a fallback for tasks created before checkpoints."""
    with db() as conn:
        task = get(conn, "SELECT * FROM ks_task WHERE id=?", (task_id,))
        if not task:
            return None
        checkpoint_id = task.get("checkpoint_input_id")
        row = get(conn, "SELECT * FROM ks_task_author WHERE task_id=? AND input_id=?",
                   (task_id, checkpoint_id)) if checkpoint_id else {}
        if row and row.get("state") in RESUME_AUTHOR_STATES:
            source = "checkpoint"
        else:
            source = None
            row = {}
            # An author card records work that actually failed or was interrupted.
            # Prefer that author ID over a list-reading cursor, which can be ahead
            # of an earlier failed card when the task kept scanning after errors.
            rows = conn.execute("""
                SELECT * FROM ks_task_author
                WHERE task_id=? AND state IN ('interrupted','failed','running','waiting')
                ORDER BY COALESCE(position, 2147483647), rowid
            """, (task_id,)).fetchall()
            if rows:
                row = dict(rows[0])
                source = "author_state"
            elif task.get("checkpoint_state") in {"next", "list_reading"} and task["state"] in {
                    "interrupted", "stopped", "failed"}:
                if task["kind"] == "likes" and task.get("checkpoint_position"):
                    row = get(conn, """SELECT * FROM ks_task_author
                                  WHERE task_id=? AND position>=?
                                  ORDER BY position,rowid LIMIT 1""",
                              (task_id, task["checkpoint_position"]))
                    if not row:
                        row = {"input_id": None, "name": "", "position": task["checkpoint_position"],
                               "state": "waiting"}
                    source = "checkpoint"
                elif task.get("checkpoint_index") is not None:
                    params = json.loads(task["params"])
                    entries = params.get("entries") or []
                    index = task["checkpoint_index"]
                    if 0 <= index < len(entries):
                        entry = entries[index]
                        row = {"input_id": entry.get("id"), "name": entry.get("name", ""),
                               "position": None, "state": "waiting"}
                if row and source is None:
                    source = "checkpoint"
        if not source:
            rows = conn.execute("""
                SELECT * FROM ks_task_author
                WHERE task_id=? AND state IN ('interrupted','failed','running','waiting')
                ORDER BY COALESCE(position, 2147483647), rowid
            """, (task_id,)).fetchall()
            if not rows:
                return None
            row = dict(rows[0])
            source = "legacy"
        info = dict(row)
        if task["kind"] == "likes":
            position = task.get("checkpoint_position") if source == "checkpoint" else row.get("position")
            position = position or 1
            completed_states = ("complete", "registered", "preview", "approval", "baseline",
                                "threshold_met", "pending", "no_updates", "not_due")
            placeholders = ",".join("?" for _ in completed_states)
            completed = conn.execute(
                f"""SELECT COUNT(*) FROM ks_task_author
                    WHERE task_id=? AND position<? AND state IN ({placeholders})""",
                (task_id, position, *completed_states)).fetchone()[0]
            info["resume_position"] = position
            info["resume_accepted"] = completed
        else:
            info["resume_index"] = task.get("checkpoint_index") if source == "checkpoint" else None
        info["checkpoint_source"] = source
        return {"task": task, "author": info}


def continue_task(task_id):
    """Resume the existing task row from its first interrupted author."""
    if not LOCK.acquire(blocking=False):
        raise ValueError("已有快手任务在运行")
    try:
        checkpoint = continuation_info(task_id)
        if not checkpoint:
            raise ValueError("当前任务没有可继续的中断博主")
        task = checkpoint["task"]
        if task["state"] == "running":
            raise ValueError("任务正在运行")
        params = json.loads(task["params"])
        author = checkpoint["author"]
        params["resume_input_id"] = author.get("input_id")
        if task["kind"] == "likes":
            params["resume_position"] = author["resume_position"]
            params["resume_accepted"] = author["resume_accepted"]
        elif author.get("resume_index") is not None:
            params["resume_index"] = author["resume_index"]
        legacy.reset_task_stop()
        PAUSE.clear()
        PROGRESS.update(id=task_id, log=task.get("log") or "", message="继续当前任务")
        with db() as conn:
            conn.execute("UPDATE ks_task SET state='running',ended_at=NULL,error=NULL WHERE id=?", (task_id,))
        threading.Thread(target=run, args=(task_id, task["kind"], params), daemon=True).start()
        return task_id
    except BaseException:
        LOCK.release()
        raise


def begin(task_id, entry):
    with db() as conn:
        conn.execute("""INSERT OR IGNORE INTO ks_task_author(task_id,input_id,state,name,folder,position,author_id)
                     VALUES (?,?,'waiting',?,?,?,?)""",
                     (task_id, entry["id"], entry.get("name"), entry.get("folder"), entry.get("position"),
                      entry.get("anchor")))


def result(task_id, input_id, state, message=None, **values):
    values.update(state=state, message=message or DETAILS.get(state, state))
    preserved_message = None
    with db() as conn:
        current = get(conn, "SELECT state FROM ks_task_author WHERE task_id=? AND input_id=?",
                      (task_id, input_id))
        preserve_completed = (current.get("state") in COMPLETED_AUTHOR_STATES and
                              state in {"running", "failed", "interrupted"})
        if not preserve_completed:
            conn.execute("UPDATE ks_task_author SET " + ", ".join(f"{key}=?" for key in values) +
                         " WHERE task_id=? AND input_id=?", (*values.values(), task_id, input_id))
        else:
            preserved_message = current["state"]
    if state != "running":
        if preserved_message:
            preserved_label = DETAILS.get(preserved_message, preserved_message)
            log(f"{input_id} · 保留本任务已有的“{preserved_label}”状态，忽略本次结果")
        else:
            log(f"{input_id} · {values['message']}")


def policy(input_id, likes=False, fresh=False, allow_pending=False):
    with db() as conn:
        author_id, alias, identity, author = identities(conn, input_id)
        profile = identity.get("profile_id") if alias.get("kind") != "historical" else None
        dead = unavailable(conn, input_id, profile)
        if dead:
            return author_id, f"主页不可用 ID：{dead['reason']}"
        if author.get("need_confirm") and not allow_pending:
            return author_id, "已在待确认队列，等待人工批准或排除"
        if likes and excluded(conn, input_id, author_id):
            return author_id, "已排除喜欢列表提取"
        if likes and identity.get("tracking") == "archive":
            return author_id, "只保留归档"
        checked = identity.get("baseline") or author.get("last_checked")
        if likes and fresh and checked:
            due = next_tracking_check(checked, int(legacy.get_config("liked_update_days", "7")))
            if due and datetime.now() < due:
                return author_id, f"最近已检查，{due:%Y-%m-%d %H:%M:%S} 后可再次提取"
        return author_id, None


def next_tracking_check(baseline, days):
    try:
        checked = datetime.fromisoformat(baseline)
        if checked.tzinfo is not None:
            checked = checked.astimezone().replace(tzinfo=None)
        return checked + timedelta(days=days)
    except (TypeError, ValueError, OverflowError):
        return None


def record_scan_start(task_id, input_id, author_id):
    stamp = now()
    with db() as conn:
        conn.execute("UPDATE ks_task_author SET scan_started_at=? WHERE task_id=? AND input_id=?",
                     (stamp, task_id, input_id))
        conn.execute("UPDATE ks_identity SET last_scan_started_at=? WHERE author_id=?", (stamp, author_id))
    return stamp


def liked_entries(site, params, task_id):
    profile = params["my_id"]
    position = 0
    resume_position = max(1, int(params.get("resume_position") or 1))
    resume_input_id = params.get("resume_input_id")
    resuming_by_id = bool(resume_input_id)
    resume_target_found = not resume_input_id
    accepted = int(params.get("resume_accepted") or 0)
    seen = set()
    first_n = params.get("first_n", False)
    scope = f"前 {params['end']} 位符合条件的博主" if first_n else f"点赞位次 {params['start']}–{params['end']}"
    log(f"正在打开喜欢列表 {profile} · 本轮范围 {scope}")
    if resume_input_id:
        log(f"继续当前任务 · 按博主 ID {resume_input_id} 定位恢复位置")
    elif resume_position > 1:
        log(f"继续当前任务 · 从喜欢列表第 {resume_position} 条博主开始处理")
    site.navigate(f"/profile/{profile}")
    for items in site.pages("liked", profile):
        for item in items:
            check_stop()
            position += 1
            author = item.get("author") or {}
            if not author.get("id"):
                continue
            input_id = parse_id(author["id"])
            is_resume_target = False
            if not resume_target_found:
                if input_id != resume_input_id:
                    continue
                resume_target_found = True
                is_resume_target = True
                log(f"继续目标已按博主 ID 找到 · {input_id} · 当前点赞位次 {position}（任务记录位次 {resume_position}）")
            elif not resuming_by_id and position < resume_position:
                continue
            if not first_n and position > params["end"] and not is_resume_target:
                return
            if not first_n and position < params["start"] and not (resuming_by_id and resume_target_found):
                continue
            save_likes_position(task_id, position)
            with db() as conn:
                existing = get(conn, "SELECT state FROM ks_task_author WHERE task_id=? AND input_id=?",
                               (task_id, input_id))
            if existing.get("state") in COMPLETED_AUTHOR_STATES:
                if first_n:
                    accepted += 1
                log(f"喜欢列表第 {position} 条 · {input_id} 已在本任务完成，跳过")
                continue
            anchor, reason = policy(input_id, likes=True, fresh=first_n)
            if anchor in seen:
                continue
            seen.add(anchor)
            if reason and "待确认队列" in reason:
                log(f"喜欢列表第 {position} 条 · {input_id} 已在待确认队列，跳过且不访问主页")
                continue
            entry = {"id": input_id, "name": author.get("name", ""), "position": position}
            begin(task_id, {**entry, "anchor": anchor})
            if reason:
                result(task_id, input_id, "skipped", reason, author_id=anchor)
                continue
            completed = yield entry
            if completed:
                accepted += 1
                if first_n:
                    log(f"喜欢列表 · 已计入 {accepted}/{params['end']} 位博主，当前点赞位次 {position}")
            if first_n and accepted >= params["end"]:
                return
        if not first_n and position >= params["end"]:
            log(f"喜欢列表 · 已读到本轮终点，第 {position} 条点赞作品")
            return
    if first_n and accepted < params["end"]:
        log(f"喜欢列表已读完，找到 {accepted} 位符合条件的博主，目标 {params['end']} 位")
    if not resume_target_found:
        raise SiteError(f"继续目标博主 {resume_input_id} 已不在当前喜欢列表，任务停止以免跳过该博主")


def scan(site, profile, first, since="", targets=None, on_page=None, max_found=None):
    found = {}
    complete = True
    error = ""
    missing_id = False
    try:
        for page in site.pages("public", profile, first):
            check_pause()
            discovered = []
            for item in page:
                identifier = item.get("id")
                if not identifier:
                    missing_id = True
                    continue
                work_id = str(identifier)
                if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", work_id):
                    missing_id = True
                    continue
                owner = (item.get("author") or {}).get("id")
                if owner and str(owner) != profile:
                    raise SiteError("作品分页返回了不同博主，已停止此博主的检查")
                if targets is not None and work_id not in targets:
                    continue
                published = work_date(item)
                if targets is None and since and published and published < since:
                    continue
                if work_id not in found:
                    found[work_id] = (published, item)
                    discovered.append((work_id, published))
            if on_page and discovered:
                on_page(discovered)
            if targets is None:
                log(f"{profile} · 本页符合范围 {len(discovered)} 条，累计 {len(found)} 条")
            else:
                log(f"{profile} · 已找到 {len(found)}/{len(targets)} 条待续传作品")
            if targets is not None and targets <= found.keys():
                break
            if max_found is not None and len(found) > max_found:
                log(f"{profile} · 增量范围已超过阈值 {max_found}，停止继续翻页并转入待确认")
                break
    except BrowserDisconnected:
        raise
    except Exception as exc:
        complete = False
        error = str(exc)
    if missing_id:
        complete = False
        error = error or "列表包含没有可识别 ID 的作品"
    return found, complete, error


def media_slots(item):
    slots = {}
    video = item.get("playUrl")
    if isinstance(video, str) and video:
        slots["video"] = (video, ".mp4")
    images = item.get("imgUrls") or []
    if isinstance(images, list):
        for index, url in enumerate(images, 1):
            url = url if isinstance(url, str) else ""
            slots[f"image:{index}"] = (url, ".webp" if ".webp" in url else ".jpg")
    return slots


def real_size(path):
    try:
        return path.stat().st_size if path.is_file() else 0
    except OSError:
        return 0


def plan(task_id, input_id, author_id, folder, found):
    queued = []
    target_count = 0
    with db() as conn:
        source_folders = [Path(path) for path in archive_paths(conn, author_id) if Path(path).is_absolute()]
        for work_id, (published, item) in found.items():
            previous = get(conn, "SELECT * FROM works WHERE work_id=?", (work_id,))
            pending_owner = get(conn, """SELECT a.author_id FROM ks_task_work w JOIN ks_task_author a
                ON a.task_id=w.task_id AND a.input_id=w.input_id WHERE w.work_id=? AND a.author_id IS NOT NULL
                AND w.state NOT IN ('review','conflict') LIMIT 1""", (work_id,)).get("author_id")
            if (previous and previous["author_id"] != author_id) or pending_owner not in (None, author_id):
                conn.execute("""INSERT OR REPLACE INTO ks_task_work(task_id,input_id,work_id,published,state,note)
                                VALUES (?,?,?,?,'conflict',?)""",
                             (task_id, input_id, work_id, published, "作品已关联另一位本地博主"))
                target_count += 1
                continue
            if conn.execute("""SELECT 1 FROM ks_manual WHERE work_id=? AND author_id=?""", (work_id, author_id)).fetchone():
                continue
            saved = {row["slot"]: dict(row) for row in conn.execute("SELECT * FROM ks_media WHERE work_id=?", (work_id,))}
            slots = media_slots(item)
            for slot, record in saved.items():
                if slot not in slots and record["state"] == "complete":
                    path = Path(record["path"])
                    if path.is_symlink() or not record["size"] or real_size(path) != record["size"]:
                        conn.execute("""UPDATE ks_media SET state='pending',error=?
                                     WHERE work_id=? AND slot=?""", ("已登记文件缺失或大小不符", work_id, slot))
            work_queue = []
            for slot, (url, extension) in slots.items():
                name = work_id + (f"_{slot.split(':')[1]}" if slot.startswith("image:") else "")
                path = folder / (name + extension)
                existing = saved.get(slot, {})
                if existing.get("state") == "complete":
                    saved_path = Path(existing["path"])
                    if not saved_path.is_symlink() and real_size(saved_path) == existing["size"] and existing["size"]:
                        continue
                if not existing:
                    extensions = legacy.VIDEO_EXTS if slot == "video" else legacy.PHOTO_EXTS
                    path = next((source / (name + ext) for source in source_folders for ext in extensions
                                 if not (source / (name + ext)).is_symlink() and real_size(source / (name + ext))), path)
                if previous and not existing:
                    old_path = Path(previous["file_path"]) if previous.get("file_path") else None
                    if old_path and old_path.is_absolute() and not old_path.is_symlink() and (
                            old_path.parent in source_folders) and (
                            (slot == "video" and old_path.suffix.lower() in legacy.VIDEO_EXTS) or
                            (slot != "video" and old_path.stem == name and old_path.suffix.lower() in legacy.PHOTO_EXTS)
                    ) and real_size(old_path):
                        path = old_path
                size = real_size(path) if not existing and not path.is_symlink() else 0
                state = "complete" if size else "pending"
                conn.execute("""INSERT OR REPLACE INTO ks_media(work_id,slot,path,size,state,error)
                               VALUES (?,?,?,?,?,NULL)""", (work_id, slot, str(path), size, state))
                if not size and url:
                    work_queue.append((work_id, slot, path, url))
            if not work_queue and settle_work(conn, work_id, author_id, published):
                continue
            target_count += 1
            conn.execute("""INSERT OR REPLACE INTO ks_task_work(task_id,input_id,work_id,published,note)
                            VALUES (?,?,?,?,?)""",
                         (task_id, input_id, work_id, published, "" if work_queue else "本次未拿到缺失媒体的地址"))
            queued.extend(work_queue)
    return queued, target_count


def download_one(entry):
    work_id, slot, path, url = entry
    headers = {"Referer": "https://live.kuaishou.com/", "Accept-Encoding": "identity"}
    error = ""
    for _ in range(3):
        temp = None
        try:
            check_pause()
            if urlsplit(url).scheme not in ("http", "https"):
                raise ValueError("媒体地址格式无效")
            with requests.get(url, headers=headers, stream=True, timeout=(10, 20)) as response:
                response.raise_for_status()
                expected = int(response.headers.get("Content-Length") or 0)
                mime = response.headers.get("Content-Type", "").lower()
                if response.status_code != 200 or mime.startswith(("text/", "application/json")):
                    raise ValueError("CDN 未返回完整媒体文件")
                with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".ks-", suffix=".part", delete=False) as output:
                    temp = Path(output.name)
                    for chunk in response.iter_content(chunk_size=262144):
                        check_pause()
                        output.write(chunk)
                size = temp.stat().st_size
                if not size or (expected and expected != size):
                    raise ValueError("媒体文件大小与响应不符")
                os.replace(temp, path)
                with db() as conn:
                    conn.execute("UPDATE ks_media SET state='complete',size=?,error=NULL WHERE work_id=? AND slot=?",
                                 (size, work_id, slot))
                return
        except Stopped:
            break
        except requests.RequestException as exc:
            error = f"CDN 请求失败（{exc.response.status_code if exc.response is not None else type(exc).__name__}）"
            if exc.response is not None and exc.response.status_code in (401, 403, 404, 410):
                break
        except (OSError, ValueError) as exc:
            error = str(exc)
        finally:
            if temp:
                temp.unlink(missing_ok=True)
    error = error or "下载中断"
    with db() as conn:
        conn.execute("UPDATE ks_media SET state='pending',error=? WHERE work_id=? AND slot=?",
                     (error, work_id, slot))
    return error


def update_counts(conn, author_id, folder):
    photo = video = size = 0
    for path in folder.iterdir():
        if path.suffix.lower() in legacy.MEDIA_EXTS and path.is_file():
            size += real_size(path)
            if path.suffix.lower() in legacy.PHOTO_EXTS:
                photo += 1
            else:
                video += 1
    conn.execute("UPDATE authors SET photo_count=?, video_count=?, folder_size=? WHERE id=?",
                 (photo, video, size, author_id))


def process(site, task_id, entry, params, kind, processed):
    input_id = entry["id"]
    with db() as conn:
        anchor, _, _, _ = identities(conn, entry.get("anchor", input_id))
    if kind == "likes" and not params.get("download"):
        # Extraction-only jobs can still perform the optional recommendation
        # warm-up. Use the first returned page as the sample and do not turn
        # this into a full archive scan just for browsing behaviour.
        if params.get("warmup"):
            anchor, profile, name, first = resolve(
                site, input_id, force=entry.get("force", False), chosen=entry.get("chosen"),
                anchor=entry.get("anchor"), folder=entry.get("folder"),
                use_folder=entry.get("use_folder", False))
            site.warmup_works(profile, first.get("list", []) if isinstance(first, dict) else [])
            register(input_id, anchor, profile, name or entry.get("name", ""))
        else:
            register(input_id, anchor, None, entry.get("name", ""))
        if params.get("favorite"):
            legacy.set_favorite(anchor)
        result(task_id, input_id, "registered", "从喜欢列表登记", author_id=anchor)
        processed.add(anchor)
        return True
    anchor, profile, name, first = resolve(
        site, input_id, force=entry.get("force", False), chosen=entry.get("chosen"),
        anchor=entry.get("anchor"), folder=entry.get("folder"), use_folder=entry.get("use_folder", False))
    result(task_id, input_id, "running", author_id=anchor, profile_id=profile, name=name)
    if kind == "random_update" and params.get("auto_follow"):
        try:
            follow_result = site.follow_if_needed(profile)
            log(f"{input_id} · 自动关注 · {follow_result}")
        except Stopped:
            raise
        except Exception as exc:
            log(f"{input_id} · 自动关注失败（不影响作品提取）· {exc}")
    if anchor in processed:
        result(task_id, input_id, "skipped", "任务已处理同一博主", author_id=anchor)
        return False
    if kind == "likes":
        _, reason = policy(input_id, likes=True, fresh=params.get("first_n", False))
        if reason:
            result(task_id, input_id, "skipped", reason, author_id=anchor)
            return False
    processed.add(anchor)
    with db() as conn:
        _, _, identity, author = identities(conn, anchor)
    since = params.get("since")
    if since is None:
        checked = identity.get("baseline") or author.get("last_checked")
        if not checked and kind == "random_update":
            with db() as conn:
                checked = conn.execute("SELECT MAX(downloaded_at) FROM works WHERE author_id=?",
                                       (anchor,)).fetchone()[0]
            if checked:
                log(f"{input_id} · 未找到完整检查基准，使用数据库最近下载时间 {checked[:10]} 作为随机更新起点")
        since = checked[:10] if checked else None
        if since is None and not (author.get("folder_path") or author.get("downloaded_count")):
            since = ""
    if kind == "likes" and params.get("favorite"):
        legacy.set_favorite(anchor)
    if kind == "verify":
        result(task_id, input_id, "registered", author_id=anchor, name=name)
        return True
    if params.get("preview"):
        if since is None:
            result(task_id, input_id, "preview", f"主页 {profile} · 请选择增量起点",
                   author_id=anchor, name=name, folder=author.get("folder_path"), since=since)
            return True
        result(task_id, input_id, "running", author_id=anchor, name=name, since=since)
        log(f"{input_id} · 开始预览，作品起始日期 {since or '不限'}")
        record_scan_start(task_id, input_id, anchor)
        found, complete, error = scan(site, profile, first, since)
        if not complete:
            result(task_id, input_id, "interrupted", f"预览中断，已发现 {len(found)} 条 · {error}",
                   found=len(found))
            return False
        result(task_id, input_id, "preview", f"主页 {profile} · 起点 {since or '全量'}",
               author_id=anchor, name=name, folder=author.get("folder_path"), since=since, found=len(found))
        return True
    retry = entry.get("retry")
    targets = pending_for(retry, entry.get("source_id", input_id)) if retry else None
    if targets is not None and entry.get("work"):
        targets.intersection_update({entry["work"]})
    if retry and not targets:
        result(task_id, input_id, "no_updates", "没有待续传作品", author_id=anchor)
        return True
    if since is None and targets is None:
        result(task_id, input_id, "baseline", "该博主已有归档，但没有历史检查日期。请选择增量起点。",
               author_id=anchor, name=name, folder=author.get("folder_path"))
        return True
    result(task_id, input_id, "running", author_id=anchor, name=name, since=since)
    def persist_discovery(discovered):
        with db() as conn:
            conn.executemany("""INSERT OR IGNORE INTO ks_task_work(task_id,input_id,work_id,published,state)
                             VALUES (?,?,?,?,'review')""",
                             [(task_id, input_id, work_id, published) for work_id, published in discovered])

    record_scan_start(task_id, input_id, anchor)
    threshold = int(legacy.get_config("works_confirm_threshold", "400"))
    archived_before = bool(author.get("folder_path") or author.get("downloaded_count") or
                           identity.get("baseline") or author.get("last_checked"))
    if (targets is None and not entry.get("approved") and not archived_before and
            isinstance(first, dict) and first.get("total_count") is not None and
            first["total_count"] > threshold):
        register(input_id, anchor, profile, name, author.get("folder_path"))
        with db() as conn:
            conn.execute("UPDATE authors SET need_confirm=1,works_count=? WHERE id=?",
                         (first["total_count"], anchor))
        result(task_id, input_id, "approval",
               f"主页显示 {first['total_count']} 条作品，超过阈值 {threshold}，未开始分页扫描",
               author_id=anchor, found=first["total_count"])
        return True
    if targets is None:
        log(f"{input_id} · 开始检查作品，起始日期 {since or '不限'}")
    else:
        log(f"{input_id} · 开始查找 {len(targets)} 条待续传作品")
    found, complete, error = scan(site, profile, first, since or "", targets, persist_discovery,
                                  max_found=threshold if targets is None and not entry.get("approved") else None)
    log(f"{input_id} · 时间范围内找到 {len(found)} 条作品" + (f" · {error}" if error else ""))
    if (params.get("warmup") or (kind == "random_update" and params.get("auto_like"))) and complete and found:
        # Keep this separate from archive/download success. The purpose is
        # account browsing behaviour, and a CDN/detail-page issue is harmless.
        works = [item for _, (_, item) in found.items()]
        if kind == "random_update":
            account_id = site.current_account_id()
            like_count = 0
            liked_before = False
            if not account_id:
                log(f"{input_id} · 无法识别当前登录账号，本轮只回温，不点赞")
            elif not params.get("auto_like"):
                log(f"{input_id} · 已关闭自动点赞，本轮只回温")
            else:
                with db() as conn:
                    liked_before = bool(conn.execute(
                        "SELECT 1 FROM ks_author_like WHERE account_id=? AND author_id=?",
                        (account_id, anchor)).fetchone())
                    if not liked_before and any(item.get("liked") for item in works):
                        conn.execute("INSERT OR IGNORE INTO ks_author_like VALUES (?,?,?,'detected')",
                                     (account_id, anchor, now()))
                        liked_before = True
                if liked_before:
                    log(f"{input_id} · 当前账号 {account_id} 已有该博主点赞记录，本轮不重复点赞")
                else:
                    like_min = max(1, int(params.get("like_min", 1)))
                    like_max = max(like_min, int(params.get("like_max", 2)))
                    like_count = random.randint(like_min, like_max)
                    log(f"{input_id} · 当前账号 {account_id} 尚未点赞该博主，准备点赞 {like_count} 个随机作品")
            warmup_count = int(params.get("warmup_count", 2)) if params.get("warmup") else 0
            if like_count:
                warmup_count = max(warmup_count, like_count)
            outcome = site.warmup_works(
                profile, works, count=warmup_count or 1,
                seconds=int(params.get("warmup_seconds", 20)) if params.get("warmup") else 0,
                like_count=like_count)
            if account_id and (outcome.get("liked") or outcome.get("already_liked")):
                with db() as conn:
                    conn.execute("INSERT OR IGNORE INTO ks_author_like VALUES (?,?,?,'task')",
                                 (account_id, anchor, now()))
        else:
            site.warmup_works(profile, works)
    if complete and targets is None and len(found) > threshold and not entry.get("approved"):
        with db() as conn:
            conn.execute("UPDATE authors SET need_confirm=1,works_count=? WHERE id=?", (len(found), anchor))
        result(task_id, input_id, "approval",
               f"增量范围已确认至少 {threshold + 1} 条作品，超过阈值 {threshold}，已停止后续分页",
               found=threshold + 1)
        return True
    folder_path = author.get("folder_path")
    folder = Path(folder_path) if folder_path else archive_root() / legacy.sanitize_dirname(f"{name or anchor} {anchor}")
    if folder_path and (not folder.is_absolute() or not folder.is_dir()):
        old_folder = str(folder)
        root = archive_root()
        folder = root / legacy.sanitize_dirname(f"{name or anchor} {anchor}")
        log(f"{input_id} · 已登记目录不可用 · {old_folder} · 改用新目录 {folder}")
        try:
            root.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise SiteError(f"旧目录不可用，且无法创建当前下载根目录 {root} · {exc}") from exc
    folder.mkdir(parents=True, exist_ok=True)
    register(input_id, anchor, profile, name, str(folder))
    log(f"{input_id} · 正在核对本地文件并生成下载清单")
    queued, target_count = plan(task_id, input_id, anchor, folder, found)
    if targets is not None:
        log(f"{input_id} · 续传目标 {len(targets)} 条，重新找到 {len(found)} 条，刷新 {len(queued)} 个媒体地址")
        missing = targets - found.keys()
        with db() as conn:
            for work_id in missing:
                source = get(conn, """SELECT published FROM ks_task_work WHERE task_id=? AND input_id=? AND work_id=?""",
                             (retry, entry.get("source_id", input_id), work_id))
                conn.execute("""INSERT OR IGNORE INTO ks_task_work(task_id,input_id,work_id,published,note)
                             VALUES (?,?,?,?,?)""", (task_id, input_id, work_id, source.get("published"),
                                                     "本次未重新提取到该作品"))
        target_count += len(missing)
    else:
        with db() as conn:
            unknown = any(not value[0] for value in found.values())
            if complete:
                checked_at = now()
                # Delaying the checkpoint until discovery is durable keeps pending works recoverable.
                conn.execute("""UPDATE ks_identity SET baseline=MAX(COALESCE(baseline,''),?)
                             WHERE author_id=?""", (checked_at, anchor))
                if entry.get("approval_task"):
                    conn.execute("""UPDATE ks_task_author SET state='approved',message=?
                                 WHERE task_id=? AND input_id=? AND state='approval'""",
                                 (f"已批准，后续见任务 #{task_id}", entry["approval_task"], entry["source_id"]))
                    reconcile(conn, {entry["approval_task"]})
                conn.execute("""UPDATE authors SET last_checked=?,works_count=?,need_confirm=EXISTS
                             (SELECT 1 FROM ks_task_author WHERE author_id=? AND state='approval')
                             WHERE id=?""", (checked_at, len(found), anchor, anchor))
            if unknown:
                log(f"{input_id} · 日期未知的作品也纳入本轮检查")
    with db() as conn:
        conn.execute("UPDATE ks_task_author SET found=?,target=?,folder=? WHERE task_id=? AND input_id=?",
                     (len(found), target_count, str(folder), task_id, input_id))
    if queued and not legacy.is_task_stopped():
        log(f"{input_id} · 开始下载 {len(queued)} 个媒体文件")
        # The media URLs are direct CDN URLs. The browser login remains scoped to Kuaishou.
        failures = 0
        last_update = time.monotonic()
        with ThreadPoolExecutor(max_workers=params.get("workers", 4)) as pool:
            downloads = {pool.submit(download_one, item): item for item in queued}
            for index, future in enumerate(as_completed(downloads), 1):
                media_error = future.result()
                if media_error:
                    failures += 1
                    work_id, slot, _, _ = downloads[future]
                    log(f"{input_id} · 作品 {work_id} 的 {slot} 待续传 · {media_error}")
                if index == 1 or index == len(queued) or index % 5 == 0 or time.monotonic() - last_update >= 1:
                    log(f"{input_id} · 媒体处理 {index}/{len(queued)}，成功 {index - failures}，未完成 {failures}")
                    last_update = time.monotonic()
    with db() as conn:
        work_rows = conn.execute("""SELECT work_id,published FROM ks_task_work
            WHERE task_id=? AND input_id=? AND state='pending'""", (task_id, input_id)).fetchall()
        for work in work_rows:
            if work["work_id"] in found:
                settle_work(conn, work["work_id"], anchor, work["published"])
        earlier_jobs = {r[0] for r in conn.execute("""SELECT task_id FROM ks_task_author
                            WHERE author_id=? AND task_id<>? AND state IN ('pending','threshold_met','interrupted')""",
                                                      (anchor, task_id))}
        reconcile(conn, earlier_jobs)
        remaining = conn.execute("""SELECT COUNT(*) FROM ks_task_work
            WHERE task_id=? AND input_id=? AND state IN ('pending','conflict')""", (task_id, input_id)).fetchone()[0]
        conn.execute("DELETE FROM ks_task_work WHERE task_id=? AND input_id=? AND state='review'",
                     (task_id, input_id))
        official_stats(conn, anchor)
        update_counts(conn, anchor, folder)
    done = target_count - remaining
    if legacy.is_task_stopped() or not complete:
        state = "interrupted"
    elif remaining:
        state = "threshold_met" if done * 100 >= target_count * 95 else "pending"
    else:
        state = "complete" if target_count else "no_updates"
    result(task_id, input_id, state, f"{DETAILS[state]} · {done}/{target_count} 条目标作品" +
           (f" · {error}" if error else ""), found=len(found), completed=done, target=target_count)
    return True


def run(task_id, kind, params):
    fatal = ""
    fatal_state = None
    try:
        entries = params.get("entries", [])
        resume_input_id = params.get("resume_input_id")
        resume_index = params.get("resume_index")
        if resume_index is not None and entries:
            entries = entries[int(resume_index):]
        elif resume_input_id and entries:
            resume_index = next((index for index, entry in enumerate(entries)
                                 if entry.get("id") == resume_input_id), None)
            if resume_index is not None:
                entries = entries[resume_index:]
        tracking_days = int(legacy.get_config("tracking_update_days", "7")) if kind == "tracking" else 0
        started = datetime.now()
        ready = []
        seen = set()
        for entry in entries:
            if kind == "tracking":
                with db() as conn:
                    anchor, _, identity, author = identities(conn, entry["id"])
                entry = {**entry, "id": identity.get("profile_id") or entry["id"], "anchor": anchor}
            else:
                with db() as conn:
                    anchor, _, _, author = identities(conn, entry.get("anchor", entry["id"]))
            if kind == "tracking":
                if identity.get("tracking") != "track":
                    result(task_id, entry["id"], "skipped", "已退出追更名单", author_id=anchor)
                    continue
                due = next_tracking_check(identity.get("baseline") or author.get("last_checked"), tracking_days)
                if due and started < due:
                    result(task_id, entry["id"], "not_due",
                           f"下次可检查 {due:%Y-%m-%d %H:%M:%S}", author_id=anchor)
                    continue
            anchor, reason = policy(entry["id"], allow_pending=entry.get("approved", False))
            anchor = entry.get("anchor", anchor)
            if reason and "待确认队列" in reason:
                log(f"{entry['id']} · 已在待确认队列，跳过且不访问主页")
            elif reason and not entry.get("force"):
                begin(task_id, {**entry, "anchor": anchor, "name": entry.get("name") or author.get("name")})
                result(task_id, entry["id"], "unavailable", reason, author_id=anchor)
            elif anchor in seen:
                if any(item["id"] == entry["id"] for item in ready):
                    continue
                result(task_id, entry["id"], "skipped", "任务已包含同一博主", author_id=anchor)
            else:
                seen.add(anchor)
                begin(task_id, {**entry, "anchor": anchor, "name": entry.get("name") or author.get("name")})
                ready.append(entry)
        if ready or kind == "likes":
            if kind != "likes":
                log(f"本轮有 {len(ready)} 位博主待处理")
            with session(params.get("port", 9222), log, params.get("headless", False)) as (site, _):
                if kind == "random_update":
                    expected_account = (params.get("random_update_account_id") or
                                        legacy.get_config("random_update_account_id", "")).strip()
                    account_id = wait_for_random_update_account(site, task_id, expected_account)
                    params["random_update_account_id"] = account_id
                iterator = liked_entries(site, params, task_id) if kind == "likes" else iter(ready)
                value = None
                processed = set()
                attempts = 0
                while True:
                    try:
                        entry = iterator.send(value) if kind == "likes" else next(iterator)
                    except StopIteration:
                        break
                    check_pause()
                    input_id = entry["id"]
                    attempts += 1
                    entry_index = next((index for index, item in enumerate(params.get("entries", []))
                                        if item.get("id") == input_id), attempts - 1)
                    progress = (f"喜欢列表第 {entry['position']} 条" if kind == "likes"
                                else f"博主 {attempts}/{len(ready)}")
                    author_label = f"{entry['name']}（{input_id}）" if entry.get("name") else input_id
                    value = False
                    try:
                        save_checkpoint(task_id, input_id,
                                        position=entry.get("position") if kind == "likes" else None,
                                        index=entry_index if kind != "likes" else None)
                        if processed and (kind != "likes" or params.get("download")):
                            wait = random.uniform(float(legacy.get_config("delay_author_min", "8")),
                                                  float(legacy.get_config("delay_author_max", "15")))
                            log(f"博主间等待 {wait:.1f} 秒后处理 {author_label}")
                            pause(wait)
                        log(f"{progress} · 开始处理 {author_label}")
                        result(task_id, input_id, "running")
                        value = process(site, task_id, entry, params, kind, processed)
                        advance_checkpoint(task_id, input_id,
                                           position=entry.get("position") if kind == "likes" else None,
                                           index=entry_index if kind != "likes" else None)
                    except Ambiguous as exc:
                        result(task_id, input_id, "ambiguous", str(exc),
                               candidates=json.dumps(exc.candidates, ensure_ascii=False))
                        advance_checkpoint(task_id, input_id,
                                           position=entry.get("position") if kind == "likes" else None,
                                           index=entry_index if kind != "likes" else None)
                    except Missing as exc:
                        result(task_id, input_id, "skipped" if kind == "likes" else "unavailable",
                               f"主页不可用 ID：{exc}")
                        advance_checkpoint(task_id, input_id,
                                           position=entry.get("position") if kind == "likes" else None,
                                           index=entry_index if kind != "likes" else None)
                    except Stopped:
                        result(task_id, input_id, "interrupted")
                        raise
                    except BrowserDisconnected as exc:
                        message = f"浏览器连接已断开，任务中断：{exc}"
                        result(task_id, input_id, "interrupted", message)
                        log(f"{input_id} · {message}")
                        raise
                    except Exception as exc:
                        result(task_id, input_id, "failed", str(exc))
    except BrowserDisconnected as exc:
        fatal = f"浏览器连接已断开，任务已中断：{exc}"
        fatal_state = "interrupted"
        log(f"任务中断 · {fatal}")
    except Stopped as exc:
        fatal = str(exc)
    except Exception as exc:
        fatal = str(exc)
        log(f"任务中断 · {fatal}")
    finally:
        try:
            global RANDOM_ACCOUNT_CONFIRM_TASK
            if RANDOM_ACCOUNT_CONFIRM_TASK == task_id:
                RANDOM_ACCOUNT_CONFIRM_TASK = None
                RANDOM_ACCOUNT_CONFIRM.clear()
            with db() as conn:
                conn.execute("UPDATE ks_task_author SET state='interrupted' WHERE task_id=? AND state='running'", (task_id,))
                if fatal:
                    conn.execute("UPDATE ks_task_author SET state='interrupted',message=? WHERE task_id=? AND state='waiting'", (fatal, task_id))
                states = [row[0] for row in conn.execute("SELECT state FROM ks_task_author WHERE task_id=?", (task_id,))]
                if legacy.is_task_stopped():
                    state = "stopped"
                elif fatal:
                    state = fatal_state or "failed"
                elif not states and kind == "likes":
                    state = "no_updates"
                elif kind == "tracking" and states and all(s == "not_due" for s in states):
                    state = "nothing_due"
                elif all(s in IDLE_AUTHOR_STATES for s in states):
                    state = "complete"
                elif states and all(s in {"failed", "unavailable"} for s in states):
                    state = "failed"
                else:
                    state = "partial"
                log(f"任务 #{task_id} · {DETAILS[state]}")
                if state in {"complete", "no_updates", "nothing_due"}:
                    conn.execute("""UPDATE ks_task SET state=?,ended_at=?,error=?,log=?,
                                 checkpoint_input_id=NULL,checkpoint_position=NULL,
                                 checkpoint_index=NULL,checkpoint_state=NULL,checkpoint_updated_at=?
                                 WHERE id=?""", (state, now(), fatal, PROGRESS["log"], now(), task_id))
                else:
                    conn.execute("""UPDATE ks_task SET state=?,ended_at=?,error=?,log=?,
                                 checkpoint_state=CASE WHEN checkpoint_input_id IS NOT NULL
                                 THEN 'blocked' ELSE checkpoint_state END,
                                 checkpoint_updated_at=? WHERE id=?""",
                                 (state, now(), fatal, PROGRESS["log"], now(), task_id))
            cleanup()
        finally:
            LOCK.release()


def reconcile(conn, task_ids):
    for task_id in task_ids:
        rows = conn.execute("""SELECT input_id,target,state FROM ks_task_author
                              WHERE task_id=? AND state IN ('pending','threshold_met','interrupted')""", (task_id,)).fetchall()
        for row in rows:
            remaining = conn.execute("""SELECT COUNT(*) FROM ks_task_work WHERE task_id=? AND input_id=?
                AND state IN ('pending','conflict')""", (task_id, row["input_id"])).fetchone()[0]
            done = max(0, row["target"] - remaining)
            if row["state"] == "interrupted":
                conn.execute("UPDATE ks_task_author SET completed=? WHERE task_id=? AND input_id=?",
                             (done, task_id, row["input_id"]))
                continue
            state = "complete" if not remaining else "threshold_met" if done * 100 >= row["target"] * 95 else "pending"
            conn.execute("""UPDATE ks_task_author SET state=?,completed=?,message=?
                         WHERE task_id=? AND input_id=?""", (state, done, DETAILS[state], task_id, row["input_id"]))
        states = [r[0] for r in conn.execute("SELECT state FROM ks_task_author WHERE task_id=?", (task_id,))]
        if states and all(state in IDLE_AUTHOR_STATES for state in states):
            conn.execute("UPDATE ks_task SET state='complete' WHERE id=? AND state='partial'", (task_id,))


def finalize(task_id, input_id, work_id, note):
    with db() as conn:
        row = get(conn, """SELECT a.author_id,w.state FROM ks_task_work w JOIN ks_task_author a
            ON a.task_id=w.task_id AND a.input_id=w.input_id WHERE w.task_id=? AND w.input_id=? AND w.work_id=?""",
                  (task_id, input_id, work_id))
        if row.get("state") != "pending":
            raise ValueError("该作品已处理")
        stamp = now()
        conn.execute("INSERT OR REPLACE INTO ks_manual VALUES (?,?,?,?)", (work_id, row["author_id"], note, stamp))
        conn.execute("""UPDATE ks_task_work SET state='manual',note=?,confirmed_at=? WHERE work_id=? AND state='pending'
                     AND EXISTS(SELECT 1 FROM ks_task_author a WHERE a.task_id=ks_task_work.task_id
                         AND a.input_id=ks_task_work.input_id AND a.author_id=?)""",
                     (note, stamp, work_id, row["author_id"]))
        job_ids = {r[0] for r in conn.execute("""SELECT task_id FROM ks_task_author
                                                WHERE author_id=?""", (row["author_id"],))}
        reconcile(conn, job_ids)
