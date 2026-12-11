"""dy_web.py - 抖音博主管理 Web 界面

基于 dy_pipeline.py 的 SQLite 数据库（dy_manager.db），提供 Web 管理界面。
不修改 dy_pipeline.py。

启动:
  python dy_web.py
然后浏览器访问 http://127.0.0.1:5001

功能:
  - 统计面板（总博主、总作品、近7天下载、TOP5）
  - 博主列表（搜索、删除）
  - 博主详情（已下载作品列表）
  - 一键增量下载（后台执行，只下新作品）
  - 提取新博主（后台执行）
"""
import io
import html
import json
import os
import re
import sys
import threading
import sqlite3
import uuid
from datetime import datetime
from flask import Flask, request, jsonify, send_file

import dy_pipeline

app = Flask(__name__)

DEFAULT_WORKERS = dy_pipeline.DEFAULT_WORKERS

# 全局下载状态
download_status = {
    "running": False,
    "message": "空闲",
    "start_time": "",
    "author_count": 0,
    "log": "",
}
library_scan_events = {}


def fmt_ts(ts):
    """Unix 秒时间戳 → 可读时间字符串"""
    if not ts:
        return "从未"
    try:
        return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M")
    except Exception:
        return str(ts)


def init_review_db():
    """Initialize review and creator-organization tables for the Web application."""
    conn = dy_pipeline.get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS rating_dimensions (
            dimension_id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            target_type TEXT NOT NULL CHECK (target_type IN ('work', 'author')),
            is_active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS rating_dimension_versions (
            dimension_id INTEGER NOT NULL,
            version INTEGER NOT NULL,
            answer_type TEXT NOT NULL CHECK (answer_type IN ('rating', 'text')),
            definition TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            PRIMARY KEY (dimension_id, version),
            FOREIGN KEY (dimension_id) REFERENCES rating_dimensions(dimension_id)
        );
        CREATE TABLE IF NOT EXISTS content_evaluations (
            evaluation_id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_type TEXT NOT NULL CHECK (target_type IN ('work', 'author')),
            target_id TEXT NOT NULL,
            dimension_id INTEGER NOT NULL,
            definition_version INTEGER NOT NULL,
            value TEXT,
            status TEXT NOT NULL CHECK (status IN ('rated', 'uncertain', 'not_applicable')),
            source TEXT NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'model_assisted')),
            note TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (dimension_id, definition_version)
                REFERENCES rating_dimension_versions(dimension_id, version),
            UNIQUE (target_type, target_id, dimension_id, definition_version)
        );
        CREATE TABLE IF NOT EXISTS evaluation_history (
            history_id INTEGER PRIMARY KEY AUTOINCREMENT,
            evaluation_id INTEGER NOT NULL,
            old_value TEXT,
            old_status TEXT,
            old_source TEXT,
            old_note TEXT,
            new_value TEXT,
            new_status TEXT NOT NULL,
            new_source TEXT NOT NULL,
            new_note TEXT NOT NULL DEFAULT '',
            changed_at TEXT NOT NULL,
            FOREIGN KEY (evaluation_id) REFERENCES content_evaluations(evaluation_id)
        );
        CREATE INDEX IF NOT EXISTS idx_evaluations_target
            ON content_evaluations(target_type, target_id);
        CREATE TABLE IF NOT EXISTS author_categories (
            category_id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS author_category_assignments (
            author_id TEXT NOT NULL,
            category_id INTEGER NOT NULL,
            rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
            PRIMARY KEY (author_id, category_id),
            FOREIGN KEY (category_id) REFERENCES author_categories(category_id)
        );
        CREATE TABLE IF NOT EXISTS collections (
            collection_id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            target_type TEXT NOT NULL CHECK(target_type IN ('author','work')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(name,target_type)
        );
        CREATE TABLE IF NOT EXISTS collection_members (
            collection_id INTEGER NOT NULL,
            target_type TEXT NOT NULL CHECK(target_type IN ('author','work')),
            target_id TEXT NOT NULL,
            added_at TEXT NOT NULL,
            PRIMARY KEY(collection_id,target_type,target_id),
            FOREIGN KEY(collection_id) REFERENCES collections(collection_id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_collection_members_target
            ON collection_members(target_type,target_id);
        CREATE TABLE IF NOT EXISTS smart_filters (
            filter_id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            target_type TEXT NOT NULL CHECK(target_type IN ('author','work')),
            definition_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
    """)
    author_columns = {row[1] for row in conn.execute("PRAGMA table_info(authors)")}
    if "favorite" not in author_columns:
        conn.execute("ALTER TABLE authors ADD COLUMN favorite INTEGER NOT NULL DEFAULT 0")
    if "deleted_at" not in author_columns:
        conn.execute("ALTER TABLE authors ADD COLUMN deleted_at TEXT")
    conn.commit()
    conn.close()


def recover_interrupted_operations():
    """Mark operations left running by a previous process as interrupted."""
    now=datetime.now().isoformat()
    conn=dy_pipeline.get_db()
    conn.execute("UPDATE download_tasks SET status='interrupted',finished_at=?,summary=CASE WHEN summary='' THEN '进程退出时任务仍在运行' ELSE summary END WHERE status='running'",
                 (now,))
    conn.execute("UPDATE library_scans SET status='interrupted',finished_at=?,updated_at=? WHERE status='running'",
                 (now,now))
    conn.execute("UPDATE library_scan_directories SET status='queued' WHERE status='running'")
    conn.commit();conn.close()


# ========== 数据查询 ==========

def get_stats():
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM authors WHERE deleted_at IS NULL")
    total_authors = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works WHERE author_id IN (SELECT author_id FROM authors WHERE deleted_at IS NULL)")
    total_works = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works WHERE downloaded_at >= date('now', '-7 days') AND author_id IN (SELECT author_id FROM authors WHERE deleted_at IS NULL)")
    recent_works = c.fetchone()[0]
    c.execute("SELECT nickname, downloaded_count FROM authors WHERE deleted_at IS NULL ORDER BY downloaded_count DESC LIMIT 5")
    top_authors = c.fetchall()
    conn.close()
    return {
        "total_authors": total_authors,
        "total_works": total_works,
        "recent_works": recent_works,
        "top_authors": top_authors,
    }


def get_authors(search="", page=1, per_page=50, category_id=None, favorite_only=False, uncategorized_only=False):
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    conditions = ["a.deleted_at IS NULL"]
    params = []
    if search:
        conditions.append("(a.author_id LIKE ? OR a.nickname LIKE ? OR a.sec_uid LIKE ?)")
        params.extend([f"%{search}%", f"%{search}%", f"%{search}%"])
    if category_id:
        conditions.append("EXISTS (SELECT 1 FROM author_category_assignments ca WHERE ca.author_id=a.author_id AND ca.category_id=?)")
        params.append(category_id)
    if favorite_only:
        conditions.append("a.favorite=1")
    if uncategorized_only:
        conditions.append("NOT EXISTS (SELECT 1 FROM author_category_assignments ca WHERE ca.author_id=a.author_id)")
    where = "WHERE " + " AND ".join(conditions)
    # 总数
    c.execute(f"SELECT COUNT(1) FROM authors a {where}", params)
    total = c.fetchone()[0]
    # 分页查询
    offset = (page - 1) * per_page
    c.execute(f"""SELECT a.author_id, a.nickname, a.sec_uid, a.aweme_count,
                        a.last_checked, a.photo_count, a.video_count, a.first_seen,
                        a.folder_path, a.favorite
                 FROM authors a {where}
                 ORDER BY (a.photo_count + a.video_count) DESC
                 LIMIT ? OFFSET ?""",
              params + [per_page, offset])
    rows = c.fetchall()
    conn.close()
    return rows, total


def get_author_detail(author_id):
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("""SELECT author_id, nickname, sec_uid, aweme_count,
                        last_checked, downloaded_count, first_seen, folder_path
                 FROM authors WHERE author_id = ? AND deleted_at IS NULL""", (author_id,))
    author = c.fetchone()
    if not author:
        conn.close()
        return None, None
    c.execute("""SELECT aweme_id, aweme_type, create_time, downloaded_at, file_path
                 FROM works WHERE author_id = ? ORDER BY create_time DESC""", (author_id,))
    works = c.fetchall()
    conn.close()
    return author, works


def get_all_author_ids():
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("SELECT author_id FROM authors WHERE deleted_at IS NULL")
    rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]


def get_duplicate_authors():
    """找出名字相同但 id 不同的博主（疑似重复）"""
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("""SELECT nickname, COUNT(*) AS cnt, GROUP_CONCAT(author_id, ',') AS ids
                 FROM authors
                 WHERE nickname IS NOT NULL AND nickname != '' AND deleted_at IS NULL
                 GROUP BY nickname
                 HAVING cnt > 1
                 ORDER BY cnt DESC""")
    rows = c.fetchall()
    conn.close()
    return rows


def delete_author(author_id):
    conn = dy_pipeline.get_db()
    conn.execute("UPDATE authors SET deleted_at=? WHERE author_id=? AND deleted_at IS NULL",
                 (datetime.now().isoformat(), author_id))
    conn.commit()
    conn.close()


def _author_is_deleted(author_id):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT deleted_at FROM authors WHERE author_id=?", (author_id,)).fetchone()
    conn.close()
    return not row or row["deleted_at"] is not None


# ========== 后台任务 ==========

def run_auto_background(kwargs):
    global download_status
    download_status["running"] = True
    download_status["message"] = kwargs.pop("_msg", "正在执行...")
    download_status["start_time"] = datetime.now().isoformat()
    download_status["author_count"] = kwargs.pop("_count", 0)
    download_status["log"] = ""
    dy_pipeline.CANCEL_EVENT.clear()
    plan_snapshot=kwargs.pop("_plan_snapshot",None)

    buf = io.StringIO()
    stop = threading.Event()

    def snapshot():
        while not stop.is_set():
            try:
                download_status["log"] = buf.getvalue()
            except Exception:
                pass
            stop.wait(0.5)

    snap_thread = threading.Thread(target=snapshot, daemon=True)
    snap_thread.start()

    old_stdout = sys.stdout
    sys.stdout = buf
    try:
        ok = dy_pipeline.run_auto(plan_snapshot=plan_snapshot, **kwargs)
        download_status["message"] = "✅ 完成" if ok else "❌ 任务未完成（见上方日志）"
    except BaseException as e:
        download_status["message"] = f"❌ 异常: {e}"
    finally:
        sys.stdout = old_stdout
        download_status["log"] = buf.getvalue()
        stop.set()
        download_status["running"] = False


# ========== Flask 路由 ==========

@app.route("/")
def index():
    return render_index(get_stats())


@app.route("/authors")
def authors_page():
    search = request.args.get("search", "")
    try:
        page = int(request.args.get("page", 1))
    except (ValueError, TypeError):
        page = 1
    if page < 1:
        page = 1
    category_id = request.args.get("category", type=int)
    favorite_only = request.args.get("favorite") == "1"
    uncategorized_only = request.args.get("uncategorized") == "1"
    authors, total = get_authors(search, page, 50, category_id, favorite_only, uncategorized_only)
    conn = dy_pipeline.get_db()
    categories = conn.execute("SELECT category_id, name FROM author_categories ORDER BY name COLLATE NOCASE").fetchall()
    conn.close()
    return render_authors(authors, search, page, total, 50, categories, category_id, favorite_only, uncategorized_only)


@app.route("/trash")
def trash_page():
    conn = dy_pipeline.get_db()
    authors = conn.execute("SELECT author_id,nickname,folder_path,deleted_at FROM authors WHERE deleted_at IS NOT NULL ORDER BY deleted_at DESC").fetchall()
    conn.close()
    return render_trash(authors)


@app.route("/manual-review")
def manual_review_page():
    conn = dy_pipeline.get_db()
    rows = conn.execute("""SELECT p.author_id,p.aweme_id,p.status,p.attempts,p.last_error,
                                  a.nickname,pm.target_path,pm.media_index,pm.status AS media_status
                           FROM pending_works p
                           LEFT JOIN authors a ON a.author_id=p.author_id
                           LEFT JOIN pending_media pm ON pm.author_id=p.author_id AND pm.aweme_id=p.aweme_id
                           WHERE p.status IN ('retry','failed','manual_review')
                           ORDER BY p.updated_at DESC""").fetchall()
    conn.close()
    return render_manual_review(rows)


@app.route("/authors/<author_id>")
def author_detail_page(author_id):
    author, works = get_author_detail(author_id)
    if not author:
        return "博主不存在", 404
    return render_author_detail(author, works)


@app.route("/duplicates")
def duplicates_page():
    return render_duplicates(get_duplicate_authors())


@app.route("/pending")
def pending_page():
    threshold = dy_pipeline.get_config("works_confirm_threshold", "500")
    pending = [author for author in dy_pipeline.get_pending_authors()
               if not _author_is_deleted(author["author_id"])]
    return render_pending(pending, threshold)


@app.route("/extract")
def extract_page():
    return render_extract()


@app.route("/library-health")
def library_health_page():
    return render_library_health()


@app.route("/tasks")
def task_center_page():
    return render_task_center()


@app.route("/collections")
def collections_page():
    return render_collections()


@app.route("/settings")
def settings_page():
    skip_days = dy_pipeline.get_config("skip_downloaded_days", "3")
    threshold = dy_pipeline.get_config("works_confirm_threshold", "500")
    download_dir = dy_pipeline.get_config("download_dir", dy_pipeline.BASE_DIR)
    return render_settings(skip_days, threshold, download_dir)


@app.route("/reviews")
def reviews_page():
    return render_reviews()


@app.route("/review-settings")
def review_settings_page():
    return render_review_settings()


@app.route("/api/incremental", methods=["POST"])
def api_incremental():
    if download_status["running"]:
        return jsonify({"ok": False, "error": "已有下载任务在运行"})
    data = request.get_json() or {}
    ids = data.get("ids")
    workers = int(data.get("workers", DEFAULT_WORKERS))
    author_ids = ids if ids else get_all_author_ids()
    if not author_ids:
        return jsonify({"ok": False, "error": "数据库暂无博主，请先提取"})
    thread = threading.Thread(
        target=run_auto_background,
        args=({"user_ids": author_ids, "workers": workers,
               "_msg": f"正在增量下载 {len(author_ids)} 个博主...",
               "_count": len(author_ids)},),
        daemon=True,
    )
    thread.start()
    return jsonify({"ok": True, "message": f"开始增量下载 {len(author_ids)} 个博主"})


@app.route("/api/extract", methods=["POST"])
def api_extract():
    if download_status["running"]:
        return jsonify({"ok": False, "error": "已有任务在运行"})
    data = request.get_json() or {}
    workers = int(data.get("workers", DEFAULT_WORKERS))
    mode = data.get("mode", "ids")

    if mode == "likes":
        skip_days = int(dy_pipeline.get_config("skip_downloaded_days", "3"))
        loop_count = int(data.get("loop_count", 1))
        if loop_count < 1:
            loop_count = 1
        top_count = int(data.get("top_count", 0))

        if top_count > 0:
            # 前 N 个新博主模式：跳过最近 skip_days 天已下载的
            kwargs = {
                "from_likes": True,
                "like_top_count": top_count,
                "skip_days": skip_days,
                "workers": workers,
                "loop_count": loop_count,
                "_msg": f"正在提取前 {top_count} 个新博主 (循环{loop_count}次, 跳过最近{skip_days}天已下载)...",
                "_count": top_count * loop_count,
            }
        else:
            try:
                start = int(data.get("start", 1))
                end = int(data.get("end", 30))
            except (ValueError, TypeError):
                return jsonify({"ok": False, "error": "范围必须是数字"})
            if start < 1 or end < start:
                return jsonify({"ok": False, "error": "范围无效，需 1 ≤ start ≤ end"})
            kwargs = {
                "from_likes": True,
                "like_range": (start, end),
                "skip_days": skip_days,
                "workers": workers,
                "loop_count": loop_count,
                "_msg": f"正在从喜欢列表提取并下载 (范围{start}-{end}, 循环{loop_count}次)...",
                "_count": (end - start + 1) * loop_count,
            }
    else:
        ids_text = (data.get("ids") or "").strip()
        ids = [x.strip() for x in re.split(r"[\s,]+", ids_text) if x.strip()]
        if not ids:
            return jsonify({"ok": False, "error": "请输入博主ID / 抖音号 / secUid"})
        kwargs = {
            "user_ids": ids,
            "workers": workers,
            "_msg": f"正在提取并下载 {len(ids)} 个博主...",
            "_count": len(ids),
        }

    thread = threading.Thread(target=run_auto_background, args=(kwargs,), daemon=True)
    thread.start()
    return jsonify({"ok": True, "message": "开始执行"})


def build_plan_preview_authors(candidates):
    conn=dy_pipeline.get_db();result=[]
    for candidate in candidates:
        sec_uid=str(candidate.get("secUid") or "")
        candidate_id=str(candidate.get("uniqueId") or candidate.get("shortId") or sec_uid)
        row=conn.execute("""SELECT author_id,nickname,last_checked,downloaded_count FROM authors
                            WHERE author_id IN (?,?,?) OR sec_uid=? LIMIT 1""",
                         (candidate_id,sec_uid,str(candidate.get("shortId") or ""),sec_uid)).fetchone()
        result.append({"lookup_id":sec_uid or candidate_id,"author_id":row["author_id"] if row else candidate_id,
                       "nickname":(candidate.get("nickname") or (row["nickname"] if row else "")),
                       "last_checked":row["last_checked"] if row else 0,
                       "downloaded_count":row["downloaded_count"] if row else 0,
                       "known_author":bool(row),"source":candidate.get("fromDesc","")})
    conn.close();return result


def run_plan_preview(preview_id):
    conn=dy_pipeline.get_db();row=conn.execute("SELECT request_json FROM download_plan_previews WHERE preview_id=?",(preview_id,)).fetchone()
    if not row:conn.close();return
    request_data=json.loads(row["request_json"]);conn.close()
    try:
        mode=request_data.get("mode","ids")
        if mode=="ids":
            ids=[value for value in re.split(r"[\s,]+",str(request_data.get("ids") or "").strip()) if value]
            if not ids:raise ValueError("请输入博主 ID")
            candidates=[{"secUid":value,"uniqueId":value} for value in ids]
        else:
            top_count=int(request_data.get("top_count",0));loop_count=int(request_data.get("loop_count",1))
            if top_count>0 and loop_count!=1:
                raise ValueError("前 N 新博主模式循环多轮时无法在一次预览中准确展开后续批次，请直接开始或将循环设为 1")
            with sync_playwright() as playwright:
                browser,context,_=dy_pipeline.connect_chrome_cdp(playwright,9222,False)
                page=context.new_page()
                if not dy_pipeline.ensure_logged_in(page):
                    browser.close();raise ValueError("需要先在打开的 Chrome 中登录抖音")
                if top_count>0:
                    candidates=dy_pipeline.extract_liked_new_authors(page,top_count,
                                int(dy_pipeline.get_config("skip_downloaded_days","3")))
                else:
                    start=int(request_data.get("start",1));end=int(request_data.get("end",30))
                    if start<1 or end<start:browser.close();raise ValueError("喜欢列表范围无效")
                    candidates=dy_pipeline.extract_liked_authors(page,start,end)
                browser.close()
            if not candidates:raise ValueError("未能从喜欢列表提取到博主")
        authors=build_plan_preview_authors(candidates)
        threshold=int(dy_pipeline.get_config("works_confirm_threshold","500"))
        result={"mode":mode,"authors":authors,"target_author_count":len(authors),
                "threshold":threshold,"loop_count":int(request_data.get("loop_count",1)),
                "note":"作品数和阈值结果需打开每位博主主页后才能确定，此处显示当前已知归档状态。"}
        conn=dy_pipeline.get_db();conn.execute("UPDATE download_plan_previews SET status='ready',result_json=?,updated_at=? WHERE preview_id=?",
              (json.dumps(result,ensure_ascii=False),datetime.now().isoformat(),preview_id));conn.commit();conn.close()
    except Exception as exc:
        conn=dy_pipeline.get_db();conn.execute("UPDATE download_plan_previews SET status='failed',error=?,updated_at=? WHERE preview_id=?",
              (str(exc)[:1000],datetime.now().isoformat(),preview_id));conn.commit();conn.close()


@app.route("/api/plan-previews",methods=["POST"])
def api_create_plan_preview():
    if download_status["running"]:return jsonify({"ok":False,"error":"已有任务在运行"}),409
    data=request.get_json() or {};mode=data.get("mode","ids")
    if mode not in ("ids","likes"):return jsonify({"ok":False,"error":"任务类型无效"}),400
    conn=dy_pipeline.get_db()
    active=conn.execute("SELECT 1 FROM download_plan_previews WHERE status='running' LIMIT 1").fetchone()
    if active:conn.close();return jsonify({"ok":False,"error":"已有计划正在提取"}),409
    preview_id=uuid.uuid4().hex;now=datetime.now().isoformat()
    conn.execute("INSERT INTO download_plan_previews(preview_id,status,request_json,created_at,updated_at) VALUES(?,'running',?,?,?)",
                 (preview_id,json.dumps(data,ensure_ascii=False),now,now));conn.commit();conn.close()
    threading.Thread(target=run_plan_preview,args=(preview_id,),daemon=True).start()
    return jsonify({"ok":True,"preview_id":preview_id})


@app.route("/api/plan-previews/<preview_id>")
def api_get_plan_preview(preview_id):
    conn=dy_pipeline.get_db();row=conn.execute("SELECT * FROM download_plan_previews WHERE preview_id=?",(preview_id,)).fetchone();conn.close()
    if not row:return jsonify({"ok":False,"error":"计划预览不存在"}),404
    return jsonify({"preview_id":row["preview_id"],"status":row["status"],"result":json.loads(row["result_json"]),"error":row["error"]})


@app.route("/api/plan-previews/<preview_id>/start",methods=["POST"])
def api_start_plan_preview(preview_id):
    if download_status["running"]:return jsonify({"ok":False,"error":"已有任务在运行"}),409
    conn=dy_pipeline.get_db();row=conn.execute("SELECT * FROM download_plan_previews WHERE preview_id=?",(preview_id,)).fetchone()
    if not row or row["status"]!="ready":
        conn.close();return jsonify({"ok":False,"error":"计划尚未准备好"}),409
    plan=json.loads(row["result_json"]);request_data=json.loads(row["request_json"])
    authors=plan.get("authors",[]);ids=[author["lookup_id"] for author in authors]
    if not ids:conn.close();return jsonify({"ok":False,"error":"计划中没有目标博主"}),400
    changed=conn.execute("UPDATE download_plan_previews SET status='started',updated_at=? WHERE preview_id=? AND status='ready'",
                         (datetime.now().isoformat(),preview_id)).rowcount
    conn.commit();conn.close()
    if not changed:return jsonify({"ok":False,"error":"计划已被启动"}),409
    kwargs={"user_ids":ids,"workers":int(request_data.get("workers",DEFAULT_WORKERS)),
            "_msg":f"按已确认计划处理 {len(ids)} 个博主...","_count":len(ids),
            "_plan_snapshot":plan}
    thread=threading.Thread(target=run_auto_background,args=(kwargs,),daemon=True);thread.start()
    return jsonify({"ok":True,"message":"已按计划开始"})


@app.route("/api/status")
def api_status():
    return jsonify(download_status)


@app.route("/api/tasks/cancel", methods=["POST"])
def api_cancel_current_task():
    if not download_status["running"]:
        return jsonify({"ok": False, "error": "当前没有运行中的下载任务"}), 409
    dy_pipeline.CANCEL_EVENT.set()
    download_status["message"]="正在安全停止当前任务…"
    return jsonify({"ok": True})


@app.route("/api/tasks")
def api_tasks():
    conn=dy_pipeline.get_db()
    rows=conn.execute("SELECT * FROM download_tasks ORDER BY started_at DESC LIMIT 100").fetchall()
    conn.close()
    return jsonify([dict(row) for row in rows])


@app.route("/api/tasks/<task_id>")
def api_task_detail(task_id):
    conn=dy_pipeline.get_db()
    task=conn.execute("SELECT * FROM download_tasks WHERE task_id=?",(task_id,)).fetchone()
    if not task:conn.close();return jsonify({"ok":False,"error":"任务不存在"}),404
    authors=conn.execute("""SELECT ta.*,a.nickname,
                              (SELECT COUNT(*) FROM pending_works p WHERE p.author_id=ta.author_id AND p.last_task_id=ta.task_id) AS pending_count
                           FROM task_authors ta LEFT JOIN authors a ON a.author_id=ta.author_id
                           WHERE ta.task_id=? ORDER BY ta.updated_at""",(task_id,)).fetchall()
    pending=conn.execute("""SELECT p.author_id,p.aweme_id,p.aweme_type,p.status,p.attempts,p.last_error,
                                  a.nickname FROM pending_works p LEFT JOIN authors a ON a.author_id=p.author_id
                           WHERE p.last_task_id=? AND p.status IN ('retry','failed','manual_review')
                           ORDER BY p.updated_at DESC""",(task_id,)).fetchall()
    events=conn.execute("""SELECT event_type,author_id,aweme_id,message,created_at FROM task_events
                           WHERE task_id=? ORDER BY event_id DESC LIMIT 100""",(task_id,)).fetchall()
    conn.close();return jsonify({"task":dict(task),"authors":[dict(row) for row in authors],
                                 "pending_works":[dict(row) for row in pending],
                                 "events":[dict(row) for row in reversed(events)]})


@app.route("/api/tasks/<task_id>/retry",methods=["POST"])
def api_retry_task_works(task_id):
    if download_status["running"]:return jsonify({"ok":False,"error":"已有任务在运行"}),409
    data=request.get_json() or {};work_ids=data.get("aweme_ids")
    if not isinstance(work_ids,list) or not work_ids:return jsonify({"ok":False,"error":"请选择至少一条待处理作品"}),400
    conn=dy_pipeline.get_db()
    placeholders=",".join("?" for _ in work_ids)
    rows=conn.execute(f"""SELECT aweme_id FROM pending_works WHERE last_task_id=?
                             AND status IN ('retry','failed','manual_review')
                             AND aweme_id IN ({placeholders})""",[task_id,*[str(item) for item in work_ids]]).fetchall()
    conn.close()
    selected=[row["aweme_id"] for row in rows]
    if not selected:return jsonify({"ok":False,"error":"所选作品不属于此任务的待处理项"}),400
    download_status.update({"running":True,"message":f"正在续传所选 {len(selected)} 个作品…",
                            "start_time":datetime.now().isoformat(),"author_count":0,"log":""})
    threading.Thread(target=run_pending_retry_background,args=(None,selected,task_id),daemon=True).start()
    return jsonify({"ok":True,"message":f"已开始续传 {len(selected)} 个作品"})


def start_library_scan(scan_id):
    event = threading.Event()
    library_scan_events[scan_id] = event

    def run():
        try:
            dy_pipeline.run_library_scan(scan_id, event)
        finally:
            library_scan_events.pop(scan_id, None)

    threading.Thread(target=run, daemon=True).start()


@app.route("/api/library-scans", methods=["GET", "POST"])
def api_library_scans():
    conn = dy_pipeline.get_db()
    if request.method == "GET":
        rows = conn.execute("""SELECT scan_id,root_path,status,scan_mode,scanned_files,enumerated_files,issue_count,
                                      current_directory,started_at,updated_at,finished_at,error
                               FROM library_scans ORDER BY started_at DESC LIMIT 50""").fetchall()
        conn.close()
        return jsonify([dict(row) for row in rows])
    data = request.get_json() or {}
    root_path = os.path.abspath(os.path.expanduser(str(data.get("root_path") or "").strip()))
    if not root_path or not os.path.isdir(root_path):
        conn.close()
        return jsonify({"ok": False, "error": "请选择存在的目录"}), 400
    scan_mode = data.get("scan_mode", "full")
    try:
        scan_id = dy_pipeline.create_library_scan(root_path, scan_mode)
    except ValueError as exc:
        conn.close()
        return jsonify({"ok": False, "error": str(exc)}), 400
    conn.close()
    start_library_scan(scan_id)
    return jsonify({"ok": True, "scan_id": scan_id})


@app.route("/api/library-scans/<scan_id>")
def api_library_scan_detail(scan_id):
    try:
        page = max(1, int(request.args.get("page", "1")))
        per_page = min(200, max(1, int(request.args.get("per_page", "50"))))
    except ValueError:
        return jsonify({"ok": False, "error": "分页参数无效"}), 400
    conn = dy_pipeline.get_db()
    scan = conn.execute("SELECT * FROM library_scans WHERE scan_id=?", (scan_id,)).fetchone()
    if not scan:
        conn.close()
        return jsonify({"ok": False, "error": "体检任务不存在"}), 404
    rows = conn.execute("""SELECT * FROM library_issues WHERE scan_id=? ORDER BY issue_id DESC
                            LIMIT ? OFFSET ?""", (scan_id, per_page, (page - 1) * per_page)).fetchall()
    counts = conn.execute("SELECT issue_type,COUNT(*) AS count FROM library_issues WHERE scan_id=? GROUP BY issue_type",
                          (scan_id,)).fetchall()
    conn.close()
    return jsonify({"scan": dict(scan), "issues": [dict(row) for row in rows],
                    "issue_counts": [dict(row) for row in counts], "page": page,
                    "per_page": per_page})


@app.route("/api/library-scans/<scan_id>/cancel", methods=["POST"])
def api_cancel_library_scan(scan_id):
    event = library_scan_events.get(scan_id)
    if not event:
        return jsonify({"ok": False, "error": "体检任务当前没有运行"}), 409
    event.set()
    return jsonify({"ok": True})


@app.route("/api/library-scans/<scan_id>/resume", methods=["POST"])
def api_resume_library_scan(scan_id):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT status FROM library_scans WHERE scan_id=?", (scan_id,)).fetchone()
    if not row:
        conn.close()
        return jsonify({"ok": False, "error": "体检任务不存在"}), 404
    if row["status"] == "running" or scan_id in library_scan_events:
        conn.close()
        return jsonify({"ok": False, "error": "体检任务正在运行"}), 409
    if row["status"] == "completed":
        conn.close()
        return jsonify({"ok": False, "error": "已完成的体检任务不能继续"}), 409
    conn.execute("UPDATE library_scans SET status='queued',finished_at=NULL WHERE scan_id=?", (scan_id,))
    conn.commit()
    conn.close()
    start_library_scan(scan_id)
    return jsonify({"ok": True})


@app.route("/api/library-issues/<int:issue_id>/resolve", methods=["POST"])
def api_resolve_library_issue(issue_id):
    data=request.get_json() or {};action=data.get("action")
    conn=dy_pipeline.get_db()
    issue=conn.execute("SELECT * FROM library_issues WHERE issue_id=?",(issue_id,)).fetchone()
    if not issue:conn.close();return jsonify({"ok":False,"error":"体检问题不存在"}),404
    if issue["status"]!="open":conn.close();return jsonify({"ok":False,"error":"问题已处理"}),409
    now=datetime.now().isoformat()
    if action=="associate":
        author_id=str(data.get("author_id") or issue["author_id"] or "").strip()
        aweme_id=str(data.get("aweme_id") or issue["aweme_id"] or "").strip()
        if not author_id or not aweme_id or not os.path.isfile(issue["file_path"]):
            conn.close();return jsonify({"ok":False,"error":"需要有效的博主 ID、作品 ID 和现存文件"}),400
        scan=conn.execute("SELECT root_path FROM library_scans WHERE scan_id=?",(issue["scan_id"],)).fetchone()
        root=os.path.realpath(scan["root_path"])
        try:inside=os.path.commonpath([root,os.path.realpath(issue["file_path"])])==root
        except ValueError:inside=False
        if not inside:conn.close();return jsonify({"ok":False,"error":"文件不在本次扫描目录下"}),400
        work=conn.execute("SELECT aweme_type,file_path FROM works WHERE author_id=? AND aweme_id=?",(author_id,aweme_id)).fetchone()
        if not work:conn.close();return jsonify({"ok":False,"error":"目标作品记录不存在，不能仅凭文件名创建作品"}),404
        requested_index=data.get("media_index")
        if requested_index is None:
            suffix=re.search(r"_(\d{2,})\.[^.]+$",os.path.basename(issue["file_path"]))
            requested_index=max(0,int(suffix.group(1))-1) if suffix else conn.execute(
                "SELECT COALESCE(MAX(media_index),-1)+1 FROM work_media WHERE author_id=? AND aweme_id=?",
                (author_id,aweme_id)).fetchone()[0]
        try:media_index=max(0,int(requested_index))
        except (TypeError,ValueError):conn.close();return jsonify({"ok":False,"error":"媒体序号无效"}),400
        path=os.path.realpath(issue["file_path"]);stat=os.stat(path)
        media_type="video" if os.path.splitext(path)[1].lower() in {".mp4",".mov",".avi"} else "image"
        conn.execute("""INSERT INTO work_media(author_id,aweme_id,media_index,media_type,file_path,status,file_size,modified_at,last_verified_at,source)
                        VALUES(?,?,?,?,?,'downloaded',?,?,?,'manual_repair')""",
                     (author_id,aweme_id,media_index,media_type,path,stat.st_size,stat.st_mtime,now))
        if not work["file_path"]:conn.execute("UPDATE works SET file_path=? WHERE author_id=? AND aweme_id=?",(path,author_id,aweme_id))
        conn.execute("UPDATE library_issues SET status='repaired' WHERE issue_id=?",(issue_id,))
    elif action=="enqueue_retry" and issue["issue_type"]=="missing_file":
        row=conn.execute("SELECT aweme_type,create_time FROM works WHERE author_id=? AND aweme_id=?",
                         (issue["author_id"],issue["aweme_id"])).fetchone()
        if not row:conn.close();return jsonify({"ok":False,"error":"作品记录不存在"}),404
        task_id="library-health"
        conn.execute("""INSERT INTO pending_works(author_id,aweme_id,aweme_type,create_time,first_task_id,last_task_id,status,attempts,last_error,updated_at)
                        VALUES(?,?,?,?,?,?,'retry',0,'体检发现媒体文件缺失',?)
                        ON CONFLICT(author_id,aweme_id) DO UPDATE SET status='retry',last_error=excluded.last_error,updated_at=excluded.updated_at""",
                     (issue["author_id"],issue["aweme_id"],row["aweme_type"],row["create_time"],task_id,task_id,now))
        conn.execute("UPDATE library_issues SET status='queued_for_retry' WHERE issue_id=?",(issue_id,))
    elif action=="dismiss":
        conn.execute("UPDATE library_issues SET status='dismissed' WHERE issue_id=?",(issue_id,))
    else:
        conn.close();return jsonify({"ok":False,"error":"不支持的修复操作"}),400
    conn.commit();conn.close();return jsonify({"ok":True})


@app.route("/api/settings", methods=["POST"])
def api_settings():
    data = request.get_json() or {}
    if "download_dir" in data:
        raw_download_dir = str(data["download_dir"]).strip()
        if not raw_download_dir:
            return jsonify({"ok": False, "error": "下载目录不能为空"}), 400
        download_dir = os.path.abspath(os.path.expanduser(raw_download_dir))
        try:
            os.makedirs(download_dir, exist_ok=True)
        except OSError as exc:
            return jsonify({"ok": False, "error": f"无法创建下载目录: {exc}"}), 400
        if not os.path.isdir(download_dir):
            return jsonify({"ok": False, "error": "配置路径不是目录"}), 400
        dy_pipeline.set_config("download_dir", download_dir)
        return jsonify({"ok": True, "message": f"下载目录已保存: {download_dir}"})
    if "skip_downloaded_days" in data:
        try:
            days = int(data["skip_downloaded_days"])
            if days < 0:
                return jsonify({"ok": False, "error": "天数必须 >= 0"})
            dy_pipeline.set_config("skip_downloaded_days", days)
            return jsonify({"ok": True, "message": f"已保存: {days} 天"})
        except (ValueError, TypeError):
            return jsonify({"ok": False, "error": "天数必须是整数"})
    if "works_confirm_threshold" in data:
        try:
            threshold = int(data["works_confirm_threshold"])
            if threshold < 1:
                return jsonify({"ok": False, "error": "阈值必须 >= 1"})
            dy_pipeline.set_config("works_confirm_threshold", threshold)
            return jsonify({"ok": True, "message": f"已保存: {threshold}"})
        except (ValueError, TypeError):
            return jsonify({"ok": False, "error": "阈值必须是整数"})
    return jsonify({"ok": True, "message": "已保存"})


@app.route("/api/authors/<author_id>", methods=["DELETE"])
def api_delete_author(author_id):
    delete_author(author_id)
    return jsonify({"ok": True})


@app.route("/api/categories", methods=["GET", "POST"])
def api_categories():
    conn = dy_pipeline.get_db()
    if request.method == "GET":
        rows = conn.execute("SELECT category_id, name FROM author_categories ORDER BY name COLLATE NOCASE").fetchall()
        conn.close()
        return jsonify([dict(row) for row in rows])
    data = request.get_json() or {}
    name = (data.get("name") or "").strip()
    if not name or len(name) > 80:
        conn.close()
        return jsonify({"ok": False, "error": "分类名称必填且不超过 80 个字符"}), 400
    try:
        cur = conn.execute("INSERT INTO author_categories(name,created_at) VALUES(?,?)",
                           (name, datetime.now().isoformat()))
        conn.commit()
    except Exception:
        conn.close()
        return jsonify({"ok": False, "error": "分类名称已存在"}), 409
    category_id = cur.lastrowid
    conn.close()
    return jsonify({"ok": True, "category_id": category_id})


@app.route("/api/categories/<int:category_id>", methods=["DELETE"])
def api_delete_category(category_id):
    conn = dy_pipeline.get_db()
    conn.execute("DELETE FROM author_category_assignments WHERE category_id=?", (category_id,))
    conn.execute("DELETE FROM author_categories WHERE category_id=?", (category_id,))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/api/categories/<int:category_id>", methods=["PATCH"])
def api_update_category(category_id):
    name = ((request.get_json() or {}).get("name") or "").strip()
    if not name or len(name) > 80:
        return jsonify({"ok": False, "error": "分类名称必填且不超过 80 个字符"}), 400
    conn = dy_pipeline.get_db()
    try:
        changed = conn.execute("UPDATE author_categories SET name=? WHERE category_id=?", (name, category_id)).rowcount
        if not changed:
            conn.close()
            return jsonify({"ok": False, "error": "分类不存在"}), 404
        conn.commit()
    except Exception:
        conn.close()
        return jsonify({"ok": False, "error": "分类名称已存在"}), 409
    conn.close()
    return jsonify({"ok": True})


@app.route("/api/authors/<author_id>/organization", methods=["GET", "PUT"])
def api_author_organization(author_id):
    conn = dy_pipeline.get_db()
    author = conn.execute("SELECT favorite,folder_path FROM authors WHERE author_id=? AND deleted_at IS NULL",
                          (author_id,)).fetchone()
    if not author:
        conn.close()
        return jsonify({"ok": False, "error": "博主不存在"}), 404
    if request.method == "GET":
        rows = conn.execute("""SELECT c.category_id,c.name,ca.rating
                                FROM author_category_assignments ca
                                JOIN author_categories c ON c.category_id=ca.category_id
                                WHERE ca.author_id=? ORDER BY c.name COLLATE NOCASE""", (author_id,)).fetchall()
        conn.close()
        return jsonify({"favorite": bool(author["favorite"]), "categories": [dict(row) for row in rows]})
    data = request.get_json() or {}
    assignments = data.get("categories", [])
    if not isinstance(assignments, list):
        conn.close()
        return jsonify({"ok": False, "error": "分类数据格式无效"}), 400
    clean = []
    try:
        for item in assignments:
            category_id = int(item["category_id"])
            rating = int(item["rating"])
            if not 1 <= rating <= 5:
                raise ValueError
            clean.append((category_id, rating))
    except (KeyError, TypeError, ValueError):
        conn.close()
        return jsonify({"ok": False, "error": "分类星级必须是 1 到 5 星"}), 400
    existing = {row[0] for row in conn.execute("SELECT category_id FROM author_categories")}
    if any(category_id not in existing for category_id, _ in clean):
        conn.close()
        return jsonify({"ok": False, "error": "所选分类不存在"}), 400
    conn.execute("UPDATE authors SET favorite=? WHERE author_id=?", (int(bool(data.get("favorite"))), author_id))
    conn.execute("DELETE FROM author_category_assignments WHERE author_id=?", (author_id,))
    conn.executemany("""INSERT INTO author_category_assignments(author_id,category_id,rating)
                        VALUES(?,?,?)""", [(author_id, category_id, rating) for category_id, rating in clean])
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/api/authors/<author_id>/timeline")
def api_author_timeline(author_id):
    try:
        page = max(1, int(request.args.get("page", "1")))
        per_page = min(100, max(1, int(request.args.get("per_page", "40"))))
    except ValueError:
        return jsonify({"ok": False, "error": "分页参数无效"}), 400
    conn = dy_pipeline.get_db()
    count = conn.execute("SELECT COUNT(*) FROM works WHERE author_id=?", (author_id,)).fetchone()[0]
    rows = conn.execute("""SELECT aweme_id,aweme_type,create_time,downloaded_at,file_path
                            FROM works WHERE author_id=?
                            ORDER BY CASE WHEN create_time>0 THEN 0 ELSE 1 END,create_time DESC,aweme_id
                            LIMIT ? OFFSET ?""", (author_id, per_page, (page-1)*per_page)).fetchall()
    items = []
    for row in rows:
        item = dict(row)
        media = conn.execute("""SELECT media_index,media_type,file_path,status FROM work_media
                                WHERE author_id=? AND aweme_id=? ORDER BY media_index""",
                             (author_id, row["aweme_id"])).fetchall()
        if not media and item["file_path"]:
            media = [{"media_index": 0, "media_type": "image" if item["aweme_type"] == 68 else "video",
                      "file_path": item["file_path"], "status": "legacy"}]
        item["media"] = [{"media_index": m["media_index"], "media_type": m["media_type"],
                           "url": f"/media/works/{item['aweme_id']}/{m['media_index']}",
                           "available": bool(m["file_path"] and os.path.isfile(m["file_path"]))}
                          for m in media]
        item["year"] = datetime.fromtimestamp(item["create_time"]).year if item["create_time"] else None
        items.append(item)
    conn.close()
    return jsonify({"items": items, "total": count, "page": page, "per_page": per_page,
                    "total_pages": max(1, (count+per_page-1)//per_page)})


@app.route("/api/collections", methods=["GET", "POST"])
def api_collections():
    conn = dy_pipeline.get_db()
    if request.method == "GET":
        rows = conn.execute("""SELECT c.*,COUNT(m.target_id) AS member_count
                                FROM collections c LEFT JOIN collection_members m USING(collection_id)
                                GROUP BY c.collection_id ORDER BY c.name COLLATE NOCASE""").fetchall()
        conn.close()
        return jsonify([dict(row) for row in rows])
    data = request.get_json() or {}
    name = str(data.get("name") or "").strip()
    target_type = data.get("target_type")
    if not name or len(name)>100 or target_type not in ("author", "work"):
        conn.close()
        return jsonify({"ok": False, "error": "名称或收藏对象类型无效"}), 400
    now = datetime.now().isoformat()
    try:
        cur = conn.execute("INSERT INTO collections(name,target_type,created_at,updated_at) VALUES(?,?,?,?)",
                           (name,target_type,now,now))
        conn.commit()
    except Exception:
        conn.close()
        return jsonify({"ok": False, "error": "同类型收藏集名称已存在"}), 409
    collection_id=cur.lastrowid
    conn.close()
    return jsonify({"ok": True,"collection_id":collection_id})


@app.route("/api/collections/<int:collection_id>/members", methods=["GET"])
def api_collection_members(collection_id):
    conn=dy_pipeline.get_db()
    rows=conn.execute("SELECT target_type,target_id,added_at FROM collection_members WHERE collection_id=? ORDER BY added_at DESC",
                       (collection_id,)).fetchall()
    conn.close();return jsonify([dict(row) for row in rows])


@app.route("/api/collections/<int:collection_id>", methods=["PATCH", "DELETE"])
def api_collection(collection_id):
    conn=dy_pipeline.get_db()
    if request.method=="DELETE":
        conn.execute("DELETE FROM collection_members WHERE collection_id=?",(collection_id,))
        conn.execute("DELETE FROM collections WHERE collection_id=?",(collection_id,))
        conn.commit(); changed=conn.total_changes; conn.close()
        return jsonify({"ok":changed>0})
    name=str((request.get_json() or {}).get("name") or "").strip()
    if not name or len(name)>100:
        conn.close(); return jsonify({"ok":False,"error":"名称必填且不超过 100 个字符"}),400
    try:
        changed=conn.execute("UPDATE collections SET name=?,updated_at=? WHERE collection_id=?",
                             (name,datetime.now().isoformat(),collection_id)).rowcount
        conn.commit(); conn.close()
    except Exception:
        conn.close(); return jsonify({"ok":False,"error":"同类型收藏集名称已存在"}),409
    return jsonify({"ok":bool(changed)})


@app.route("/api/collections/<int:collection_id>/members/<target_type>/<target_id>", methods=["POST", "DELETE"])
def api_collection_member(collection_id,target_type,target_id):
    conn=dy_pipeline.get_db()
    collection=conn.execute("SELECT target_type FROM collections WHERE collection_id=?",(collection_id,)).fetchone()
    if not collection or target_type not in ("author","work") or collection["target_type"]!=target_type:
        conn.close();return jsonify({"ok":False,"error":"收藏集或对象类型不匹配"}),404
    table,key=("authors","author_id") if target_type=="author" else ("works","aweme_id")
    if not conn.execute(f"SELECT 1 FROM {table} WHERE {key}=?",(target_id,)).fetchone():
        conn.close();return jsonify({"ok":False,"error":"对象不存在"}),404
    if request.method=="POST":
        conn.execute("INSERT OR IGNORE INTO collection_members(collection_id,target_type,target_id,added_at) VALUES(?,?,?,?)",
                     (collection_id,target_type,target_id,datetime.now().isoformat()))
    else:
        conn.execute("DELETE FROM collection_members WHERE collection_id=? AND target_type=? AND target_id=?",
                     (collection_id,target_type,target_id))
    conn.commit();conn.close();return jsonify({"ok":True})


FILTER_FIELDS = {
    "author": {"favorite": "a.favorite", "uncategorized": "NOT EXISTS (SELECT 1 FROM author_category_assignments ca WHERE ca.author_id=a.author_id)", "category_rating": None, "collection": None},
    "work": {"aweme_type": "w.aweme_type", "create_time": "w.create_time", "collection": None, "evaluation": None},
}


def build_filter_sql(target_type, definition):
    if not isinstance(definition, dict) or definition.get("match", "all") not in ("all", "any"):
        raise ValueError("筛选规则格式无效")
    fields=FILTER_FIELDS.get(target_type,{})
    clauses=[];values=[]
    for item in definition.get("conditions",[]):
        if not isinstance(item,dict) or item.get("field") not in fields:
            raise ValueError("筛选字段不支持")
        field=item["field"];value=item.get("value")
        if field=="favorite":
            clauses.append("a.favorite=?");values.append(1 if value else 0)
        elif field=="uncategorized":
            clauses.append(fields[field] if value else f"NOT ({fields[field]})")
        elif field=="category_rating" and target_type=="author":
            if not isinstance(value,dict):raise ValueError("分类筛选条件无效")
            try:category_id=int(value["category_id"]);minimum=int(value.get("min_rating",1));maximum=int(value.get("max_rating",5))
            except (KeyError,TypeError,ValueError):raise ValueError("分类或星级筛选值无效")
            if not 1<=minimum<=maximum<=5:raise ValueError("分类星级范围必须在 1 到 5 之间")
            clauses.append("EXISTS (SELECT 1 FROM author_category_assignments ca WHERE ca.author_id=a.author_id AND ca.category_id=? AND ca.rating BETWEEN ? AND ?)")
            values.extend([category_id,minimum,maximum])
        elif field=="collection":
            try:collection_id=int(value)
            except (TypeError,ValueError):raise ValueError("收藏集无效")
            clauses.append("EXISTS (SELECT 1 FROM collection_members cm WHERE cm.collection_id=? AND cm.target_type=? AND cm.target_id="+("a.author_id" if target_type=="author" else "w.aweme_id")+")")
            values.extend([collection_id,target_type])
        elif field=="evaluation" and target_type=="work":
            if not isinstance(value,dict):raise ValueError("评价筛选条件无效")
            try:dimension_id=int(value["dimension_id"])
            except (KeyError,TypeError,ValueError):raise ValueError("评价维度无效")
            status=value.get("status","rated")
            if status not in ("rated","uncertain","not_applicable"):raise ValueError("评价状态无效")
            clauses.append("EXISTS (SELECT 1 FROM content_evaluations e WHERE e.target_type='work' AND e.target_id=w.aweme_id AND e.dimension_id=? AND e.status=?)")
            values.extend([dimension_id,status])
        elif field in ("aweme_type","create_time"):
            try: value=int(value)
            except (TypeError,ValueError): raise ValueError("筛选值必须是整数")
            operator=item.get("operator","=")
            if operator not in ("=",">=","<="): raise ValueError("比较条件无效")
            clauses.append(f"{fields[field]} {operator} ?");values.append(value)
    joiner=" AND " if definition.get("match","all")=="all" else " OR "
    return (joiner.join(clauses) if clauses else "1=1"),values


@app.route("/api/filters", methods=["GET", "POST"])
def api_smart_filters():
    conn=dy_pipeline.get_db()
    if request.method=="GET":
        rows=conn.execute("SELECT * FROM smart_filters ORDER BY name COLLATE NOCASE").fetchall();conn.close()
        return jsonify([dict(row) for row in rows])
    data=request.get_json() or {};name=str(data.get("name") or "").strip();target_type=data.get("target_type");definition=data.get("definition")
    if not name or target_type not in ("author","work"):
        conn.close();return jsonify({"ok":False,"error":"名称或筛选对象无效"}),400
    try:
        build_filter_sql(target_type,definition)
        cur=conn.execute("INSERT INTO smart_filters(name,target_type,definition_json,created_at,updated_at) VALUES(?,?,?,?,?)",
                         (name,target_type,json.dumps(definition,ensure_ascii=False),datetime.now().isoformat(),datetime.now().isoformat()))
        conn.commit();filter_id=cur.lastrowid
    except ValueError as exc:
        conn.close();return jsonify({"ok":False,"error":str(exc)}),400
    except sqlite3.IntegrityError:
        conn.close();return jsonify({"ok":False,"error":"筛选夹名称已存在"}),409
    except Exception as exc:
        conn.close();return jsonify({"ok":False,"error":f"保存筛选夹失败: {exc}"}),500
    conn.close();return jsonify({"ok":True,"filter_id":filter_id})


@app.route("/api/filters/<int:filter_id>/results")
def api_smart_filter_results(filter_id):
    try:
        page=max(1,int(request.args.get("page","1")))
        per_page=min(100,max(1,int(request.args.get("per_page","50"))))
    except ValueError:return jsonify({"ok":False,"error":"分页参数无效"}),400
    conn=dy_pipeline.get_db();saved=conn.execute("SELECT * FROM smart_filters WHERE filter_id=?",(filter_id,)).fetchone()
    if not saved: conn.close();return jsonify({"ok":False,"error":"筛选夹不存在"}),404
    try: clause,values=build_filter_sql(saved["target_type"],json.loads(saved["definition_json"]))
    except ValueError as exc: conn.close();return jsonify({"ok":False,"error":str(exc)}),400
    if saved["target_type"]=="author":
        count=conn.execute(f"SELECT COUNT(*) FROM authors a WHERE a.deleted_at IS NULL AND ({clause})",values).fetchone()[0]
        rows=conn.execute(f"SELECT a.author_id,a.nickname FROM authors a WHERE a.deleted_at IS NULL AND ({clause}) ORDER BY a.nickname LIMIT ? OFFSET ?",[*values,per_page,(page-1)*per_page]).fetchall()
    else:
        count=conn.execute(f"SELECT COUNT(*) FROM works w WHERE ({clause})",values).fetchone()[0]
        rows=conn.execute(f"SELECT w.aweme_id,w.author_id,w.aweme_type,w.create_time FROM works w WHERE ({clause}) ORDER BY w.create_time DESC LIMIT ? OFFSET ?",[*values,per_page,(page-1)*per_page]).fetchall()
    conn.close();return jsonify({"target_type":saved["target_type"],"items":[dict(row) for row in rows],
                                "total":count,"page":page,"per_page":per_page})


@app.route("/api/authors/<author_id>/previews")
def api_author_previews(author_id):
    conn = dy_pipeline.get_db()
    author = conn.execute("SELECT folder_path FROM authors WHERE author_id=? AND deleted_at IS NULL",
                          (author_id,)).fetchone()
    conn.close()
    if not author or not author["folder_path"] or not os.path.isdir(author["folder_path"]):
        return jsonify({"items": [], "error": "博主目录不存在或尚未登记"})
    extensions = {".jpg", ".jpeg", ".png", ".webp", ".mp4", ".mov", ".avi"}
    files = []
    try:
        with os.scandir(author["folder_path"]) as entries:
            for entry in entries:
                if entry.is_file() and os.path.splitext(entry.name)[1].lower() in extensions:
                    files.append(entry.name)
    except OSError:
        return jsonify({"items": [], "error": "读取博主目录失败"})
    import random
    random.shuffle(files)
    return jsonify({"items": [
        {"name": name, "url": f"/media/authors/{author_id}/{name}",
         "aweme_id": (match.group(1) if (match := re.search(r"(?:img|video)_(\d+)", name)) else ""),
         "kind": "video" if os.path.splitext(name)[1].lower() in {".mp4", ".mov", ".avi"} else "image"}
        for name in files[:6]
    ]})


@app.route("/media/authors/<author_id>/<path:filename>")
def media_for_author(author_id, filename):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT folder_path FROM authors WHERE author_id=? AND deleted_at IS NULL",
                       (author_id,)).fetchone()
    conn.close()
    if not row or not row["folder_path"]:
        return "博主目录不存在", 404
    folder = os.path.realpath(row["folder_path"])
    path = os.path.realpath(os.path.join(folder, filename))
    if os.path.commonpath([folder, path]) != folder or not os.path.isfile(path):
        return "媒体文件不存在", 404
    return send_file(path, conditional=True)


def delete_work_media(author_id, aweme_id):
    """Delete one work's local media and all records tied to that work."""
    conn = dy_pipeline.get_db()
    author = conn.execute("SELECT folder_path FROM authors WHERE author_id=?", (author_id,)).fetchone()
    work = conn.execute("SELECT file_path FROM works WHERE author_id=? AND aweme_id=?",
                        (author_id, aweme_id)).fetchone()
    if not author:
        conn.close()
        return False, "博主记录不存在", 404

    folder = os.path.realpath(author["folder_path"]) if author["folder_path"] else ""
    paths = set()
    if work and work["file_path"]:
        paths.add(os.path.realpath(work["file_path"]))
        if not folder:
            folder = os.path.dirname(os.path.realpath(work["file_path"]))
    paths.update(os.path.realpath(row[0]) for row in conn.execute(
        "SELECT target_path FROM pending_media WHERE author_id=? AND aweme_id=?",
        (author_id, aweme_id)) if row[0])
    if folder and os.path.isdir(folder):
        for entry in os.scandir(folder):
            if entry.is_file() and re.search(rf"(?:^|_){re.escape(aweme_id)}(?:_|\(|\.)", entry.name):
                paths.add(os.path.realpath(entry.path))

    deleted_files = 0
    for path in paths:
        try:
            inside_author_folder = bool(folder) and os.path.commonpath([folder, path]) == folder
        except ValueError:
            inside_author_folder = False
        if inside_author_folder and os.path.isfile(path):
            try:
                os.remove(path)
                deleted_files += 1
            except OSError as exc:
                conn.close()
                return False, f"删除媒体文件失败：{exc}", 500

    evaluation_ids = [row[0] for row in conn.execute(
        "SELECT evaluation_id FROM content_evaluations WHERE target_type='work' AND target_id=?",
        (aweme_id,))]
    if evaluation_ids:
        placeholders = ",".join("?" for _ in evaluation_ids)
        conn.execute(f"DELETE FROM evaluation_history WHERE evaluation_id IN ({placeholders})", evaluation_ids)
        conn.execute(f"DELETE FROM content_evaluations WHERE evaluation_id IN ({placeholders})", evaluation_ids)
    conn.execute("DELETE FROM works WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
    conn.execute("DELETE FROM pending_media WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
    conn.execute("DELETE FROM pending_works WHERE author_id=? AND aweme_id=?", (author_id, aweme_id))
    conn.execute("UPDATE authors SET downloaded_count=(SELECT COUNT(*) FROM works WHERE author_id=?) WHERE author_id=?",
                 (author_id, author_id))
    conn.commit()
    conn.close()
    return True, f"已删除作品记录及 {deleted_files} 个文件", 200


@app.route("/api/authors/<author_id>/works/<aweme_id>", methods=["DELETE"])
def api_delete_author_work(author_id, aweme_id):
    ok, message, status = delete_work_media(author_id, aweme_id)
    return jsonify({"ok": ok, "message" if ok else "error": message}), status


@app.route("/api/review/works/<aweme_id>", methods=["DELETE"])
def api_delete_review_work(aweme_id):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT author_id FROM works WHERE aweme_id=?", (aweme_id,)).fetchone()
    conn.close()
    if not row:
        return jsonify({"ok": False, "error": "作品记录不存在"}), 404
    ok, message, status = delete_work_media(row["author_id"], aweme_id)
    return jsonify({"ok": ok, "message" if ok else "error": message}), status


@app.route("/api/authors/<author_id>/open-folder", methods=["POST"])
def api_open_author_folder(author_id):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT folder_path FROM authors WHERE author_id=? AND deleted_at IS NULL",
                       (author_id,)).fetchone()
    conn.close()
    if not row or not row["folder_path"] or not os.path.isdir(row["folder_path"]):
        return jsonify({"ok": False, "error": "博主文件夹不存在"}), 404
    try:
        if sys.platform == "darwin":
            import subprocess
            subprocess.Popen(["open", row["folder_path"]])
        elif os.name == "nt":
            os.startfile(row["folder_path"])
        else:
            import subprocess
            subprocess.Popen(["xdg-open", row["folder_path"]])
    except OSError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 500
    return jsonify({"ok": True})


@app.route("/api/trash/<author_id>/restore", methods=["POST"])
def api_restore_author(author_id):
    conn = dy_pipeline.get_db()
    conn.execute("UPDATE authors SET deleted_at=NULL WHERE author_id=?", (author_id,))
    changed = conn.execute("SELECT changes()").fetchone()[0]
    conn.commit()
    conn.close()
    return jsonify({"ok": changed > 0})


@app.route("/api/trash/<author_id>", methods=["DELETE"])
def api_permanently_delete_author(author_id):
    conn = dy_pipeline.get_db()
    work_ids = [row[0] for row in conn.execute("SELECT aweme_id FROM works WHERE author_id=?", (author_id,))]
    evaluation_ids = []
    if work_ids:
        placeholders = ",".join("?" for _ in work_ids)
        evaluation_ids = [row[0] for row in conn.execute(
            f"SELECT evaluation_id FROM content_evaluations WHERE target_type='work' AND target_id IN ({placeholders})",
            work_ids)]
    evaluation_ids.extend(row[0] for row in conn.execute(
        "SELECT evaluation_id FROM content_evaluations WHERE target_type='author' AND target_id=?", (author_id,)))
    if evaluation_ids:
        placeholders = ",".join("?" for _ in evaluation_ids)
        conn.execute(f"DELETE FROM evaluation_history WHERE evaluation_id IN ({placeholders})", evaluation_ids)
        conn.execute(f"DELETE FROM content_evaluations WHERE evaluation_id IN ({placeholders})", evaluation_ids)
    conn.execute("DELETE FROM author_category_assignments WHERE author_id=?", (author_id,))
    conn.execute("DELETE FROM works WHERE author_id=?", (author_id,))
    conn.execute("DELETE FROM authors WHERE author_id=? AND deleted_at IS NOT NULL", (author_id,))
    changed = conn.execute("SELECT changes()").fetchone()[0]
    conn.commit()
    conn.close()
    return jsonify({"ok": changed > 0})


@app.route("/api/pending/<author_id>/download", methods=["POST"])
def api_pending_download(author_id):
    if download_status["running"]:
        return jsonify({"ok": False, "error": "已有任务在运行"})
    dy_pipeline.clear_need_confirm(author_id)
    uid = author_id
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT sec_uid FROM authors WHERE author_id = ?", (author_id,)).fetchone()
    conn.close()
    if row and row["sec_uid"]:
        uid = row["sec_uid"]
    thread = threading.Thread(
        target=run_auto_background,
        args=({"user_ids": [uid], "workers": DEFAULT_WORKERS,
               "skip_threshold_ids": [author_id],
               "_msg": f"正在下载 {author_id}...", "_count": 1},),
        daemon=True,
    )
    thread.start()
    return jsonify({"ok": True, "message": f"开始下载 {author_id}"})


@app.route("/api/pending/<author_id>/ignore", methods=["POST"])
def api_pending_ignore(author_id):
    dy_pipeline.clear_need_confirm(author_id)
    return jsonify({"ok": True})


@app.route("/api/pending-works/retry", methods=["POST"])
def api_retry_pending_works():
    if download_status["running"]:
        return jsonify({"ok": False, "error": "已有任务在运行"}), 409
    download_status.update({"running": True, "message": "正在重新提取作品地址并续传失败项...",
                            "start_time": datetime.now().isoformat(), "author_count": 0, "log": ""})
    thread = threading.Thread(target=run_pending_retry_background, daemon=True)
    thread.start()
    return jsonify({"ok": True, "message": "已启动失败作品续传"})


def run_pending_retry_background(author_ids=None, work_ids=None, source_task_id=None):
    global download_status
    dy_pipeline.CANCEL_EVENT.clear()
    download_status.update({"running": True, "message": "正在重新提取作品地址并续传失败项...",
                            "start_time": datetime.now().isoformat(), "author_count": 0, "log": ""})
    buffer = io.StringIO()
    previous_stdout = sys.stdout
    sys.stdout = buffer
    stop = threading.Event()

    def snapshot():
        while not stop.wait(0.4):
            download_status["log"] = buffer.getvalue()

    snapshot_thread = threading.Thread(target=snapshot, daemon=True)
    snapshot_thread.start()
    try:
        ok = dy_pipeline.retry_pending_downloads(author_ids=author_ids,work_ids=work_ids,
                                                source_task_id=source_task_id)
        download_status["message"] = "✅ 续传完成" if ok else "❌ 仍有未解决作品"
    except Exception as exc:
        download_status["message"] = f"❌ 续传异常: {exc}"
    finally:
        sys.stdout = previous_stdout
        stop.set()
        snapshot_thread.join(timeout=1)
        download_status["log"] = buffer.getvalue()
        download_status["running"] = False


@app.route("/api/pending-works/<author_id>/<aweme_id>/confirm", methods=["POST"])
def api_confirm_pending_work(author_id, aweme_id):
    data = request.get_json() or {}
    confirmed = dy_pipeline.confirm_pending_work(author_id, aweme_id, data.get("note", ""))
    if not confirmed:
        return jsonify({"ok": False, "error": "待处理作品不存在"}), 404
    return jsonify({"ok": True})


@app.route("/api/review/dimensions", methods=["GET", "POST"])
def api_review_dimensions():
    conn = dy_pipeline.get_db()
    now = datetime.now().isoformat()
    if request.method == "GET":
        rows = conn.execute("""SELECT d.dimension_id, d.name, d.target_type, d.is_active,
                                      v.version, v.answer_type, v.definition
                               FROM rating_dimensions d
                               JOIN rating_dimension_versions v ON v.dimension_id=d.dimension_id
                               WHERE v.version=(SELECT MAX(v2.version) FROM rating_dimension_versions v2
                                                WHERE v2.dimension_id=d.dimension_id)
                               ORDER BY d.dimension_id""").fetchall()
        conn.close()
        return jsonify([dict(row) for row in rows])

    data = request.get_json() or {}
    name = (data.get("name") or "").strip()
    target_type = data.get("target_type", "work")
    answer_type = data.get("answer_type", "rating")
    definition = (data.get("definition") or "").strip()
    if not name:
        conn.close()
        return jsonify({"ok": False, "error": "评价名称不能为空"}), 400
    if target_type not in ("work", "author") or answer_type not in ("rating", "text"):
        conn.close()
        return jsonify({"ok": False, "error": "评价对象或答案类型无效"}), 400
    duplicate = conn.execute("SELECT 1 FROM rating_dimensions WHERE name=? AND target_type=?",
                             (name, target_type)).fetchone()
    if duplicate:
        conn.close()
        return jsonify({"ok": False, "error": "同一评价对象下已存在同名维度"}), 409
    cur = conn.execute("""INSERT INTO rating_dimensions
                           (name, target_type, is_active, created_at, updated_at)
                           VALUES (?, ?, 1, ?, ?)""", (name, target_type, now, now))
    dimension_id = cur.lastrowid
    conn.execute("""INSERT INTO rating_dimension_versions
                    (dimension_id, version, answer_type, definition, created_at)
                    VALUES (?, 1, ?, ?, ?)""", (dimension_id, answer_type, definition, now))
    conn.commit()
    conn.close()
    return jsonify({"ok": True, "dimension_id": dimension_id})


@app.route("/api/review/dimensions/<int:dimension_id>", methods=["PATCH"])
def api_update_review_dimension(dimension_id):
    data = request.get_json() or {}
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT * FROM rating_dimensions WHERE dimension_id=?", (dimension_id,)).fetchone()
    if not row:
        conn.close()
        return jsonify({"ok": False, "error": "评价维度不存在"}), 404

    current = conn.execute("""SELECT version, answer_type, definition
                              FROM rating_dimension_versions WHERE dimension_id=?
                              ORDER BY version DESC LIMIT 1""", (dimension_id,)).fetchone()
    name = (data.get("name", row["name"]) or "").strip()
    if not name:
        conn.close()
        return jsonify({"ok": False, "error": "评价名称不能为空"}), 400
    target_type = row["target_type"]
    duplicate = conn.execute("""SELECT 1 FROM rating_dimensions
                                WHERE name=? AND target_type=? AND dimension_id<>?""",
                             (name, target_type, dimension_id)).fetchone()
    if duplicate:
        conn.close()
        return jsonify({"ok": False, "error": "同一评价对象下已存在同名维度"}), 409
    answer_type = data.get("answer_type", current["answer_type"])
    definition = (data.get("definition", current["definition"]) or "").strip()
    if answer_type not in ("rating", "text"):
        conn.close()
        return jsonify({"ok": False, "error": "答案类型无效"}), 400
    active = int(bool(data.get("is_active", row["is_active"])))
    now = datetime.now().isoformat()
    conn.execute("UPDATE rating_dimensions SET name=?, is_active=?, updated_at=? WHERE dimension_id=?",
                 (name, active, now, dimension_id))
    if answer_type != current["answer_type"] or definition != current["definition"]:
        conn.execute("""INSERT INTO rating_dimension_versions
                        (dimension_id, version, answer_type, definition, created_at)
                        VALUES (?, ?, ?, ?, ?)""",
                     (dimension_id, current["version"] + 1, answer_type, definition, now))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/api/review/works")
def api_review_works():
    try:
        dimension_id = int(request.args.get("dimension_id", "0"))
        page = max(1, int(request.args.get("page", "1")))
        per_page = min(50, max(1, int(request.args.get("per_page", "20"))))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "分页或评价维度无效"}), 400
    state_filter = request.args.get("state", "unreviewed")
    if state_filter not in ("unreviewed", "uncertain", "all"):
        return jsonify({"ok": False, "error": "评价状态筛选无效"}), 400

    conn = dy_pipeline.get_db()
    dimension = conn.execute("""SELECT d.dimension_id, d.target_type, d.is_active,
                                       v.version, v.answer_type, v.definition
                                FROM rating_dimensions d
                                JOIN rating_dimension_versions v ON v.dimension_id=d.dimension_id
                                WHERE d.dimension_id=?
                                  AND v.version=(SELECT MAX(v2.version) FROM rating_dimension_versions v2
                                                 WHERE v2.dimension_id=d.dimension_id)""",
                             (dimension_id,)).fetchone()
    if not dimension or dimension["target_type"] != "work" or not dimension["is_active"]:
        conn.close()
        return jsonify({"ok": False, "error": "请选择启用中的作品评价维度"}), 400

    filter_sql = ""
    if state_filter == "unreviewed":
        filter_sql = "AND (e.evaluation_id IS NULL OR e.definition_version <> ?)"
    elif state_filter == "uncertain":
        filter_sql = "AND e.status = 'uncertain' AND e.definition_version = ?"
    params = [dimension_id, dimension["version"]] if state_filter != "all" else [dimension_id]
    count = conn.execute(f"""SELECT COUNT(*) FROM works w
                             LEFT JOIN content_evaluations e ON e.target_type='work'
                               AND e.target_id=w.aweme_id AND e.dimension_id=?
                               AND e.definition_version=(SELECT MAX(v.version)
                                                         FROM rating_dimension_versions v
                                                         WHERE v.dimension_id=e.dimension_id)
                             WHERE 1=1 {filter_sql}""", params).fetchone()[0]
    query_params = [dimension_id]
    if state_filter != "all":
        query_params.append(dimension["version"])
    query_params.extend([per_page, (page - 1) * per_page])
    rows = conn.execute(f"""SELECT w.aweme_id, w.author_id, w.aweme_type, w.create_time,
                                    w.file_path, a.nickname, e.value, e.status, e.note,
                                    e.source, e.definition_version
                             FROM works w
                             LEFT JOIN authors a ON a.author_id=w.author_id
                             LEFT JOIN content_evaluations e ON e.target_type='work'
                               AND e.target_id=w.aweme_id AND e.dimension_id=?
                               AND e.definition_version=(SELECT MAX(v.version)
                                                         FROM rating_dimension_versions v
                                                         WHERE v.dimension_id=e.dimension_id)
                             WHERE 1=1 {filter_sql}
                             ORDER BY w.create_time DESC, w.aweme_id
                             LIMIT ? OFFSET ?""", query_params).fetchall()

    items = []
    for row in rows:
        item = dict(row)
        media_rows=conn.execute("""SELECT media_index,media_type,file_path,status FROM work_media
                                   WHERE author_id=? AND aweme_id=? ORDER BY media_index""",
                                (item["author_id"],item["aweme_id"])).fetchall()
        if not media_rows and item.get("file_path"):
            media_rows=[{"media_index":0,"media_type":"image" if item["aweme_type"]==68 else "video",
                         "file_path":item["file_path"],"status":"legacy"}]
        item["media_items"]=[{"media_index":media["media_index"],"media_type":media["media_type"],
                               "url":f"/media/works/{item['aweme_id']}/{media['media_index']}",
                               "available":bool(media["file_path"] and os.path.isfile(media["file_path"]))}
                              for media in media_rows]
        available=next((media for media in item["media_items"] if media["available"]),None)
        item["media_available"] = available is not None
        item["preview_url"] = available["url"] if available else None
        items.append(item)
    conn.close()
    return jsonify({"items": items, "total": count, "page": page,
                    "per_page": per_page, "definition": dict(dimension)})


@app.route("/api/review/evaluations", methods=["POST"])
def api_save_evaluation():
    data = request.get_json() or {}
    target_type = data.get("target_type", "work")
    target_id = str(data.get("target_id") or "").strip()
    status = data.get("status", "rated")
    source = data.get("source", "manual")
    note = (data.get("note") or "").strip()
    try:
        dimension_id = int(data.get("dimension_id"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "评价维度无效"}), 400
    if target_type not in ("work", "author") or not target_id:
        return jsonify({"ok": False, "error": "评价对象无效"}), 400
    if status not in ("rated", "uncertain", "not_applicable"):
        return jsonify({"ok": False, "error": "评价状态无效"}), 400
    if source not in ("manual", "model_assisted"):
        return jsonify({"ok": False, "error": "评价来源无效"}), 400

    conn = dy_pipeline.get_db()
    dimension = conn.execute("""SELECT d.target_type, d.is_active, v.version, v.answer_type
                                FROM rating_dimensions d
                                JOIN rating_dimension_versions v ON v.dimension_id=d.dimension_id
                                WHERE d.dimension_id=?
                                  AND v.version=(SELECT MAX(v2.version) FROM rating_dimension_versions v2
                                                 WHERE v2.dimension_id=d.dimension_id)""",
                             (dimension_id,)).fetchone()
    if not dimension or not dimension["is_active"] or dimension["target_type"] != target_type:
        conn.close()
        return jsonify({"ok": False, "error": "评价维度不存在、已停用或对象类型不匹配"}), 400
    table = "works" if target_type == "work" else "authors"
    key = "aweme_id" if target_type == "work" else "author_id"
    if not conn.execute(f"SELECT 1 FROM {table} WHERE {key}=?", (target_id,)).fetchone():
        conn.close()
        return jsonify({"ok": False, "error": "评价对象不存在"}), 404

    value = data.get("value") if status == "rated" else None
    if status == "rated" and dimension["answer_type"] == "rating":
        try:
            value = str(int(value))
        except (TypeError, ValueError):
            conn.close()
            return jsonify({"ok": False, "error": "星级必须是 1 到 5 的整数"}), 400
        if int(value) < 1 or int(value) > 5:
            conn.close()
            return jsonify({"ok": False, "error": "星级必须是 1 到 5 的整数"}), 400
    elif status == "rated":
        value = (str(value or "")).strip()
        if not value or len(value) > 5000:
            conn.close()
            return jsonify({"ok": False, "error": "文字评价不能为空且不能超过 5000 字"}), 400
    now = datetime.now().isoformat()
    existing = conn.execute("""SELECT * FROM content_evaluations
                               WHERE target_type=? AND target_id=? AND dimension_id=?
                                 AND definition_version=?""",
                            (target_type, target_id, dimension_id, dimension["version"])).fetchone()
    if existing:
        conn.execute("""INSERT INTO evaluation_history
                        (evaluation_id, old_value, old_status, old_source, old_note,
                         new_value, new_status, new_source, new_note, changed_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                     (existing["evaluation_id"], existing["value"], existing["status"],
                      existing["source"], existing["note"], value, status, source, note, now))
        conn.execute("""UPDATE content_evaluations SET value=?, status=?, source=?, note=?, updated_at=?
                        WHERE evaluation_id=?""",
                     (value, status, source, note, now, existing["evaluation_id"]))
    else:
        conn.execute("""INSERT INTO content_evaluations
                        (target_type, target_id, dimension_id, definition_version,
                         value, status, source, note, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                     (target_type, target_id, dimension_id, dimension["version"],
                      value, status, source, note, now, now))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/media/works/<aweme_id>")
def media_for_work(aweme_id):
    conn = dy_pipeline.get_db()
    row = conn.execute("SELECT file_path FROM works WHERE aweme_id=?", (aweme_id,)).fetchone()
    conn.close()
    if not row or not row["file_path"] or not os.path.isfile(row["file_path"]):
        return "媒体文件不可用", 404
    return send_file(row["file_path"], conditional=True)


@app.route("/media/works/<aweme_id>/<int:media_index>")
def media_for_work_item(aweme_id, media_index):
    conn=dy_pipeline.get_db()
    row=conn.execute("SELECT file_path FROM work_media WHERE aweme_id=? AND media_index=?",
                     (aweme_id,media_index)).fetchone()
    conn.close()
    if not row or not row["file_path"] or not os.path.isfile(row["file_path"]):
        return "媒体文件不可用",404
    return send_file(row["file_path"],conditional=True)


# ========== HTML 模板 ==========

CSS = """
* { margin: 0; padding: 0; box-sizing: border-box; }
body { font-family: 'Segoe UI', 'Microsoft YaHei', sans-serif; background: #1a1a2e; color: #e0e0e0; }
.nav { background: #16213e; padding: 12px 24px; display: flex; gap: 24px; align-items: center; }
.nav a { color: #e0e0e0; text-decoration: none; font-size: 16px; }
.nav a:hover { color: #00d4ff; }
.nav .logo { font-size: 20px; font-weight: bold; color: #00d4ff; margin-right: auto; }
.container { max-width: 1200px; margin: 24px auto; padding: 0 24px; }
.card { background: #16213e; border-radius: 12px; padding: 24px; margin-bottom: 24px; }
.stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-bottom: 24px; }
.stat-card { background: #0f3460; border-radius: 12px; padding: 24px; text-align: center; }
.stat-card .num { font-size: 36px; font-weight: bold; color: #00d4ff; }
.stat-card .label { font-size: 14px; color: #888; margin-top: 8px; }
table { width: 100%; border-collapse: collapse; }
th, td { padding: 12px 16px; text-align: left; border-bottom: 1px solid #0f3460; }
th { color: #00d4ff; font-size: 14px; }
tr:hover { background: #0f3460; }
.btn { padding: 8px 16px; border: none; border-radius: 6px; cursor: pointer; font-size: 14px; }
.btn-primary { background: #00d4ff; color: #16213e; }
.btn-primary:hover { background: #00b8d4; }
.btn-danger { background: #e74c3c; color: white; }
.btn-danger:hover { background: #c0392b; }
.btn-sm { padding: 4px 10px; font-size: 12px; }
.btn:disabled { opacity: 0.5; cursor: not-allowed; }
.search-box { display: flex; gap: 12px; margin-bottom: 24px; }
.search-box input { flex: 1; padding: 10px 16px; background: #0f3460; border: 1px solid #1a1a2e; border-radius: 6px; color: #e0e0e0; font-size: 14px; }
.download-bar { background: #0f3460; border-radius: 8px; padding: 16px; margin-bottom: 24px; display: flex; align-items: center; gap: 16px; }
.download-bar .status { flex: 1; }
.download-bar .status .msg { font-size: 16px; }
.download-bar .status .time { font-size: 12px; color: #888; }
.spinner { display: inline-block; width: 20px; height: 20px; border: 3px solid #0f3460; border-top: 3px solid #00d4ff; border-radius: 50%; animation: spin 1s linear infinite; }
@keyframes spin { 100% { transform: rotate(360deg); } }
.badge { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
.badge-video { background: #8e44ad; color: white; }
.badge-image { background: #27ae60; color: white; }
.top-list { list-style: none; }
.top-list li { padding: 8px 0; display: flex; justify-content: space-between; border-bottom: 1px solid #0f3460; }
.top-list .name { color: #00d4ff; }
.top-list .count { color: #f39c12; font-weight: bold; }
.extract-form textarea { width: 100%; padding: 10px; background: #0f3460; border: 1px solid #1a1a2e; border-radius: 6px; color: #e0e0e0; font-size: 14px; }
.log-box { background: #0a0a1a; border: 1px solid #0f3460; border-radius: 8px; padding: 12px; height: 420px; overflow-y: auto; font-family: 'Consolas', monospace; font-size: 13px; white-space: pre-wrap; color: #b0e0e0; }
.lightbox { position:fixed; inset:0; z-index:10000; background:rgba(0,0,0,.9); display:none; align-items:center; justify-content:center; padding:24px; }
.lightbox.open { display:flex; }
.lightbox img,.lightbox video { max-width:95vw; max-height:90vh; object-fit:contain; }
.lightbox-close { position:absolute; top:18px; right:24px; font-size:32px; color:white; background:transparent; border:0; cursor:pointer; }
.preview-tile { position:relative; width:76px; height:100px; background:#080812; border-radius:5px; overflow:hidden; cursor:zoom-in; }
.preview-tile img,.preview-tile video { width:100%; height:100%; object-fit:cover; }
.preview-tile button { position:absolute; right:2px; top:2px; padding:2px 5px; background:#e74c3c; color:white; border:0; border-radius:4px; cursor:pointer; }
"""


def nav_html():
    return """
<div class="nav">
  <span class="logo">抖音博主管理</span>
  <a href="/">统计面板</a>
  <a href="/authors">博主列表</a>
  <a href="/library-health">资料库体检</a>
  <a href="/tasks">下载任务</a>
  <a href="/collections">收藏与筛选</a>
  <a href="/trash">删除回收站</a>
  <a href="/reviews">作品评价</a>
  <a href="/review-settings">评价维度</a>
  <a href="/manual-review">失败作品</a>
  <a href="/duplicates">重复博主</a>
  <a href="/pending">待确认</a>
  <a href="/extract">提取博主</a>
  <a href="/settings">系统配置</a>
</div>"""


def render_index(stats):
    top_html = ""
    for name, count in stats["top_authors"]:
        top_html += f'<li><span class="name">{name or "(未知)"}</span><span class="count">{count} 个</span></li>'

    status_msg = download_status["message"]
    status_time = download_status.get("start_time", "")[:19]
    spinner = '<div class="spinner"></div>' if download_status["running"] else ''

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>抖音博主管理</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="download-bar">
    {spinner}
    <div class="status">
      <div class="msg">{status_msg}</div>
      {f'<div class="time">开始时间: {status_time}</div>' if status_time else ''}
    </div>
    <button class="btn btn-primary" id="btn-download" onclick="startDownload()"
            {'disabled' if download_status['running'] else ''}>一键增量下载</button>
    <label>并发数: <input type="number" id="workers" value="{DEFAULT_WORKERS}" min="1" max="16" style="width:60px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;"></label>
  </div>

  <div class="stats-grid">
    <div class="stat-card"><div class="num">{stats['total_authors']}</div><div class="label">总博主数</div></div>
    <div class="stat-card"><div class="num">{stats['total_works']}</div><div class="label">总作品数</div></div>
    <div class="stat-card"><div class="num">{stats['recent_works']}</div><div class="label">近7天下载</div></div>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">下载量TOP5</h3>
    {'<ul class="top-list">' + top_html + '</ul>' if top_html else '<p style="color:#888;">暂无数据，先到「提取博主」页提取</p>'}
  </div>
</div>
<script>
function startDownload() {{
  if (!confirm('确认对所有博主执行增量下载？（只下新作品）')) return;
  const workers = parseInt(document.getElementById('workers').value) || {DEFAULT_WORKERS};
  fetch('/api/incremental', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{workers: workers}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) {{ alert(data.message); pollStatus(); }}
    else {{ alert('错误: ' + data.error); }}
  }});
}}
function pollStatus() {{
  fetch('/api/status').then(r => r.json()).then(data => {{
    document.querySelector('.download-bar .msg').textContent = data.message;
    document.getElementById('btn-download').disabled = data.running;
    if (data.running) {{ setTimeout(pollStatus, 2000); }}
    else {{ setTimeout(() => location.reload(), 1500); }}
  }});
}}
{('pollStatus();' if download_status['running'] else '')}
</script>
</body></html>"""


def render_authors(authors, search, page, total, per_page=50, categories=(), selected_category=None, favorite_only=False, uncategorized_only=False):
    rows_html = ""
    for r in authors:
        name = html.escape(r["nickname"] or "(未知)")
        last = fmt_ts(r["last_checked"])
        first = fmt_ts(r["first_seen"])
        author_id = r["author_id"]
        photo_count = r["photo_count"] or 0
        video_count = r["video_count"] or 0
        resource_count = photo_count + video_count
        category_options = ''.join(
            f'<option value="{category["category_id"]}">{html.escape(category["name"])}</option>'
            for category in categories
        )
        rows_html += f"""<tr>
          <td><a href="/authors/{author_id}" style="color:#00d4ff;text-decoration:none;">{name}</a>
              <div id="previews-{author_id}" style="display:flex;gap:5px;flex-wrap:wrap;max-width:430px;margin-top:8px;color:#888;"></div>
              <button class="btn btn-sm" onclick="loadPreviews('{author_id}')">换一组预览</button>
              <button class="btn btn-sm" onclick="evaluateAuthor('{author_id}')">博主评价</button>
              <div style="margin-top:8px"><label><input type="checkbox" id="favorite-{author_id}" {'checked' if r['favorite'] else ''} onchange="saveOrganization('{author_id}')"> 特别喜欢</label>
              <button class="btn btn-sm" onclick="openFolder('{author_id}')">打开文件夹</button></div>
              <div id="categories-{author_id}" style="display:flex;gap:8px;margin-top:8px;align-items:center;flex-wrap:wrap">
                <select id="category-select-{author_id}"><option value="">添加分类…</option>{category_options}</select>
                <select id="rating-select-{author_id}"><option value="5">5 星</option><option value="4">4 星</option><option value="3">3 星</option><option value="2">2 星</option><option value="1">1 星</option></select>
                <button class="btn btn-sm" onclick="addCategory('{author_id}')">添加</button>
                <button class="btn btn-primary btn-sm" onclick="saveAndNextAuthor('{author_id}')">保存并下一个</button>
                <span id="assigned-{author_id}"></span>
              </div></td>
          <td>{author_id}</td>
          <td>{r['aweme_count']}</td>
          <td>{resource_count}</td>
          <td>{photo_count}</td>
          <td>{video_count}</td>
          <td>{first}</td>
          <td>{last}</td>
          <td><button class="btn btn-primary btn-sm" onclick="dlAuthor('{author_id}')">下载</button>
              <button class="btn btn-danger btn-sm" onclick="delAuthor('{author_id}', '{name}')">移入回收站</button></td>
        </tr>"""

    total_pages = max(1, (total + per_page - 1) // per_page)
    filter_query = f"&search={search}" + (f"&category={selected_category}" if selected_category else "") + ("&favorite=1" if favorite_only else "") + ("&uncategorized=1" if uncategorized_only else "")
    prev_url = f"/authors?page={page-1}{filter_query}" if page > 1 else "#"
    next_url = f"/authors?page={page+1}{filter_query}" if page < total_pages else "#"
    pagination = f"""<div style="margin-top:16px; display:flex; gap:12px; align-items:center; justify-content:center;">
      <a href="{prev_url}" class="btn btn-primary btn-sm" style="text-decoration:none;{'opacity:0.4;pointer-events:none;' if page <= 1 else ''}">上一页</a>
      <span style="color:#888;">第 {page} / {total_pages} 页 · 共 {total} 个博主</span>
      <a href="{next_url}" class="btn btn-primary btn-sm" style="text-decoration:none;{'opacity:0.4;pointer-events:none;' if page >= total_pages else ''}">下一页</a>
    </div>"""

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>博主列表</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">博主列表 (共{total}个)</h3>
    <div class="search-box">
      <input type="text" id="search" value="{search}" placeholder="搜索博主昵称 / 抖音号 / secUid..." onkeydown="if(event.key==='Enter')doSearch()">
      <button class="btn btn-primary" onclick="doSearch()">搜索</button>
      <select id="category-filter"><option value="">全部分类</option>{''.join(f'<option value="{c["category_id"]}" {"selected" if selected_category == c["category_id"] else ""}>{c["name"]}</option>' for c in categories)}</select>
      <label><input type="checkbox" id="favorite-filter" {'checked' if favorite_only else ''}> 特别喜欢</label>
      <label><input type="checkbox" id="uncategorized-filter" {'checked' if uncategorized_only else ''}> 待分类</label>
      <button class="btn" onclick="manageCategories()">管理分类</button><a href="/trash" class="btn">删除回收站</a>
    </div>
    <table>
      <thead><tr><th>昵称</th><th>抖音号</th><th>作品总数</th><th>资源数量</th><th>图片数量</th><th>视频数量</th><th>首次记录</th><th>最后检查</th><th>操作</th></tr></thead>
      <tbody>{rows_html if rows_html else '<tr><td colspan="9" style="text-align:center;color:#888;padding:32px;">暂无博主记录</td></tr>'}</tbody>
    </table>
    {pagination}
  </div>
</div>
<script>
function doSearch() {{
  const q = document.getElementById('search').value;
  const category = document.getElementById('category-filter').value;
  const favorite = document.getElementById('favorite-filter').checked ? '&favorite=1' : '';
  const uncategorized = document.getElementById('uncategorized-filter').checked ? '&uncategorized=1' : '';
  location.href = '/authors?search=' + encodeURIComponent(q) + (category ? '&category=' + category : '') + favorite + uncategorized;
}}
async function loadPreviews(id) {{
  const box = document.getElementById('previews-' + id);
  box.textContent = '加载中…';
  const response = await fetch('/api/authors/' + encodeURIComponent(id) + '/previews');
  const result = await response.json();
  if (!result.items.length) {{ box.textContent = result.error || '没有可预览的媒体'; return; }}
  box.innerHTML = result.items.map(item => `<div class="preview-tile" onclick="openLightbox('${{item.url}}','${{item.kind}}')">${{item.kind === 'video'
    ? `<video src="${{item.url}}" muted playsinline preload="metadata" onloadedmetadata="this.currentTime=0.1"></video>`
    : `<img src="${{item.url}}" loading="lazy" alt="本地作品预览">`}}${{item.aweme_id ? `<button title="删除作品及本地文件" onclick="event.stopPropagation();deleteAuthorWork('${{id}}','${{item.aweme_id}}')">删</button>` : ''}}</div>`).join('');
}}
function openLightbox(url, kind) {{
  const box = document.getElementById('media-lightbox');
  box.innerHTML = `<button class="lightbox-close" onclick="closeLightbox()">×</button>${{kind === 'video' ? `<video src="${{url}}" controls autoplay playsinline controlsList="nodownload noplaybackrate"></video>` : `<img src="${{url}}" alt="作品大图">`}}`;
  box.classList.add('open');
}}
function closeLightbox() {{ const box=document.getElementById('media-lightbox'); box.classList.remove('open'); box.innerHTML=''; }}
async function deleteAuthorWork(authorId,awemeId) {{
  if (!confirm('删除这条作品并同时删除它的本地媒体文件？')) return;
  const response=await fetch(`/api/authors/${{encodeURIComponent(authorId)}}/works/${{encodeURIComponent(awemeId)}}`,{{method:'DELETE'}});
  const result=await response.json(); if(!response.ok)return alert(result.error||'删除失败');
  alert(result.message); loadPreviews(authorId);
}}
async function loadOrganization(id) {{
  const response = await fetch('/api/authors/' + encodeURIComponent(id) + '/organization');
  if (!response.ok) return;
  const state = await response.json();
  document.getElementById('favorite-' + id).checked = state.favorite;
  document.getElementById('assigned-' + id).innerHTML = state.categories.map(item => `<span>${{item.name}} ${{'★'.repeat(item.rating)}} <button onclick="removeCategory('${{id}}',${{item.category_id}})">×</button></span>`).join('');
}}
async function saveOrganization(id, categories) {{
  if (!categories) {{ const response = await fetch('/api/authors/' + encodeURIComponent(id) + '/organization'); categories = (await response.json()).categories; }}
  const favorite = document.getElementById('favorite-' + id).checked;
  const response = await fetch('/api/authors/' + encodeURIComponent(id) + '/organization', {{method:'PUT',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{favorite,categories}})}});
  const result = await response.json(); if (!response.ok) alert(result.error || '保存失败'); else loadOrganization(id);
}}
function addCategory(id) {{
  const select = document.getElementById('category-select-' + id);
  if (!select.value) return;
  fetch('/api/authors/' + encodeURIComponent(id) + '/organization').then(r=>r.json()).then(state=>{{
    const categories = state.categories.filter(item=>item.category_id !== Number(select.value));
    categories.push({{category_id:Number(select.value),rating:Number(document.getElementById('rating-select-' + id).value)}});
    saveOrganization(id,categories);
  }});
}}
function removeCategory(id, categoryId) {{
  fetch('/api/authors/' + encodeURIComponent(id) + '/organization').then(r=>r.json()).then(state=>saveOrganization(id,state.categories.filter(item=>item.category_id!==categoryId)));
}}
async function saveAndNextAuthor(id) {{
  const stateResponse = await fetch('/api/authors/' + encodeURIComponent(id) + '/organization');
  const state = await stateResponse.json();
  const selectedCategory = document.getElementById('category-select-' + id).value;
  const categories = state.categories.filter(item => !selectedCategory || item.category_id !== Number(selectedCategory));
  if (selectedCategory) categories.push({{category_id:Number(selectedCategory),rating:Number(document.getElementById('rating-select-' + id).value)}});
  const saved = await fetch('/api/authors/' + encodeURIComponent(id) + '/organization', {{method:'PUT',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{favorite:document.getElementById('favorite-' + id).checked,categories}})}});
  const result = await saved.json();
  if (!saved.ok) return alert(result.error || '保存失败');
  const currentUrl = new URL(location.href);
  if (currentUrl.searchParams.get('uncategorized') === '1' && selectedCategory) {{
    location.reload();
    return;
  }}
  const visibleAuthors = Array.from(document.querySelectorAll('input[id^="favorite-"]:not(#favorite-filter)'));
  const currentIndex = visibleAuthors.findIndex(input => input.id === 'favorite-' + id);
  if (visibleAuthors[currentIndex + 1]) {{
    visibleAuthors[currentIndex + 1].scrollIntoView({{behavior:'smooth',block:'center'}});
    return;
  }}
  const currentPage = Number(currentUrl.searchParams.get('page') || 1);
  const totalPages = Math.ceil({total} / {per_page});
  if (currentPage < totalPages) {{ currentUrl.searchParams.set('page', currentPage + 1); location.href = currentUrl; }}
  else alert('当前筛选队列已处理到末尾');
}}
async function manageCategories() {{
  const response = await fetch('/api/categories');
  const categories = await response.json();
  const choice = prompt('已有分类：' + categories.map(item => `${{item.category_id}}. ${{item.name}}`).join('、') + '\\n输入新分类名称，或输入分类编号修改/删除');
  if (!choice) return;
  if (/^\\d+$/.test(choice)) {{
    const category = categories.find(item => item.category_id === Number(choice));
    if (!category) return alert('找不到这个分类编号');
    const action = prompt(`修改「${{category.name}}」请输入新名称，删除请输入 DELETE`);
    if (!action) return;
    if (action === 'DELETE') {{
      if (!confirm(`删除分类「${{category.name}}」及其博主分配？`)) return;
      await fetch('/api/categories/' + category.category_id, {{method:'DELETE'}});
    }} else {{
      const updated = await fetch('/api/categories/' + category.category_id, {{method:'PATCH',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{name:action}})}});
      const result = await updated.json(); if (!updated.ok) return alert(result.error || '修改失败');
    }}
    location.reload();
    return;
  }}
  const created = await fetch('/api/categories',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{name:choice}})}});
  const result = await created.json(); if (!created.ok) return alert(result.error || '创建失败'); location.reload();
}}
async function openFolder(id) {{
  const response = await fetch('/api/authors/' + encodeURIComponent(id) + '/open-folder',{{method:'POST'}});
  const result = await response.json(); if (!response.ok) alert(result.error || '打开失败');
}}
async function evaluateAuthor(id) {{
  const response = await fetch('/api/review/dimensions');
  const dimensions = (await response.json()).filter(item => item.target_type === 'author' && item.is_active);
  if (!dimensions.length) return alert('请先在「评价维度」创建博主评价维度');
  const selected = prompt('选择博主评价维度编号：\\n' + dimensions.map(item => `${{item.dimension_id}}. ${{item.name}}${{item.definition ? '：' + item.definition : ''}}`).join('\\n'));
  const dimension = dimensions.find(item => item.dimension_id === Number(selected));
  if (!dimension) return;
  const answer = prompt(dimension.answer_type === 'rating' ? `给「${{dimension.name}}」打 1–5 星` : `填写「${{dimension.name}}」评价`);
  if (answer === null) return;
  const value = dimension.answer_type === 'rating' ? Number(answer) : answer.trim();
  if (dimension.answer_type === 'rating' && (!Number.isInteger(value) || value < 1 || value > 5)) return alert('星级必须为 1 到 5');
  if (dimension.answer_type === 'text' && !value) return alert('评价不能为空');
  const note = prompt('补充描述，可留空') || '';
  const saved = await fetch('/api/review/evaluations', {{method:'POST',headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{target_type:'author',target_id:id,dimension_id:dimension.dimension_id,value,note,status:'rated',source:'manual'}})}});
  const result = await saved.json(); if (!saved.ok) alert(result.error || '保存失败');
}}
function dlAuthor(secUid) {{
  if (!confirm('确认增量下载该博主？（只下新作品）')) return;
  fetch('/api/incremental', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{ids: [secUid]}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert(data.message);
    else alert('错误: ' + data.error);
  }});
}}
function delAuthor(secUid, name) {{
  if (!confirm('确认删除博主「' + name + '」？\\n仅删数据库记录，不删本地文件。')) return;
  fetch('/api/authors/' + secUid, {{method: 'DELETE'}})
    .then(r => r.json()).then(d => {{ if (d.ok) location.reload(); }});
}}
</script>
<script>document.querySelectorAll('input[id^="favorite-"]:not(#favorite-filter)').forEach(input => loadOrganization(input.id.slice(9)));</script>
<script>document.querySelectorAll('[id^="previews-"]').forEach(box => loadPreviews(box.id.slice(9)));</script>
<div id="media-lightbox" class="lightbox" onclick="if(event.target===this)closeLightbox()"></div>
</body></html>"""


def render_author_detail(author, works):
    name = author["nickname"] or "(未知)"
    author_id = author["author_id"]
    sec_uid = author["sec_uid"] or "-"
    folder = author["folder_path"] or "-"

    works_html = ""
    for w in works:
        wt = w["aweme_type"]
        badge = '<span class="badge badge-image">图集</span>' if wt == 68 else '<span class="badge badge-video">视频</span>'
        fname = (w["file_path"] or "").split("\\")[-1].split("/")[-1]
        works_html += f"<tr><td>{w['aweme_id']}</td><td>{badge}</td><td>{fmt_ts(w['create_time'])}</td><td>{w['downloaded_at'][:19] if w['downloaded_at'] else ''}</td><td style='font-size:12px;color:#888;'>{fname}</td></tr>"

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>{name} - 博主详情</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="color:#00d4ff;margin-bottom:16px;">{name}</h3>
    <div style="display:grid;grid-template-columns:repeat(2,1fr);gap:16px;">
      <div><strong>抖音号:</strong> {author_id}</div>
      <div><strong>secUid:</strong> <span style="font-size:12px;color:#888;">{sec_uid}</span></div>
      <div><strong>作品总数:</strong> {author['aweme_count']}</div>
      <div><strong>已下载:</strong> {author['downloaded_count']} 个</div>
      <div><strong>首次记录:</strong> {fmt_ts(author['first_seen'])}</div>
      <div><strong>最后检查:</strong> {fmt_ts(author['last_checked'])}</div>
      <div style="grid-column:span 2;"><strong>文件夹:</strong> <span style="font-size:12px;color:#888;">{folder}</span></div>
      <div style="grid-column:span 2;"><button class="btn btn-primary" onclick="openAuthorFolder()">打开文件夹</button></div>
    </div>
  </div>
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">已下载作品 ({len(works)}个)</h3>
    <table>
      <thead><tr><th>作品ID</th><th>类型</th><th>发布时间</th><th>下载时间</th><th>文件名</th></tr></thead>
      <tbody>{works_html if works_html else '<tr><td colspan="5" style="text-align:center;color:#888;padding:32px;">暂无下载记录</td></tr>'}</tbody>
    </table>
  </div>
  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap">
      <h3 style="color:#00d4ff">作品时间轴</h3>
      <div><button class="btn" onclick="loadTimeline(timelinePage-1)">上一页</button>
      <span id="timeline-page" style="color:#aaa"></span>
      <button class="btn" onclick="loadTimeline(timelinePage+1)">下一页</button></div>
    </div>
    <div id="timeline-items" style="margin-top:16px">加载中…</div>
  </div>
  <div class="card" style="border:1px solid #e74c3c;">
    <h3 style="color:#e74c3c;margin-bottom:16px;">危险操作</h3>
    <p style="color:#888;margin-bottom:12px;">移入删除回收站，不删除作品记录或本地媒体。</p>
    <button class="btn btn-danger" onclick="delAuthor()">移入删除回收站</button>
  </div>
</div>
<script>
function delAuthor() {{
  if (!confirm('确认将博主「{name}」移入删除回收站？媒体文件不会删除。')) return;
  fetch('/api/authors/{author_id}', {{method: 'DELETE'}})
    .then(r => r.json()).then(d => {{ if (d.ok) {{ alert('已删除'); location.href='/authors'; }} }});
}}
async function openAuthorFolder() {{
  const response = await fetch('/api/authors/{author_id}/open-folder', {{method:'POST'}});
  const result = await response.json(); if (!response.ok) alert(result.error || '打开失败');
}}
let timelinePage=1;
async function loadTimeline(page) {{
  if(page<1)return;
  const response=await fetch(`/api/authors/${{encodeURIComponent('{author_id}')}}/timeline?page=${{page}}&per_page=30`);
  const result=await response.json();if(!response.ok)return;
  if(page>result.total_pages)return;
  timelinePage=page;
  document.getElementById('timeline-page').textContent=`${{page}} / ${{result.total_pages}} · 共 ${{result.total}} 条`;
  let lastMonth=null;
  const html=result.items.map(item=>{{
    const month=item.create_time?new Date(item.create_time*1000).toLocaleDateString('zh-CN',{{year:'numeric',month:'long'}}):'时间未知';
    let heading='';if(month!==lastMonth){{lastMonth=month;heading=`<h4 style="margin:18px 0 8px;color:#00d4ff">${{month}}</h4>`;}}
    const media=item.media.filter(m=>m.available).map(m=>m.media_type==='video'
      ? `<video src="${{m.url}}" controls preload="none" playsinline controlsList="nodownload noplaybackrate" style="width:120px;max-height:180px"></video>`
      : `<img src="${{m.url}}" loading="lazy" style="width:120px;max-height:180px;object-fit:contain">`).join('');
    return heading+`<div style="display:flex;gap:12px;padding:12px 0;border-bottom:1px solid #0f3460;align-items:center;flex-wrap:wrap"><div style="width:120px">${{media||'媒体暂不可用'}}</div><div>作品 ${{item.aweme_id}}<br><span style="color:#888">${{item.create_time?new Date(item.create_time*1000).toLocaleDateString():'发布时间未知'}}</span></div></div>`;
  }}).join('');
  document.getElementById('timeline-items').innerHTML=html||'暂无作品';
}}
loadTimeline(1);
</script>
</body></html>"""


def render_duplicates(dups):
    rows_html = ""
    for d in dups:
        name = d["nickname"]
        ids = d["ids"].split(',')
        id_links = ''.join(
            f'<a href="/authors/{i}" style="color:#00d4ff;text-decoration:none;">{i}</a> '
            for i in ids
        )
        rows_html += f"""<tr>
          <td>{name}</td>
          <td>{d['cnt']}</td>
          <td>{id_links}</td>
        </tr>"""

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>重复博主</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:8px;color:#00d4ff;">重复博主</h3>
    <p style="color:#888;font-size:13px;margin-bottom:16px;">名字相同但抖音号不同的博主（疑似同一人的多个账号）。点击可进入详情。</p>
    <table>
      <thead><tr><th>昵称</th><th>数量</th><th>抖音号</th></tr></thead>
      <tbody>{rows_html if rows_html else '<tr><td colspan="3" style="text-align:center;color:#888;padding:32px;">没有重复博主 ✅</td></tr>'}</tbody>
    </table>
  </div>
</div>
</body></html>"""


def render_trash(authors):
    rows = "".join(
        f"<tr><td>{a['nickname'] or '(未知)'}</td><td>{a['author_id']}</td>"
        f"<td>{a['folder_path'] or ''}</td><td>{a['deleted_at'] or ''}</td>"
        f"<td><button class='btn btn-primary' onclick=\"restoreAuthor('{a['author_id']}')\">恢复</button> "
        f"<button class='btn btn-danger' onclick=\"purgeAuthor('{a['author_id']}')\">永久删除数据库记录</button></td></tr>"
        for a in authors
    )
    if not rows:
        rows = '<tr><td colspan="5" style="text-align:center;color:#aaa;padding:28px">回收站为空</td></tr>'
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>删除回收站</title>
<style>{CSS}</style></head><body>{nav_html()}<div class="container"><div class="card">
<h2 style="color:#00d4ff;margin-bottom:16px">删除回收站</h2>
<p style="color:#aaa;margin-bottom:16px">移入回收站不会删除媒体文件。永久删除只清理数据库记录。</p>
<table><thead><tr><th>昵称</th><th>博主 ID</th><th>文件夹</th><th>移入时间</th><th>操作</th></tr></thead><tbody>{rows}</tbody></table>
</div></div><script>
async function restoreAuthor(id) {{ const r=await fetch('/api/trash/'+encodeURIComponent(id)+'/restore',{{method:'POST'}}); if(r.ok) location.reload(); }}
async function purgeAuthor(id) {{ if(!confirm('永久删除该博主及作品数据库记录？媒体文件不会删除。')) return; const r=await fetch('/api/trash/'+encodeURIComponent(id),{{method:'DELETE'}}); if(r.ok) location.reload(); }}
</script></body></html>"""


def render_manual_review(rows):
    grouped = {}
    for row in rows:
        grouped.setdefault((row["author_id"], row["aweme_id"]), {
            "nickname": row["nickname"], "status": row["status"],
            "attempts": row["attempts"], "error": row["last_error"], "media": []
        })
        if row["target_path"]:
            grouped[(row["author_id"], row["aweme_id"])]["media"].append(
                f"{row['media_status']}: {row['target_path']}"
            )
    content = []
    for (author_id, aweme_id), item in grouped.items():
        media = "<br>".join(html.escape(value) for value in item["media"]) or "没有已登记媒体项"
        content.append(f"""<tr><td>{html.escape(item['nickname'] or author_id)}</td><td>{html.escape(aweme_id)}</td>
<td>{html.escape(item['status'])} · 尝试 {item['attempts']} 次<br>{html.escape(item['error'])}</td><td>{media}</td>
<td><button class="btn btn-primary" onclick="confirmDone('{html.escape(author_id)}','{html.escape(aweme_id)}')">人工确认完成</button></td></tr>""")
    table_rows = "".join(content) or '<tr><td colspan="5" style="text-align:center;color:#aaa;padding:28px">没有待处理作品</td></tr>'
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>失败作品</title><style>{CSS}</style></head>
<body>{nav_html()}<div class="container"><div class="card">
<h2 style="color:#00d4ff;margin-bottom:12px">失败作品与人工审核</h2>
<p style="color:#aaa;margin-bottom:16px">续传会重新提取作品媒体地址。确认完成前请核对已下载文件和缺失项，确认结果会留有审计记录。</p>
<button class="btn btn-primary" onclick="retryPending()">重新提取地址并继续下载</button>
<div class="card" style="margin-top:16px;padding:16px"><strong id="retry-message">当前没有续传任务</strong><pre id="retry-log" class="log-box" style="height:260px;margin-top:10px"></pre></div>
<table style="margin-top:18px"><thead><tr><th>博主</th><th>作品 ID</th><th>状态与错误</th><th>媒体项路径</th><th>操作</th></tr></thead><tbody>{table_rows}</tbody></table>
</div></div><script>
async function retryPending() {{ const r=await fetch('/api/pending-works/retry',{{method:'POST'}}); const d=await r.json(); if(!r.ok)return alert(d.error||'启动失败'); document.getElementById('retry-message').textContent=d.message; pollRetryStatus(); }}
async function pollRetryStatus() {{ const r=await fetch('/api/status'); const s=await r.json(); document.getElementById('retry-message').textContent=s.message; const log=document.getElementById('retry-log'); log.textContent=s.log||''; log.scrollTop=log.scrollHeight; if(s.running)setTimeout(pollRetryStatus,800); }}
pollRetryStatus();
async function confirmDone(authorId,awemeId) {{ if(!confirm('确认你已审查并接受此作品当前归档状态？'))return; const r=await fetch(`/api/pending-works/${{encodeURIComponent(authorId)}}/${{encodeURIComponent(awemeId)}}/confirm`,{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{note:prompt('审查说明，可留空')||''}})}}); const d=await r.json(); if(!r.ok)return alert(d.error||'确认失败'); location.reload(); }}
</script></body></html>"""


def render_extract():
    skip_days = dy_pipeline.get_config("skip_downloaded_days", "3")
    running = download_status["running"]
    status_msg = download_status["message"] if running else "空闲"
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>提取博主</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">从喜欢列表提取</h3>
    <p style="color:#888;margin-bottom:12px;">两种方式二选一：①填「提取前 N 个新博主」>0 时，自动跳过最近已下载的，凑够 N 个新博主；②否则按「范围」提取第 start~end 个。可在<a href="/settings" style="color:#00d4ff;">系统配置</a>改跳过天数。</p>
    <div style="display:flex; gap:12px; align-items:center; flex-wrap:wrap;">
      <label>提取前 N 个新博主: <input type="number" id="top-count" value="0" min="0" style="width:70px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;"></label>
      <label style="color:#888;">范围:</label>
      <input type="number" id="like-start" value="1" min="1" style="width:80px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <span style="color:#888;">-</span>
      <input type="number" id="like-end" value="30" min="1" style="width:80px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <label>并发数: <input type="number" id="workers-likes" value="{DEFAULT_WORKERS}" min="1" max="16" style="width:60px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;"></label>
      <label>循环次数(仅前N模式): <input type="number" id="loop-count" value="1" min="1" max="100" style="width:60px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;"></label>
      <label><input type="checkbox" id="preview-plan"> 启动前预览处理计划</label>
      <button class="btn btn-primary" id="btn-likes" onclick="startLikes()" {'disabled' if running else ''}>开始提取并下载</button>
      <span id="status-msg" style="color:#00d4ff;font-size:14px;">{status_msg}</span>
    </div>
    <div id="plan-preview" style="display:none;margin-top:16px;padding:16px;background:#0a0a1a;border-radius:8px"></div>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">按 ID 提取</h3>
    <p style="color:#888;margin-bottom:12px;">支持抖音号 / 短ID / secUid（MS4wLj开头），多个用逗号或换行分隔</p>
    <div class="extract-form">
      <textarea id="ids" rows="4" placeholder="例如：&#10;37890832945&#10;MS4wLjABAAAAvzoFBKF9up0UNK1rr62MKY8XyFPKsmABaip6LmU9g_XAAVIBZ1vEUd3gxnrV3Oeq"></textarea>
    </div>
    <div style="margin-top:12px; display:flex; gap:12px; align-items:center;">
      <button class="btn btn-primary" id="btn-ids" onclick="startIds()" {'disabled' if running else ''}>开始提取并下载</button>
      <label>并发数: <input type="number" id="workers-ids" value="{DEFAULT_WORKERS}" min="1" max="16" style="width:60px;padding:6px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;"></label>
    </div>
  </div>
  <div class="card">
    <h3 style="margin-bottom:12px;color:#00d4ff;">实时日志</h3>
    <div class="log-box" id="log-box">等待执行...</div>
  </div>
  <p style="color:#888;font-size:13px;">提取过程中会弹出浏览器窗口，请保持登录状态。</p>
</div>
<script>
function startLikes() {{
  const start = parseInt(document.getElementById('like-start').value);
  const end = parseInt(document.getElementById('like-end').value);
  const workers = parseInt(document.getElementById('workers-likes').value) || {DEFAULT_WORKERS};
  const topCount = parseInt(document.getElementById('top-count').value) || 0;
  let loopCount = 1;
  if (topCount > 0) loopCount = parseInt(document.getElementById('loop-count').value) || 1;
  else if (!start || !end || end < start) return alert('范围无效');
  startOrPreview({{mode:'likes',start,end,workers,loop_count:loopCount,top_count:topCount}},'btn-likes');
}}
function startIds() {{
  const ids = document.getElementById('ids').value.trim();
  if (!ids) return alert('请输入博主ID');
  const workers = parseInt(document.getElementById('workers-ids').value) || {DEFAULT_WORKERS};
  startOrPreview({{mode:'ids',ids,workers}},'btn-ids');
}}
async function startOrPreview(payload,buttonId) {{
  const usePreview=document.getElementById('preview-plan').checked;
  if(!usePreview){{if(!confirm('确认开始此下载任务？'))return;return launchTask(payload,buttonId);}}
  document.getElementById(buttonId).disabled=true;
  document.getElementById('status-msg').textContent='正在读取目标博主并生成计划…';
  const response=await fetch('/api/plan-previews',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(payload)}});
  const result=await response.json();if(!response.ok){{document.getElementById(buttonId).disabled=false;return alert(result.error);}}
  pollPlan(result.preview_id,payload,buttonId);
}}
async function pollPlan(id,payload,buttonId) {{
  const result=await fetch(`/api/plan-previews/${{id}}`).then(response=>response.json());
  const box=document.getElementById('plan-preview');box.style.display='block';
  if(result.status==='running'){{box.textContent='正在读取目标博主…';setTimeout(()=>pollPlan(id,payload,buttonId),1000);return;}}
  if(result.status!=='ready'){{box.textContent='计划生成失败：'+result.error;document.getElementById(buttonId).disabled=false;return;}}
  const plan=result.result;
  box.innerHTML=`<h3 style="color:#00d4ff">本次计划包含 ${{plan.target_author_count}} 位博主</h3><p style="color:#aaa;margin:8px 0">作品数量阈值为 ${{plan.threshold}}。${{plan.note}}</p><ul>${{plan.authors.map(author=>`<li>${{escapePlanText(author.nickname||author.author_id)}} · ${{author.known_author?'已有归档记录':'新博主'}} · 已归档 ${{author.downloaded_count}} 条</li>`).join('')}}</ul><button class="btn btn-primary" onclick="confirmPlan('${{id}}','${{buttonId}}')">按此计划开始</button> <button class="btn" onclick="document.getElementById('plan-preview').style.display='none';document.getElementById('${{buttonId}}').disabled=false">返回修改</button>`;
}}
function escapePlanText(value){{return String(value||'').replace(/[&<>"']/g,char=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[char]));}}
async function confirmPlan(id,buttonId){{const response=await fetch(`/api/plan-previews/${{id}}/start`,{{method:'POST'}});const result=await response.json();if(!response.ok)return alert(result.error);document.getElementById('status-msg').textContent=result.message;pollStatus();}}
async function launchTask(payload,buttonId){{
  document.getElementById(buttonId).disabled=true;document.getElementById('status-msg').textContent='执行中…';
  const response=await fetch('/api/extract',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(payload)}});
  const result=await response.json();if(!response.ok||!result.ok){{document.getElementById(buttonId).disabled=false;document.getElementById('status-msg').textContent='空闲';return alert(result.error||'任务启动失败');}}
  document.getElementById('status-msg').textContent='任务已启动';pollStatus();
}}
function pollStatus() {{
  fetch('/api/status').then(r => r.json()).then(data => {{
    document.getElementById('status-msg').textContent = data.message;
    const box = document.getElementById('log-box');
    if (box) {{ box.textContent = data.log || '(暂无输出)'; box.scrollTop = box.scrollHeight; }}
    if (data.running) {{
      setTimeout(pollStatus, 800);
    }} else {{
      document.getElementById('btn-likes').disabled = false;
      document.getElementById('btn-ids').disabled = false;
      // 完成后保留日志，不自动刷新页面（统计可手动回首页查看）
    }}
  }});
}}
window.addEventListener('load', () => {{
  fetch('/api/status').then(r => r.json()).then(data => {{
    if (data.running) {{
      document.getElementById('status-msg').textContent = data.message;
      const box = document.getElementById('log-box');
      if (box) {{ box.textContent = data.log || '(暂无输出)'; box.scrollTop = box.scrollHeight; }}
      document.getElementById('btn-likes').disabled = true;
      document.getElementById('btn-ids').disabled = true;
      pollStatus();
    }}
  }});
}});
</script>
</body></html>"""


def render_pending(authors, threshold):
    if not authors:
        rows_html = '<tr><td colspan="6" style="text-align:center;color:#888;padding:40px;">暂无待确认博主 ✅</td></tr>'
    else:
        rows_html = ""
        for a in authors:
            name = a["nickname"] or "(未知)"
            last = fmt_ts(a["last_checked"])
            first = fmt_ts(a["first_seen"])
            rows_html += f"""<tr>
          <td><a href="/authors/{a['author_id']}" style="color:#00d4ff;">{a['author_id']}</a></td>
          <td>{name}</td>
          <td style="color:#f39c12;font-weight:bold;">{a['aweme_count']}</td>
          <td>{first}</td>
          <td>{last}</td>
          <td>
            <button class="btn btn-primary btn-sm" onclick="dlAuthor('{a['author_id']}')">下载</button>
            <button class="btn btn-danger btn-sm" onclick="ignoreAuthor('{a['author_id']}')">忽略</button>
          </td>
        </tr>"""

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>待确认博主</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:8px;color:#00d4ff;">待确认博主</h3>
    <p style="color:#888;font-size:13px;margin-bottom:16px;">作品数 &gt; {threshold} 的博主不自动下载，在此人工确认。点「下载」触发下载，点「忽略」清除标记不下载。</p>
    <table>
      <thead><tr><th>博主ID</th><th>昵称</th><th>作品数</th><th>首次记录</th><th>最后检查</th><th>操作</th></tr></thead>
      <tbody>{rows_html}</tbody>
    </table>
  </div>
</div>
<script>
function dlAuthor(id) {{
  if (!confirm('确认下载博主 ' + id + ' 的全部作品？\\n（会先清除待确认标记，然后后台下载）')) return;
  fetch('/api/pending/' + encodeURIComponent(id) + '/download', {{method: 'POST'}})
    .then(r => r.json()).then(data => {{
      if (data.ok) {{ alert('✅ 已开始下载 ' + id); location.reload(); }}
      else {{ alert('❌ ' + (data.error || '启动失败')); }}
    }});
}}
function ignoreAuthor(id) {{
  if (!confirm('忽略博主 ' + id + '？（清除待确认标记，不下载）')) return;
  fetch('/api/pending/' + encodeURIComponent(id) + '/ignore', {{method: 'POST'}})
    .then(r => r.json()).then(data => {{ if (data.ok) location.reload(); }});
}}
</script>
</body></html>"""


def render_settings(skip_days, threshold, download_dir):
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>系统配置</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">系统配置</h3>
    <div style="display:flex; gap:12px; align-items:center; flex-wrap:wrap;">
      <label style="min-width:220px;">新下载保存目录：</label>
      <input type="text" id="download_dir" value="{html.escape(str(download_dir), quote=True)}" style="width:min(680px,70vw);padding:8px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <button class="btn btn-primary" onclick="saveDownloadDir()">保存目录</button>
    </div>
    <p style="color:#888;font-size:13px;margin-top:12px;line-height:1.6;">
      后续新下载按此目录保存。更换目录不会搬迁旧媒体；博主作品记录仍保留各自实际文件路径。
    </p>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">喜欢列表检查间隔</h3>
    <div style="display:flex; gap:12px; align-items:center; flex-wrap:wrap;">
      <label style="min-width:220px;">跳过最近 N 天已下载的博主：</label>
      <input type="number" id="skip_days" value="{skip_days}" min="0" max="365" style="width:100px;padding:8px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <span style="color:#888;font-size:13px;">天</span>
      <button class="btn btn-primary" onclick="saveConfig()">保存</button>
    </div>
    <p style="color:#888;font-size:13px;margin-top:12px;line-height:1.6;">
      • 从喜欢列表提取时，若某博主在最近 N 天内已下载过（按 last_checked 判断），会自动跳过。<br>
      • 设为 0 表示不跳过，每次都全量提取。
    </p>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">作品数量阈值</h3>
    <div style="display:flex; gap:12px; align-items:center; flex-wrap:wrap;">
      <label style="min-width:220px;">作品数超过此值标记待确认：</label>
      <input type="number" id="threshold" value="{threshold}" min="1" style="width:100px;padding:8px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <span style="color:#888;font-size:13px;">个</span>
      <button class="btn btn-primary" onclick="saveThreshold()">保存</button>
    </div>
    <p style="color:#888;font-size:13px;line-height:1.6;">
      • 提取博主时，作品总数超过此阈值的博主会被标记为<a href="/pending" style="color:#00d4ff;">待确认</a>，不自动下载。<br>
      • 你可以在待确认页决定是否下载或忽略。
    </p>
  </div>
</div>
<script>
function saveDownloadDir() {{
  const downloadDir = document.getElementById('download_dir').value.trim();
  if (!downloadDir) return alert('请输入下载目录');
  fetch('/api/settings', {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{download_dir:downloadDir}})}})
    .then(r=>r.json()).then(data=>{{ if(data.ok) alert('✅ '+data.message); else alert('❌ '+data.error); }});
}}
function saveConfig() {{
  const days = parseInt(document.getElementById('skip_days').value);
  if (isNaN(days) || days < 0) return alert('请输入 >= 0 的整数');
  fetch('/api/settings', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{skip_downloaded_days: days}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert('✅ ' + data.message);
    else alert('❌ ' + data.error);
  }});
}}
function saveThreshold() {{
  const t = parseInt(document.getElementById('threshold').value);
  if (isNaN(t) || t < 1) return alert('请输入 >= 1 的整数');
  fetch('/api/settings', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{works_confirm_threshold: t}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert('✅ ' + data.message);
    else alert('❌ ' + data.error);
  }});
}}
</script>
</body></html>"""


def render_reviews():
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>作品评价</title>
<style>{CSS}
.review-layout {{ display:grid; grid-template-columns:minmax(0, 2fr) minmax(280px, 1fr); gap:20px; }}
.preview {{ min-height:320px; display:flex; align-items:center; justify-content:center; background:#0a0a1a; border-radius:8px; overflow:hidden; position:relative; }}
.preview img, .preview video {{ max-width:100%; max-height:520px; }}
.review-control label {{ display:block; margin:12px 0 6px; color:#aaa; }}
.review-control textarea, .review-control input, .review-control select {{ width:100%; padding:9px; background:#0f3460; border:1px solid #1a1a2e; border-radius:6px; color:#eee; }}
.stars {{ display:flex; gap:8px; margin:8px 0; }}
.stars button {{ background:#0f3460; color:#aaa; font-size:24px; padding:4px 10px; }}
.stars button.selected {{ color:#f1c40f; }}
@media(max-width:800px) {{ .review-layout {{ grid-template-columns:1fr; }} }}
</style></head><body>
{nav_html()}
<div class="container">
  <div class="card" style="display:flex;gap:14px;align-items:center;flex-wrap:wrap;">
    <label>评价维度 <select id="dimension"></select></label>
    <label>队列 <select id="state"><option value="unreviewed">未评价</option><option value="uncertain">拿不准</option><option value="all">全部作品</option></select></label>
    <button class="btn btn-primary" onclick="loadWorks(1)">加载</button>
    <span id="queue-info" style="color:#aaa"></span>
  </div>
  <div id="empty" class="card" style="display:none;color:#aaa;">当前队列没有作品。可以切换队列状态，或先到「评价维度」创建作品评价维度。</div>
  <div id="review-card" class="card" style="display:none;">
    <div style="display:flex;justify-content:space-between;gap:12px;align-items:center;margin-bottom:14px;flex-wrap:wrap;">
      <div><strong id="author-name"></strong> <span id="work-meta" style="color:#aaa"></span></div>
      <a id="author-link" style="color:#00d4ff"></a>
    </div>
    <div class="review-layout">
      <div id="preview" class="preview"></div>
      <div class="review-control">
        <div id="answer-area"></div>
        <label for="evaluation-note">补充描述</label>
        <textarea id="evaluation-note" rows="5" placeholder="记录你作出判断的依据或其他观察"></textarea>
        <div style="display:flex;gap:8px;margin-top:12px;flex-wrap:wrap;">
          <button class="btn btn-primary" onclick="saveEvaluation('rated')">保存评价</button>
          <button class="btn" onclick="saveEvaluation('uncertain')">拿不准</button>
          <button class="btn" onclick="saveEvaluation('not_applicable')">不适用</button>
          <button class="btn" onclick="move(1)">跳过</button>
        </div>
      </div>
    </div>
    <div style="display:flex;justify-content:space-between;margin-top:16px;">
      <button class="btn" onclick="move(-1)">上一条</button>
      <span id="item-counter" style="color:#aaa"></span>
      <button class="btn" onclick="move(1)">下一条</button>
    </div>
  </div>
</div>
<div id="review-lightbox" class="lightbox" onclick="if(event.target===this)closeReviewLightbox()"></div>
<script>
let items = [];
let currentIndex = 0;
let currentDimension = null;
let selectedRating = null;
let pageNumber = 1;

async function initialize() {{
  const response = await fetch('/api/review/dimensions');
  const dimensions = await response.json();
  const select = document.getElementById('dimension');
  const workDimensions = dimensions.filter(item => item.target_type === 'work' && item.is_active);
  select.innerHTML = workDimensions.map(item => `<option value="${{item.dimension_id}}">${{escapeHtml(item.name)}} · ${{item.answer_type === 'rating' ? '星级' : '文字'}}</option>`).join('');
  if (!workDimensions.length) {{
    document.getElementById('empty').style.display = 'block';
    document.getElementById('empty').innerHTML = '还没有启用的作品评价维度。请先到 <a href="/review-settings" style="color:#00d4ff">评价维度</a> 创建。';
    return;
  }}
  await loadWorks(1);
}}

function escapeHtml(value) {{
  return String(value ?? '').replace(/[&<>"']/g, char => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[char]));
}}

async function loadWorks(page) {{
  pageNumber = page;
  const dimensionId = document.getElementById('dimension').value;
  const state = document.getElementById('state').value;
  const response = await fetch(`/api/review/works?dimension_id=${{encodeURIComponent(dimensionId)}}&state=${{encodeURIComponent(state)}}&page=${{page}}&per_page=20`);
  const result = await response.json();
  if (!response.ok) {{ alert(result.error || '作品加载失败'); return; }}
  currentDimension = result.definition;
  items = result.items;
  currentIndex = 0;
  document.getElementById('queue-info').textContent = `共 ${{result.total}} 条 · 第 ${{result.page}} 页`;
  document.getElementById('empty').style.display = items.length ? 'none' : 'block';
  document.getElementById('review-card').style.display = items.length ? 'block' : 'none';
  if (items.length) renderItem();
}}

function renderItem() {{
  const item = items[currentIndex];
  selectedRating = item.status === 'rated' && currentDimension.answer_type === 'rating' ? Number(item.value) : null;
  document.getElementById('author-name').textContent = item.nickname || item.author_id || '未知博主';
  const availableMedia = item.media_items.filter(media => media.available);
  const hasImages = availableMedia.some(media => media.media_type === 'image');
  const hasVideos = availableMedia.some(media => media.media_type === 'video');
  const mediaLabel = hasImages && hasVideos ? '图片与视频' : hasImages ? '图集' : '视频';
  document.getElementById('work-meta').textContent = `作品 ${{item.aweme_id}} · ${{mediaLabel}} · ${{item.media_available ? '媒体可用' : '媒体缺失或不可访问'}}`;
  const authorLink = document.getElementById('author-link');
  authorLink.href = `/authors/${{encodeURIComponent(item.author_id)}}`;
  authorLink.textContent = '查看博主';
  const preview = document.getElementById('preview');
  if (!item.media_available) {{
    preview.innerHTML = '<span style="color:#aaa;padding:24px;text-align:center">本地媒体文件不可用，暂时无法评价。请检查归档路径或作品记录。</span>';
  }} else if (hasImages) {{
    const images=availableMedia.filter(media=>media.media_type === 'image');
    preview.innerHTML = `<div style="display:flex;gap:8px;max-width:100%;overflow:auto;align-items:center">${{images.map(media=>`<img src="${{media.url}}" alt="作品 ${{escapeHtml(item.aweme_id)}}" onclick="openReviewLightbox('${{media.url}}')" style="max-width:100%;max-height:500px;object-fit:contain;cursor:zoom-in">`).join('')}}</div>`;
  }} else {{
    preview.innerHTML = `<video src="${{item.preview_url}}" controls preload="metadata" playsinline controlsList="nodownload noplaybackrate" ondblclick="event.preventDefault();openReviewVideoLightbox('${{item.preview_url}}')"></video>`;
  }}
  if (item.media_available) preview.insertAdjacentHTML('beforeend', `<button class="btn btn-danger" style="position:absolute;right:12px;top:12px" onclick="deleteReviewWork('${{escapeHtml(item.aweme_id)}}')">删除作品及文件</button>`);
  const answerArea = document.getElementById('answer-area');
  if (currentDimension.answer_type === 'rating') {{
    answerArea.innerHTML = `<label>${{escapeHtml(currentDimension.name)}}${{currentDimension.definition ? ` · ${{escapeHtml(currentDimension.definition)}}` : ''}}</label><div class="stars">${{[1,2,3,4,5].map(value => `<button class="btn ${{selectedRating === value ? 'selected' : ''}}" onclick="chooseRating(${{value}})" aria-label="${{value}} 星">★</button>`).join('')}}</div><span style="color:#aaa">${{selectedRating ? `${{selectedRating}} 星` : '请选择 1–5 星'}}</span>`;
  }} else {{
    answerArea.innerHTML = `<label>${{escapeHtml(currentDimension.name)}}${{currentDimension.definition ? ` · ${{escapeHtml(currentDimension.definition)}}` : ''}}</label><textarea id="text-answer" rows="5" placeholder="输入评价">${{escapeHtml(item.status === 'rated' ? item.value : '')}}</textarea>`;
  }}
  document.getElementById('evaluation-note').value = item.note || '';
  document.getElementById('item-counter').textContent = `${{currentIndex + 1}} / ${{items.length}}`;
}}

function openReviewLightbox(url) {{
  const box=document.getElementById('review-lightbox');
  box.innerHTML=`<button class="lightbox-close" onclick="closeReviewLightbox()">×</button><img src="${{url}}" alt="作品大图">`;
  box.classList.add('open');
}}
function openReviewVideoLightbox(url) {{
  const box=document.getElementById('review-lightbox');
  box.innerHTML=`<button class="lightbox-close" onclick="closeReviewLightbox()">×</button><video src="${{url}}" controls autoplay playsinline controlsList="nodownload noplaybackrate"></video>`;
  box.classList.add('open');
}}
function closeReviewLightbox() {{ const box=document.getElementById('review-lightbox');box.classList.remove('open');box.innerHTML=''; }}
async function deleteReviewWork(awemeId) {{
  if(!confirm('删除这条作品并同时删除它的本地媒体文件？作品评价也会一并删除。'))return;
  const response=await fetch(`/api/review/works/${{encodeURIComponent(awemeId)}}`,{{method:'DELETE'}});
  const result=await response.json();if(!response.ok)return alert(result.error||'删除失败');
  alert(result.message);await loadWorks(pageNumber);
}}

function chooseRating(value) {{
  const note = document.getElementById('evaluation-note').value;
  selectedRating = value;
  renderItem();
  document.getElementById('evaluation-note').value = note;
}}

async function saveEvaluation(status) {{
  const item = items[currentIndex];
  if (!item.media_available) return alert('媒体文件不可用，当前不能评价这条作品');
  let value = null;
  if (status === 'rated') {{
    value = currentDimension.answer_type === 'rating' ? selectedRating : document.getElementById('text-answer').value.trim();
    if (!value) return alert(currentDimension.answer_type === 'rating' ? '请先选择星级' : '请填写评价');
  }}
  const response = await fetch('/api/review/evaluations', {{
    method:'POST', headers:{{'Content-Type':'application/json'}},
    body:JSON.stringify({{target_type:'work', target_id:item.aweme_id, dimension_id:currentDimension.dimension_id,
      status, value, note:document.getElementById('evaluation-note').value, source:'manual'}})
  }});
  const result = await response.json();
  if (!response.ok) return alert(result.error || '保存失败');
  const stateFilter = document.getElementById('state').value;
  if (stateFilter === 'unreviewed' || (stateFilter === 'uncertain' && status !== 'uncertain')) {{
    items.splice(currentIndex, 1);
    if (!items.length) return loadWorks(pageNumber > 1 ? pageNumber - 1 : 1);
    currentIndex = Math.min(currentIndex, items.length - 1);
    renderItem();
  }} else if (stateFilter === 'uncertain') {{
    items[currentIndex].status = status;
    items[currentIndex].value = value;
    items[currentIndex].note = document.getElementById('evaluation-note').value;
    move(1);
  }} else {{
    items[currentIndex].status = status;
    items[currentIndex].value = value;
    items[currentIndex].note = document.getElementById('evaluation-note').value;
    renderItem();
  }}
}}

function move(delta) {{
  if (!items.length) return;
  const next = currentIndex + delta;
  if (next >= 0 && next < items.length) {{ currentIndex = next; renderItem(); return; }}
  if (delta > 0) loadWorks(pageNumber + 1);
  else if (pageNumber > 1) loadWorks(pageNumber - 1).then(() => {{ currentIndex = Math.max(0, items.length - 1); renderItem(); }});
}}

document.addEventListener('keydown', event => {{
  if (event.target.matches('textarea, input, select')) return;
  if (event.key === 'ArrowRight') move(1);
  if (event.key === 'ArrowLeft') move(-1);
  if (/^[1-5]$/.test(event.key) && currentDimension?.answer_type === 'rating') chooseRating(Number(event.key));
}});
initialize();
</script>
</body></html>"""


def render_library_health():
    default_root=dy_pipeline.get_config("download_dir",dy_pipeline.BASE_DIR)
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>资料库体检</title><style>{CSS}</style></head><body>
{nav_html()}<div class="container"><div class="card"><h2 style="color:#00d4ff">资料库体检</h2>
<p style="color:#aaa;margin:12px 0">全量扫描在后台分批运行。近百万文件可能需要较长时间，可取消后从上次进度继续。</p>
<label>目录 <input id="scan-root" style="width:65%;padding:10px" value="{html.escape(default_root)}"></label>
<label style="margin-left:12px"><input id="scan-mode" type="checkbox" checked> 扫描目录内媒体文件并查找未关联项</label>
<button class="btn btn-primary" style="margin-left:12px" onclick="startScan()">开始体检</button></div>
<div class="card"><h3 style="color:#00d4ff">体检记录</h3><div id="scans">加载中…</div></div><div class="card"><h3 style="color:#00d4ff">问题详情</h3><div id="scan-issues">选择一条体检记录</div><div id="issue-pagination" style="margin-top:12px"></div></div></div><script>
let selectedScanId='';let issuePage=1;
async function loadScans(){{const r=await fetch('/api/library-scans');const rows=await r.json();document.getElementById('scans').innerHTML=rows.length?rows.map(s=>`<div style="padding:12px 0;border-bottom:1px solid #0f3460"><a href="#" onclick="showScan('${{s.scan_id}}',1);return false" style="color:#00d4ff">${{escapeHtml(s.root_path)}}</a> · ${{s.status}} · 已遍历 ${{s.enumerated_files}} 项 · 已核对 ${{s.scanned_files}} 个媒体文件 · 问题 ${{s.issue_count}} · ${{escapeHtml(s.updated_at)}} ${{s.current_directory?`<br><small style="color:#999">当前目录 ${{escapeHtml(s.current_directory)}}</small>`:''}} ${{s.status==='running'?`<button class="btn btn-sm" onclick="cancelScan('${{s.scan_id}}')">取消</button>`:''}} ${{['cancelled','failed','interrupted'].includes(s.status)?`<button class="btn btn-sm" onclick="resumeScan('${{s.scan_id}}')">继续</button>`:''}}</div>`).join(''):'暂无体检任务';}}
async function startScan(){{const r=await fetch('/api/library-scans',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{root_path:document.getElementById('scan-root').value,scan_mode:document.getElementById('scan-mode').checked?'full':'known_paths'}})}});const d=await r.json();if(!r.ok)return alert(d.error);loadScans();}}
async function cancelScan(id){{await fetch(`/api/library-scans/${{id}}/cancel`,{{method:'POST'}});loadScans();}}
async function resumeScan(id){{const r=await fetch(`/api/library-scans/${{id}}/resume`,{{method:'POST'}});const d=await r.json();if(!r.ok)return alert(d.error);loadScans();}}
async function showScan(id,page=1){{
  selectedScanId=id;issuePage=page;
  const response=await fetch(`/api/library-scans/${{id}}?per_page=100&page=${{page}}`);const data=await response.json();
  if(!response.ok)return alert(data.error);
  const box=document.getElementById('scan-issues');
  const counts=data.issue_counts.map(item=>item.issue_type+' '+item.count).join(' · ')||'未发现问题';
  let rows='';
  for(const item of data.issues){{
    rows+='<div style="border-top:1px solid #0f3460;padding:10px 0"><b>'+escapeHtml(item.issue_type)+'</b> · '+escapeHtml(item.evidence)+'<br><small>'+escapeHtml(item.file_path)+'</small>';
    if(item.status==='open'){{
      if(item.issue_type==='missing_file')rows+=` <button class="btn btn-sm" onclick="resolveIssue(${{item.issue_id}}, 'enqueue_retry')">加入续传</button>`;
      if(item.author_id&&item.aweme_id)rows+=` <button class="btn btn-sm" onclick="resolveIssue(${{item.issue_id}}, 'associate')">关联到作品</button>`;
      rows+=` <button class="btn btn-sm" onclick="resolveIssue(${{item.issue_id}}, 'dismiss')">忽略</button>`;
    }}
    rows+='</div>';
  }}
  box.innerHTML='<p style="color:#aaa;margin-bottom:10px">'+escapeHtml(counts)+'</p>'+(rows||'未发现问题');
  document.getElementById('issue-pagination').innerHTML=`<button class="btn btn-sm" ${{page<=1?'disabled':''}} onclick="showScan('${{id}}',${{page-1}})">上一页</button> <span style="color:#aaa">第 ${{page}} 页</span> <button class="btn btn-sm" ${{data.issues.length<100?'disabled':''}} onclick="showScan('${{id}}',${{page+1}})">下一页</button>`;
}}
function escapeHtml(value){{return String(value||'').replace(/[&<>"']/g,char=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[char]));}}
async function resolveIssue(id,action){{if(!confirm('确认执行此操作？'))return;const r=await fetch(`/api/library-issues/${{id}}/resolve`,{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{action}})}});const d=await r.json();if(!r.ok)return alert(d.error);loadScans();showScan(selectedScanId,issuePage);}}
loadScans();setInterval(loadScans,2500);
</script></body></html>"""


def render_task_center():
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>下载任务</title><style>{CSS}</style></head><body>
{nav_html()}<div class="container"><div class="card"><h2 style="color:#00d4ff">下载任务</h2><p style="color:#aaa;margin:10px 0">查看最近任务和当前后台任务状态。任务结果保留在 SQLite 中。</p>
<div id="current-task" class="download-bar">读取任务状态…</div><a class="btn" href="/extract">新建下载任务</a></div>
<div class="card"><h3 style="color:#00d4ff">历史任务</h3><div id="task-history">正在加载…</div><div id="task-detail" style="margin-top:16px"></div></div></div><script>
async function loadTasks(){{const [s,t]=await Promise.all([fetch('/api/status').then(r=>r.json()),fetch('/api/tasks').then(r=>r.json())]);document.getElementById('current-task').innerHTML=`${{s.running?'<span class="spinner"></span>':''}} ${{s.message}} ${{s.running?'<button class="btn btn-danger" onclick="cancelCurrentTask()">取消当前任务</button>':''}} <a href="/extract" style="color:#00d4ff;margin-left:auto">查看实时日志</a>`;document.getElementById('task-history').innerHTML=t.length?`<table><thead><tr><th>类型</th><th>状态</th><th>开始</th><th>结束</th><th>摘要</th><th></th></tr></thead><tbody>${{t.map(x=>`<tr><td>${{escTask(x.task_type)}}</td><td>${{escTask(x.status)}}</td><td>${{escTask(x.started_at)}}</td><td>${{escTask(x.finished_at||'')}}</td><td>${{escTask(x.summary)}}</td><td><button class="btn btn-sm" onclick="viewTask('${{x.task_id}}')">详情</button></td></tr>`).join('')}}</tbody></table>`:'暂无任务记录';}}
async function cancelCurrentTask(){{const r=await fetch('/api/tasks/cancel',{{method:'POST'}});const d=await r.json();if(!r.ok)return alert(d.error);loadTasks();}}
function escTask(value){{return String(value||'').replace(/[&<>"']/g,char=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[char]));}}
async function viewTask(id){{
  const data=await fetch(`/api/tasks/${{id}}`).then(response=>response.json());if(data.ok===false)return alert(data.error);
  const authorRows=data.authors.map(author=>`<div style="padding:10px;border-bottom:1px solid #0f3460">${{escTask(author.nickname||author.author_id)}} · ${{escTask(author.status)}} · ${{author.completed_count}}/${{author.discovered_count}} · ${{Math.round(author.completion_rate*100)}}% · 待续传 ${{author.pending_count}}<br><span style="color:#e99">${{escTask(author.error)}}</span></div>`).join('')||'暂无作者结果';
  const pendingRows=data.pending_works.map(work=>`<label style="display:block;padding:8px;border-bottom:1px solid #0f3460"><input type="checkbox" class="retry-work" value="${{escTask(work.aweme_id)}}"> ${{escTask(work.nickname||work.author_id)}} · ${{escTask(work.aweme_id)}} · ${{escTask(work.status)}} · 尝试 ${{work.attempts}}<br><small>${{escTask(work.last_error)}}</small></label>`).join('');
  const eventRows=data.events.map(event=>`<div style="padding:6px 0;border-bottom:1px solid #0f3460"><small style="color:#999">${{escTask(event.created_at)}}</small> · ${{escTask(event.event_type)}} · ${{escTask(event.author_id)}} ${{escTask(event.aweme_id)}}<br>${{escTask(event.message)}}</div>`).join('')||'暂无任务事件';
  document.getElementById('task-detail').innerHTML=`<h3 style="color:#00d4ff">任务作者结果</h3>${{authorRows}}<h3 style="color:#00d4ff;margin-top:18px">待处理作品</h3>${{pendingRows||'没有可续传作品'}}${{pendingRows?`<button class="btn btn-primary" style="margin-top:10px" onclick="retrySelected('${{id}}')">续传所选作品</button>`:''}}<h3 style="color:#00d4ff;margin-top:18px">执行记录</h3>${{eventRows}}`;
}}
async function retrySelected(taskId){{const aweme_ids=[...document.querySelectorAll('.retry-work:checked')].map(input=>input.value);if(!aweme_ids.length)return alert('请选择作品');const response=await fetch(`/api/tasks/${{taskId}}/retry`,{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{aweme_ids}})}});const result=await response.json();if(!response.ok)return alert(result.error);alert(result.message);loadTasks();}}
loadTasks();setInterval(loadTasks,3000);
</script></body></html>"""


def render_collections():
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>收藏与筛选</title><style>{CSS}</style></head><body>
{nav_html()}<div class="container"><div class="card"><h2 style="color:#00d4ff">收藏集</h2>
<div style="display:flex;gap:8px;margin:14px 0"><input id="collection-name" placeholder="收藏集名称"><select id="collection-type"><option value="author">博主</option><option value="work">作品</option></select><button class="btn btn-primary" onclick="createCollection()">创建收藏集</button></div><div id="collection-list">加载中…</div></div>
<div class="card"><h2 style="color:#00d4ff">动态筛选夹</h2><p style="color:#aaa;margin:10px 0">保存博主特别喜欢、未分类状态，或作品类型和发布时间条件。可在创建后查看实时匹配结果。</p>
<div style="display:flex;gap:8px;flex-wrap:wrap"><input id="filter-name" placeholder="筛选夹名称"><select id="filter-type" onchange="updateFilterFields()"><option value="author">博主</option><option value="work">作品</option></select><select id="filter-field"></select><input id="filter-value" value="1" placeholder="条件值或 JSON 条件"><button class="btn btn-primary" onclick="createFilter()">保存筛选夹</button></div><p id="filter-help" style="color:#888;margin-top:8px"></p><div id="filter-list" style="margin-top:16px"></div></div></div><script>
async function loadCollections(){{const rows=await fetch('/api/collections').then(r=>r.json());document.getElementById('collection-list').innerHTML=rows.length?rows.map(x=>`<div style="padding:12px 0;border-bottom:1px solid #0f3460"><strong>${{x.name}}</strong> · ${{x.target_type==='author'?'博主':'作品'}} · ${{x.member_count}} 项 <button class="btn btn-sm" onclick="showMembers(${{x.collection_id}})">成员</button><input id="member-${{x.collection_id}}" placeholder="${{x.target_type==='author'?'author_id':'作品 ID'}}"><button class="btn btn-sm" onclick="addMember(${{x.collection_id}},'${{x.target_type}}')">加入</button><button class="btn btn-sm btn-danger" onclick="removeCollection(${{x.collection_id}})">删除集合</button></div><div id="members-${{x.collection_id}}"></div>`).join(''):'暂无收藏集';}}
async function createCollection(){{const r=await fetch('/api/collections',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{name:document.getElementById('collection-name').value,target_type:document.getElementById('collection-type').value}})}});const d=await r.json();if(!r.ok)return alert(d.error);document.getElementById('collection-name').value='';loadCollections();}}
async function addMember(id,type){{const target=document.getElementById(`member-${{id}}`).value.trim();if(!target)return;const r=await fetch(`/api/collections/${{id}}/members/${{type}}/${{encodeURIComponent(target)}}`,{{method:'POST'}});const d=await r.json();if(!r.ok)return alert(d.error);loadCollections();}}
async function showMembers(id){{const rows=await fetch(`/api/collections/${{id}}/members`).then(r=>r.json());document.getElementById(`members-${{id}}`).innerHTML=rows.map(x=>`${{x.target_id}} <button class="btn btn-sm" onclick="removeMember(${{id}},'${{x.target_type}}','${{x.target_id}}')">移除</button>`).join('<br>')||'空收藏集';}}
async function removeMember(id,type,target){{await fetch(`/api/collections/${{id}}/members/${{type}}/${{encodeURIComponent(target)}}`,{{method:'DELETE'}});showMembers(id);loadCollections();}}
async function removeCollection(id){{if(!confirm('删除收藏集？不会删除博主、作品或媒体文件。'))return;await fetch(`/api/collections/${{id}}`,{{method:'DELETE'}});loadCollections();}}
async function loadFilters(){{const rows=await fetch('/api/filters').then(r=>r.json());document.getElementById('filter-list').innerHTML=rows.map(x=>`<div style="padding:8px 0"><button class="btn btn-sm" onclick="viewFilter(${{x.filter_id}})">${{x.name}} · ${{x.target_type==='author'?'博主':'作品'}}</button></div>`).join('')||'暂无筛选夹';}}
function updateFilterFields(){{const author=document.getElementById('filter-type').value==='author';document.getElementById('filter-field').innerHTML=author?'<option value="favorite">特别喜欢</option><option value="uncategorized">未分类</option><option value="category_rating">分类与星级</option><option value="collection">所属收藏集</option>':'<option value="aweme_type">作品类型</option><option value="create_time">发布时间 Unix 秒</option><option value="collection">所属收藏集</option><option value="evaluation">评价状态</option>';const field=document.getElementById('filter-field').value;document.getElementById('filter-value').value=(field==='category_rating'?'{{"category_id":1,"min_rating":4,"max_rating":5}}':field==='evaluation'?'{{"dimension_id":1,"status":"rated"}}':'1');document.getElementById('filter-help').textContent=field==='category_rating'?'填写 JSON，例如 {{"category_id":1,"min_rating":4,"max_rating":5}}':field==='evaluation'?'填写 JSON，例如 {{"dimension_id":1,"status":"rated"}}':field==='collection'?'填写该博主或作品收藏集 ID':field==='aweme_type'?'视频填 0，图集填 68':field==='create_time'?'填写 Unix 秒，并可编辑保存条件中的比较符 =、>= 或 <=':'布尔条件填 1 表示是，0 表示否';}}
async function createFilter(){{const target=document.getElementById('filter-type').value,field=document.getElementById('filter-field').value;let value=document.getElementById('filter-value').value;if(field==='favorite'||field==='uncategorized')value=value==='1';else if(field==='category_rating'||field==='evaluation'){{try{{value=JSON.parse(value)}}catch{{return alert('请输入合法 JSON 条件')}}}}else value=Number(value);const r=await fetch('/api/filters',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{name:document.getElementById('filter-name').value,target_type:target,definition:{{match:'all',conditions:[{{field,value}}]}}}})}});const d=await r.json();if(!r.ok)return alert(d.error);loadFilters();}}
async function viewFilter(id){{const d=await fetch(`/api/filters/${{id}}/results`).then(r=>r.json());alert(`当前匹配 ${{d.items.length}} 项`);}}
document.getElementById('filter-field').addEventListener('change',updateFilterFields);updateFilterFields();loadCollections();loadFilters();
</script></body></html>"""


def render_review_settings():
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>评价维度</title><style>{CSS}
input, select, textarea {{ padding:9px; background:#0f3460; border:1px solid #1a1a2e; border-radius:6px; color:#eee; }}
</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h2 style="color:#00d4ff;margin-bottom:8px">新建评价维度</h2>
    <p style="color:#aaa;margin-bottom:16px">评价维度可用于作品或博主。停用后保留历史评价。</p>
    <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;align-items:end">
      <label>名称<br><input id="new-name" maxlength="80" style="width:100%"></label>
      <label>评价对象<br><select id="new-target"><option value="work">作品</option><option value="author">博主</option></select></label>
      <label>答案类型<br><select id="new-type"><option value="rating">1–5 星</option><option value="text">文字</option></select></label>
      <label>判断标准或说明<br><input id="new-definition" maxlength="500" style="width:100%"></label>
      <button class="btn btn-primary" onclick="createDimension()">创建</button>
    </div>
  </div>
  <div class="card"><h2 style="color:#00d4ff;margin-bottom:16px">已配置维度</h2><div id="dimensions">加载中...</div></div>
</div>
<script>
async function loadDimensions() {{
  const response = await fetch('/api/review/dimensions');
  const rows = await response.json();
  document.getElementById('dimensions').innerHTML = rows.length ? rows.map(row => `<div style="border-top:1px solid #0f3460;padding:14px 0;display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;align-items:center">
    <input id="name-${{row.dimension_id}}" value="${{esc(row.name)}}">
    <span>${{row.target_type === 'work' ? '作品' : '博主'}} · ${{row.answer_type === 'rating' ? '1–5 星' : '文字'}} · 定义 v${{row.version}}</span>
    <input id="definition-${{row.dimension_id}}" value="${{esc(row.definition)}}" placeholder="判断标准">
    <label><input id="active-${{row.dimension_id}}" type="checkbox" ${{row.is_active ? 'checked' : ''}}> 启用</label>
    <button class="btn btn-primary" onclick="updateDimension(${{row.dimension_id}}, '${{row.answer_type}}')">保存</button>
  </div>`).join('') : '<p style="color:#aaa">尚未创建评价维度</p>';
}}
function esc(value) {{ return String(value ?? '').replace(/[&<>"']/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c])); }}
async function createDimension() {{
  const payload = {{name:document.getElementById('new-name').value, target_type:document.getElementById('new-target').value,
    answer_type:document.getElementById('new-type').value, definition:document.getElementById('new-definition').value}};
  const response = await fetch('/api/review/dimensions', {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(payload)}});
  const result = await response.json();
  if (!response.ok) return alert(result.error || '创建失败');
  document.getElementById('new-name').value = '';
  document.getElementById('new-definition').value = '';
  loadDimensions();
}}
async function updateDimension(id, answerType) {{
  const payload = {{name:document.getElementById(`name-${{id}}`).value, definition:document.getElementById(`definition-${{id}}`).value,
    answer_type:answerType, is_active:document.getElementById(`active-${{id}}`).checked}};
  const response = await fetch(`/api/review/dimensions/${{id}}`, {{method:'PATCH',headers:{{'Content-Type':'application/json'}},body:JSON.stringify(payload)}});
  const result = await response.json();
  if (!response.ok) return alert(result.error || '保存失败');
  loadDimensions();
}}
loadDimensions();
</script></body></html>"""


if __name__ == "__main__":
    dy_pipeline.init_db()
    init_review_db()
    recover_interrupted_operations()
    print("=" * 50)
    print("🌐 抖音博主管理 Web 界面")
    print("   访问: http://localhost:5001")
    print("=" * 50)
    app.run(debug=False, use_reloader=False, host="127.0.0.1", port=5001)
