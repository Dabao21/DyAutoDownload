"""ks_web.py - 快手博主管理 Web 界面

基于 ks_manager.py 的 SQLite 数据库，提供 Web 管理界面。
首页及旧版博主详情，结合一期归档页面与任务接口。

启动:
  python ks_web.py
然后浏览器访问 http://127.0.0.1:5000

功能:
  - 统计面板（总博主、总作品、喜欢数）
  - 博主列表（搜索、标记/取消喜欢）
  - 博主详情（已下载作品列表）
  - 一键触发增量下载（后台执行）
"""
import os
from html import escape
from datetime import datetime
from flask import Flask, request, jsonify, redirect, url_for, render_template

from . import routes as ks_ui, tasks as ks_tasks
from .library import db, init
from .manager import (
    get_db, set_favorite, delete_author, format_size, get_config, set_config,
    clear_need_confirm, clear_last_checked, request_task_stop, DEFAULT_WORKERS,
)

app = Flask(__name__, template_folder="templates", static_folder="static")
ks_ui.register(app)

# ========== 数据查询 ==========

def get_stats():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM authors")
    total_authors = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM authors WHERE favorite = 1")
    fav_count = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works")
    total_works = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works WHERE downloaded_at >= date('now', '-7 days')")
    recent_works = c.fetchone()[0]
    c.execute("SELECT name, downloaded_count FROM authors ORDER BY downloaded_count DESC LIMIT 5")
    top_authors = c.fetchall()
    c.execute("SELECT SUM(photo_count), SUM(video_count), SUM(folder_size) FROM authors")
    size_row = c.fetchone()
    total_photos = size_row[0] or 0
    total_videos = size_row[1] or 0
    total_size = size_row[2] or 0
    conn.close()
    return {
        "total_authors": total_authors,
        "fav_count": fav_count,
        "total_works": total_works,
        "recent_works": recent_works,
        "top_authors": top_authors,
        "total_photos": total_photos,
        "total_videos": total_videos,
        "total_size": format_size(total_size),
    }


def get_authors(search="", sort="desc"):
    conn = get_db()
    c = conn.cursor()
    # 按更新时间排序: desc=最新在前(从未最后), asc=最旧在前(从未最前)
    direction = "DESC" if sort == "desc" else "ASC"
    order_sql = f"ORDER BY last_checked {direction}"
    if search:
        c.execute(f"""SELECT id, name, favorite, downloaded_count, last_checked,
                            photo_count, video_count, folder_size, tags, created_at, author_type
                     FROM authors WHERE id LIKE ? OR name LIKE ?
                     {order_sql}""",
                  (f"%{search}%", f"%{search}%"))
    else:
        c.execute(f"""SELECT id, name, favorite, downloaded_count, last_checked,
                            photo_count, video_count, folder_size, tags, created_at, author_type
                     FROM authors {order_sql}""")
    rows = c.fetchall()
    conn.close()
    return rows


def get_author_detail(author_id):
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT id, name, favorite, first_seen, last_checked, downloaded_count, tags, author_type FROM authors WHERE id = ?", (author_id,))
    author = c.fetchone()
    if not author:
        conn.close()
        return None, None
    c.execute("""SELECT work_id, work_type, downloaded_at, file_path
                 FROM works WHERE author_id = ?
                 ORDER BY downloaded_at DESC""", (author_id,))
    works = c.fetchall()
    conn.close()
    return author, works


# ========== 配置管理 ==========

def get_tags_config():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT name, color FROM tags_config ORDER BY id")
    rows = c.fetchall()
    conn.close()
    return rows


def get_types_config():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT name, color FROM types_config ORDER BY id")
    rows = c.fetchall()
    conn.close()
    return rows


def add_tag_config(name, color="#f39c12"):
    conn = get_db()
    c = conn.cursor()
    from datetime import datetime
    c.execute("INSERT OR IGNORE INTO tags_config (name, color, created_at) VALUES (?, ?, ?)",
              (name, color, datetime.now().isoformat()))
    conn.commit()
    conn.close()


def add_type_config(name, color="#27ae60"):
    conn = get_db()
    c = conn.cursor()
    from datetime import datetime
    c.execute("INSERT OR IGNORE INTO types_config (name, color, created_at) VALUES (?, ?, ?)",
              (name, color, datetime.now().isoformat()))
    conn.commit()
    conn.close()


def delete_tag_config(name):
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM tags_config WHERE name = ?", (name,))
    conn.commit()
    conn.close()


def delete_type_config(name):
    conn = get_db()
    c = conn.cursor()
    c.execute("DELETE FROM types_config WHERE name = ?", (name,))
    conn.commit()
    conn.close()


def update_author_tags(author_id, tags_str):
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET tags = ? WHERE id = ?", (tags_str, author_id))
    conn.commit()
    conn.close()


def update_author_type(author_id, type_str):
    conn = get_db()
    c = conn.cursor()
    c.execute("UPDATE authors SET author_type = ? WHERE id = ?", (type_str, author_id))
    conn.commit()
    conn.close()


# ========== 后台下载 ==========

# ========== Flask 路由 ==========

@app.route("/")
def index():
    stats = get_stats()
    return render_index(stats)


@app.route("/authors")
def authors_page():
    return redirect(url_for("ks_authors", **request.args))


@app.route("/authors/<author_id>")
def author_detail_page(author_id):
    author, works = get_author_detail(author_id)
    if not author:
        return "博主不存在", 404
    tags_cfg = get_tags_config()
    types_cfg = get_types_config()
    return render_author_detail(author, works, tags_cfg, types_cfg)


@app.route("/settings")
def settings_redirect():
    return redirect(url_for("ks_settings"))


@app.route("/legacy/settings")
def settings_page():
    tags = get_tags_config()
    types = get_types_config()
    config = {
        "liked_update_days": get_config("liked_update_days", "7"),
        "works_confirm_threshold": get_config("works_confirm_threshold", "400"),
        "delay_page_min": get_config("delay_page_min", "5"),
        "delay_page_max": get_config("delay_page_max", "10"),
        "delay_author_min": get_config("delay_author_min", "8"),
        "delay_author_max": get_config("delay_author_max", "15"),
        "delay_liked_min": get_config("delay_liked_min", "3"),
        "delay_liked_max": get_config("delay_liked_max", "6"),
    }
    return render_settings(tags, types, config)


@app.route("/api/favorite/<author_id>", methods=["POST"])
def api_favorite(author_id):
    set_favorite(author_id, True)
    return jsonify({"ok": True})


@app.route("/api/unfavorite/<author_id>", methods=["POST"])
def api_unfavorite(author_id):
    set_favorite(author_id, False)
    return jsonify({"ok": True})


@app.route("/api/authors/<author_id>", methods=["DELETE"])
def api_delete_author(author_id):
    if ks_tasks.LOCK.locked():
        raise ValueError("请等当前任务结束")
    with db() as conn:
        for table in ("ks_alias", "ks_identity", "ks_archive", "ks_author_category", "ks_author_collection", "ks_author_rating", "ks_manual"):
            conn.execute(f"DELETE FROM {table} WHERE author_id=?", (author_id,))
        conn.execute("UPDATE ks_unavailable SET author_id=NULL WHERE author_id=?", (author_id,))
        conn.execute("DELETE FROM ks_media WHERE work_id IN (SELECT work_id FROM works WHERE author_id=?)", (author_id,))
    return jsonify(ok=delete_author(author_id))


@app.route("/api/authors/<author_id>/clear-checked", methods=["POST"])
def api_clear_last_checked(author_id):
    if ks_tasks.LOCK.locked():
        raise ValueError("请等当前任务结束")
    clear_last_checked(author_id)
    with db() as conn:
        conn.execute("UPDATE ks_identity SET baseline=NULL WHERE author_id=?", (author_id,))
    return jsonify({"ok": True})


@app.post("/api/incremental")
def api_incremental():
    data = request.get_json(silent=True) or {}
    params = {"port": ks_ui.config_int(data, "cdp_port", 9222, 0, 65535)}
    if data.get("ids"):
        entries = [{"id": ks_ui.parse_id(value)} for value in data["ids"]]
        kind = "recall"
    else:
        entries = ks_ui.tracking_batch(data)
        kind = "tracking"
        params["tracking_scope"] = "selected" if data.get("selected") else data["scope"]
    if not entries:
        return jsonify(ok=True, message="所选范围内没有到期博主")
    return ks_ui.job_link(ks_tasks.launch(kind, {**params, "entries": entries}))


@app.get("/api/status")
@app.get("/api/extract/status")
def api_status():
    return jsonify(ks_tasks.status())


@app.post("/api/scan")
def api_scan():
    return jsonify(ok=True, message="请在召回页面读取并选择目录", url=url_for("ks_recall"))


@app.get("/extract")
def extract_page():
    return redirect(url_for("ks_recall"))


@app.post("/api/extract")
def api_extract():
    data = request.get_json() or {}
    my_id = ks_ui.parse_id(data.get("my_id", ""))
    start = ks_ui.config_int(data, "start", 1, 1, 1000000)
    end = ks_ui.config_int(data, "end", 5, start, 1000000)
    params = {"my_id": my_id, "start": start, "end": end, "first_n": bool(data.get("smart_filter")),
              "download": bool(data.get("auto_download")), "favorite": bool(data.get("auto_favorite")),
              "port": ks_ui.config_int(data, "cdp_port", 9222, 0, 65535),
              "workers": ks_ui.config_int(data, "workers", 4, 1, 16)}
    set_config("my_profile_id", my_id)
    return ks_ui.job_link(ks_tasks.launch("likes", params))


@app.post("/api/extract/stop")
def api_extract_stop():
    request_task_stop()
    return jsonify(ok=True, message="已发送停止信号")


@app.get("/pending")
def pending_page():
    with db() as conn:
        rows = conn.execute("""SELECT x.* FROM ks_task_author x
            JOIN authors a ON a.id=x.author_id WHERE x.state='approval' AND a.need_confirm=1
            AND x.task_id=(SELECT MAX(y.task_id) FROM ks_task_author y
                           WHERE y.author_id=x.author_id AND y.state='approval')
            ORDER BY x.task_id DESC""").fetchall()
        old = conn.execute("""SELECT * FROM authors a WHERE need_confirm=1
            AND NOT EXISTS(SELECT 1 FROM ks_task_author x WHERE x.author_id=a.id AND x.state='approval')""").fetchall()
    return render_template("ks_pending.html", rows=rows, old=old)


@app.post("/api/pending/<author_id>/download")
def api_pending_download(author_id):
    data = request.get_json() or {}
    value = ks_ui.parse_id(author_id)
    with db() as conn:
        anchor, _, _, _ = ks_ui.identities(conn, value)
        row = conn.execute("""SELECT * FROM ks_task_author WHERE author_id=? AND state='approval'
                            ORDER BY task_id DESC LIMIT 1""", (anchor,)).fetchone()
    entry = {"id": value, "anchor": anchor, "approved": True}
    if row:
        entry.update(approval_task=row["task_id"], source_id=row["input_id"])
    return ks_ui.job_link(ks_tasks.launch("recall", {"entries": [entry],
                 "since": None if row else ks_ui.since_param(data),
                 "port": ks_ui.config_int(data, "port", 9222, 0, 65535), "workers": 4}))


@app.post("/api/pending/<author_id>/ignore")
def api_pending_ignore(author_id):
    clear_need_confirm(author_id)
    return jsonify(ok=True)


@app.post("/api/pending/approve")
def api_pending_approve_batch():
    data = request.get_json() or {}
    selected = data.get("ids") or []
    if not isinstance(selected, list) or not selected:
        raise ValueError("请先勾选要批准的博主")
    entries = []
    with db() as conn:
        for value in {ks_ui.parse_id(item) for item in selected}:
            anchor, _, _, _ = ks_ui.identities(conn, value)
            row = conn.execute("""SELECT * FROM ks_task_author WHERE author_id=? AND state='approval'
                                ORDER BY task_id DESC LIMIT 1""", (anchor,)).fetchone()
            if row:
                entries.append({"id": row["input_id"], "anchor": anchor, "approved": True,
                                "approval_task": row["task_id"], "source_id": row["input_id"]})
    if not entries:
        raise ValueError("所选博主已不在待确认队列")
    params = {"entries": entries, "since": None, "port": ks_ui.config_int(data, "port", 9222, 0, 65535),
              "workers": 4, "preview": False, "warmup": False}
    return ks_ui.job_link(ks_tasks.launch("recall", params))


@app.post("/api/pending/<author_id>/exclude")
def api_pending_exclude(author_id):
    value = ks_ui.parse_id(author_id)
    with db() as conn:
        anchor, _, _, _ = ks_ui.identities(conn, value)
        conn.execute("INSERT OR IGNORE INTO ks_excluded(id) VALUES (?)", (anchor,))
        task_ids = {row[0] for row in conn.execute(
            "SELECT task_id FROM ks_task_author WHERE author_id=? AND state='approval'", (anchor,))}
        conn.execute("""UPDATE ks_task_author SET state='ignored',message='已加入喜欢列表排除名单'
                     WHERE author_id=? AND state='approval'""", (anchor,))
        conn.execute("UPDATE authors SET need_confirm=0 WHERE id=?", (anchor,))
        for task_id in task_ids:
            ks_tasks.reconcile(conn, {task_id})
    return jsonify(ok=True, message="已加入喜欢列表排除名单，并移出待确认队列")


# ========== 标签/类型管理 API ==========

@app.route("/api/settings", methods=["POST"])
def api_save_settings():
    data = request.get_json() or {}
    if "liked_update_days" in data:
        try:
            days = int(data["liked_update_days"])
            if days < 1 or days > 365:
                return jsonify({"ok": False, "error": "天数需在 1-365 之间"})
            set_config("liked_update_days", str(days))
            return jsonify({"ok": True, "message": f"已保存: {days} 天"})
        except (ValueError, TypeError):
            return jsonify({"ok": False, "error": "天数必须是整数"})
    if "works_confirm_threshold" in data:
        try:
            threshold = int(data["works_confirm_threshold"])
            if threshold < 1:
                return jsonify({"ok": False, "error": "阈值必须 ≥ 1"})
            set_config("works_confirm_threshold", str(threshold))
            return jsonify({"ok": True, "message": f"已保存: {threshold}"})
        except (ValueError, TypeError):
            return jsonify({"ok": False, "error": "阈值必须是整数"})
    # 延迟参数（通用处理）
    delay_keys = ["delay_page_min", "delay_page_max", "delay_author_min",
                  "delay_author_max", "delay_liked_min", "delay_liked_max"]
    for key in delay_keys:
        if key in data:
            try:
                val = int(data[key])
                if val < 1:
                    return jsonify({"ok": False, "error": f"{key} 必须 ≥ 1"})
                set_config(key, str(val))
            except (ValueError, TypeError):
                return jsonify({"ok": False, "error": f"{key} 必须是整数"})
    return jsonify({"ok": True, "message": "配置已保存"})


@app.route("/api/tags", methods=["GET"])
def api_get_tags():
    tags = get_tags_config()
    return jsonify([{"name": t["name"], "color": t["color"]} for t in tags])

@app.route("/api/tags", methods=["POST"])
def api_add_tag():
    data = request.get_json() or {}
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "标签名不能为空"})
    add_tag_config(name, data.get("color", "#f39c12"))
    return jsonify({"ok": True})

@app.route("/api/tags/<name>", methods=["DELETE"])
def api_delete_tag(name):
    delete_tag_config(name)
    return jsonify({"ok": True})

@app.route("/api/types", methods=["GET"])
def api_get_types():
    types = get_types_config()
    return jsonify([{"name": t["name"], "color": t["color"]} for t in types])

@app.route("/api/types", methods=["POST"])
def api_add_type():
    data = request.get_json() or {}
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"ok": False, "error": "类型名不能为空"})
    add_type_config(name, data.get("color", "#27ae60"))
    return jsonify({"ok": True})

@app.route("/api/types/<name>", methods=["DELETE"])
def api_delete_type(name):
    delete_type_config(name)
    return jsonify({"ok": True})

@app.route("/api/authors/<author_id>/tags", methods=["POST"])
def api_update_author_tags(author_id):
    data = request.get_json() or {}
    update_author_tags(author_id, data.get("tags", ""))
    return jsonify({"ok": True})

@app.route("/api/authors/<author_id>/type", methods=["POST"])
def api_update_author_type(author_id):
    data = request.get_json() or {}
    update_author_type(author_id, data.get("type", ""))
    return jsonify({"ok": True})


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
.btn-fav { background: #f39c12; color: white; }
.btn-fav:hover { background: #d68910; }
.btn-sm { padding: 4px 10px; font-size: 12px; }
.btn:disabled { opacity: 0.5; cursor: not-allowed; }
.search-box { display: flex; gap: 12px; margin-bottom: 24px; }
.search-box input { flex: 1; padding: 10px 16px; background: #0f3460; border: 1px solid #1a1a2e; border-radius: 6px; color: #e0e0e0; font-size: 14px; }
.fav-star { color: #f39c12; }
.download-bar { background: #0f3460; border-radius: 8px; padding: 16px; margin-bottom: 24px; display: flex; align-items: center; gap: 16px; }
.download-bar .status { flex: 1; }
.download-bar .status .msg { font-size: 16px; }
.download-bar .status .time { font-size: 12px; color: #888; }
.spinner { display: inline-block; width: 20px; height: 20px; border: 3px solid #0f3460; border-top: 3px solid #00d4ff; border-radius: 50%; animation: spin 1s linear infinite; }
@keyframes spin { 100% { transform: rotate(360deg); } }
.badge { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
.badge-video { background: #8e44ad; color: white; }
.badge-image { background: #27ae60; color: white; }
.badge-fav { background: #f39c12; color: white; }
.badge-tag { background: #f39c12; color: white; margin-right: 4px; display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
.badge-type { background: #27ae60; color: white; display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 12px; }
input[type="number"] { width: 80px; padding: 6px; background: #0f3460; border: 1px solid #1a1a2e; border-radius: 4px; color: #e0e0e0; }
.top-list { list-style: none; }
.top-list li { padding: 8px 0; display: flex; justify-content: space-between; border-bottom: 1px solid #0f3460; }
.top-list .name { color: #00d4ff; }
.top-list .count { color: #f39c12; font-weight: bold; }
"""


def render_index(stats):
    top_html = ""
    for name, count in stats["top_authors"]:
        display_name = escape(name or "(未知)")
        top_html += f'<li><span class="name">{display_name}</span><span class="count">{count} 个</span></li>'

    download_status = ks_tasks.status()
    status_msg = escape(download_status["message"])
    spinner = '<div class="spinner"></div>' if download_status["running"] else ''

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>快手博主管理</title>
<style>{CSS}</style></head><body>
<div class="nav">
  <span class="logo">快手博主管理</span>
  <a href="/">统计面板</a>
  <a href="/authors">博主列表</a>
  <a href="/extract">提取博主</a>
  <a href="/pending">待确认</a>
  <a href="/tasks">任务</a>
  <a href="/identity">ID 管理</a>
  <a href="/settings">系统配置</a>
</div>
<div class="container">
  <div class="download-bar">
    {spinner}
    <div class="status">
      <div class="msg">{status_msg}</div>
      {f'<a href="/tasks/{download_status["task_id"]}">查看任务</a>' if download_status["task_id"] else ''}
    </div>
    <a class="btn btn-primary" href="/library?tracking=track">设置追更批次</a>
    <button class="btn btn-fav" id="btn-scan" onclick="startScan()">召回旧目录</button>
  </div>

  <div class="stats-grid">
    <div class="stat-card"><div class="num">{stats['total_authors']}</div><div class="label">总博主数</div></div>
    <div class="stat-card"><div class="num">{stats['fav_count']}</div><div class="label">特别喜欢</div></div>
    <div class="stat-card"><div class="num">{stats['total_photos']}</div><div class="label">总图片</div></div>
    <div class="stat-card"><div class="num">{stats['total_videos']}</div><div class="label">总视频</div></div>
    <div class="stat-card"><div class="num">{stats['total_size']}</div><div class="label">总大小</div></div>
    <div class="stat-card"><div class="num">{stats['recent_works']}</div><div class="label">近7天下载</div></div>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">下载量TOP5</h3>
    {'<ul class="top-list">' + top_html + '</ul>' if top_html else '<p style="color:#888;">暂无数据</p>'}
  </div>
</div>
<script>
function startScan() {{
  fetch('/api/scan', {{method: 'POST'}})
  .then(r => r.json())
  .then(data => {{
    if (data.url) {{
      location.assign(data.url);
    }} else if (data.ok) {{
      alert(data.message);
      pollStatus();
    }} else {{
      alert('错误: ' + data.error);
    }}
  }});
}}

function pollStatus() {{
  fetch('/api/status').then(r => r.json()).then(data => {{
    document.querySelector('.download-bar .msg').textContent = data.message;
    if (data.running) {{
      setTimeout(pollStatus, 2000);
    }} else {{
      setTimeout(() => location.reload(), 1500);
    }}
  }});
}}

{('pollStatus();' if download_status['running'] else '')}
</script>
</body></html>"""


def render_author_detail(author, works, tags_cfg, types_cfg):
    a = author
    fav_badge = '<span class="badge badge-fav">喜欢</span>' if a["favorite"] else ''
    name = a["name"] or "(未知)"
    first = a["first_seen"][:19] if a["first_seen"] else ""
    last = a["last_checked"][:19] if a["last_checked"] else "从未"

    # 当前标签和类型
    current_tags = set(t.strip() for t in (a["tags"] or "").split(",") if t.strip()) if a["tags"] else set()
    current_type = a["author_type"] or ""

    # 标签选择
    tags_edit = ""
    for t in tags_cfg:
        active = t["name"] in current_tags
        tags_edit += f'<span class="badge badge-tag tag-toggle" data-name="{t["name"]}" onclick="toggleTag(this)" style="cursor:pointer;opacity:{1 if active else 0.4};">{t["name"]}</span> '

    # 类型选择
    types_edit = f'<span class="badge badge-type type-toggle" data-name="" onclick="selectType(this)" style="cursor:pointer;opacity:{1 if not current_type else 0.4};">无</span> '
    for t in types_cfg:
        active = t["name"] == current_type
        types_edit += f'<span class="badge badge-type type-toggle" data-name="{t["name"]}" onclick="selectType(this)" style="cursor:pointer;opacity:{1 if active else 0.4};">{t["name"]}</span> '

    works_html = ""
    for w in works:
        wt = w["work_type"] or "unknown"
        badge = f'<span class="badge badge-{wt}">{wt}</span>'
        dl_time = w["downloaded_at"][:19] if w["downloaded_at"] else ""
        fname = os.path.basename(w["file_path"] or "")
        works_html += f"<tr><td>{w['work_id'][:20]}...</td><td>{badge}</td><td>{dl_time}</td><td style='font-size:12px;color:#888;'>{fname}</td></tr>"

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>{name} - 博主详情</title>
<style>{CSS}</style></head><body>
<div class="nav">
  <span class="logo">快手博主管理</span>
  <a href="/">统计面板</a>
  <a href="/authors">博主列表</a>
  <a href="/extract">提取博主</a>
  <a href="/pending">待确认</a>
  <a href="/tasks">任务</a>
  <a href="/identity">ID 管理</a>
  <a href="/settings">系统配置</a>
</div>
<div class="container">
  <div class="card">
    <h3 style="color:#00d4ff;margin-bottom:16px;">{name} {fav_badge}</h3>
    <div style="display:grid;grid-template-columns:repeat(2,1fr);gap:16px;">
      <div><strong>ID:</strong> {a['id']}</div>
      <div><strong>已下载:</strong> {a['downloaded_count']} 个作品</div>
      <div><strong>首次记录:</strong> {first}</div>
      <div><strong>最后检查:</strong> {last}</div>
    </div>
  </div>
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">标签和类型</h3>
    <div style="margin-bottom:16px;">
      <strong>标签:</strong><br>{tags_edit if tags_edit else '<span style="color:#888;">先在系统配置添加标签</span>'}
    </div>
    <div>
      <strong>类型:</strong><br>{types_edit if types_edit else '<span style="color:#888;">先在系统配置添加类型</span>'}
    </div>
  </div>
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">已下载作品 ({len(works)}个)</h3>
    <table>
      <thead><tr><th>作品ID</th><th>类型</th><th>下载时间</th><th>文件名</th></tr></thead>
      <tbody>{works_html if works_html else '<tr><td colspan="4" style="text-align:center;color:#888;padding:32px;">暂无下载记录</td></tr>'}</tbody>
    </table>
  </div>
  <div class="card" style="border:1px solid #e74c3c;">
    <h3 style="color:#e74c3c;margin-bottom:16px;">危险操作</h3>
    <p style="color:#888;margin-bottom:12px;">删除博主记录（仅删数据库记录，不删本地文件）</p>
    <button class="btn btn-danger" onclick="deleteAuthor()">🗑️ 删除博主</button>
  </div>
</div>
<script>
function toggleTag(el) {{
  if (el.style.opacity === '1') {{
    el.style.opacity = '0.4';
  }} else {{
    el.style.opacity = '1';
  }}
  const tags = Array.from(document.querySelectorAll('.tag-toggle')).filter(e => e.style.opacity === '1').map(e => e.dataset.name);
  fetch('/api/authors/{a['id']}/tags', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{tags: tags.join(',')}})
  }});
}}

function selectType(el) {{
  document.querySelectorAll('.type-toggle').forEach(e => e.style.opacity = '0.4');
  el.style.opacity = '1';
  fetch('/api/authors/{a['id']}/type', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{type: el.dataset.name}})
  }});
}}
function deleteAuthor() {{
  if (!confirm('确认删除博主 {a['id']}？\\n仅删除数据库记录，不删本地文件。')) return;
  fetch('/api/authors/{a['id']}', {{method: 'DELETE'}})
    .then(r => r.json())
    .then(d => {{ if (d.ok) {{ alert('已删除'); location.href = '/authors'; }} else {{ alert('删除失败'); }} }});
}}
</script>
</body></html>"""


def render_settings(tags, types, config):
    # 标签列表
    tags_html = ""
    for t in tags:
        tags_html += f"""<div class="config-item">
          <span class="badge" style="background:{t['color']};">{t['name']}</span>
          <button class="btn btn-danger btn-sm" onclick="delTag('{t['name']}')">删除</button>
        </div>"""

    # 类型列表
    types_html = ""
    for t in types:
        types_html += f"""<div class="config-item">
          <span class="badge" style="background:{t['color']};">{t['name']}</span>
          <button class="btn btn-danger btn-sm" onclick="delType('{t['name']}')">删除</button>
        </div>"""

    liked_days = config.get("liked_update_days", "7")
    confirm_threshold = config.get("works_confirm_threshold", "400")

    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>系统配置</title>
<style>{CSS}
.config-item {{ display: flex; align-items: center; gap: 12px; padding: 8px 0; border-bottom: 1px solid #0f3460; }}
.btn-sm {{ padding: 4px 10px; font-size: 12px; }}
.color-picker {{ width: 40px; height: 32px; border: none; border-radius: 4px; background: transparent; cursor: pointer; }}
.add-form {{ display: flex; gap: 8px; margin-bottom: 16px; align-items: center; }}
.add-form input[type="text"] {{ flex: 1; padding: 8px; background: #0f3460; border: 1px solid #1a1a2e; border-radius: 4px; color: #e0e0e0; }}
</style></head><body>
<div class="nav">
  <span class="logo">快手博主管理</span>
  <a href="/">统计面板</a>
  <a href="/authors">博主列表</a>
  <a href="/extract">提取博主</a>
  <a href="/pending">待确认</a>
  <a href="/tasks">任务</a>
  <a href="/identity">ID 管理</a>
  <a href="/settings">系统配置</a>
</div>
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">标签管理</h3>
    <div class="add-form">
      <input type="text" id="tag-name" placeholder="新标签名...">
      <input type="color" id="tag-color" value="#f39c12" class="color-picker">
      <button class="btn btn-primary" onclick="addTag()">添加标签</button>
    </div>
    <div id="tags-list">{tags_html if tags_html else '<p style="color:#888;">暂无标签</p>'}</div>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">类型管理</h3>
    <div class="add-form">
      <input type="text" id="type-name" placeholder="新类型名...">
      <input type="color" id="type-color" value="#27ae60" class="color-picker">
      <button class="btn btn-primary" onclick="addType()">添加类型</button>
    </div>
    <div id="types-list">{types_html if types_html else '<p style="color:#888;">暂无类型</p>'}</div>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">智能提取配置</h3>
    <div class="add-form">
      <label style="min-width:220px;">博主更新间隔天数 (P)：</label>
      <input type="number" id="liked_update_days" value="{liked_days}" min="1" max="365"
             style="width:100px;padding:8px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <span style="color:#888;font-size:13px;">超过P天未检查的博主会被重新提取</span>
      <button class="btn btn-primary" onclick="saveConfig()">保存</button>
    </div>
    <p style="color:#888;font-size:13px;line-height:1.6;">
      • 启用 <code style="background:#0f3460;padding:2px 6px;border-radius:3px;">--smart-filter</code> 后，<code style="background:#0f3460;padding:2px 6px;border-radius:3px;">liked</code> 命令只提取数据库中不存在或超过P天未更新的博主<br>
      • 命令示例：<code style="background:#0f3460;padding:2px 6px;border-radius:3px;">python ks_manager.py liked --my-id 你的ID --range 1-30 --cdp-port 9222 --smart-filter</code>
    </p>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">作品数量阈值</h3>
    <div class="add-form">
      <label style="min-width:220px;">待确认阈值 (T)：</label>
      <input type="number" id="works_confirm_threshold" value="{confirm_threshold}" min="1"
             style="width:100px;padding:8px;background:#0f3460;border:1px solid #1a1a2e;border-radius:4px;color:#e0e0e0;">
      <span style="color:#888;font-size:13px;">作品数 &gt; T 的博主不自动下载，标记为待确认</span>
      <button class="btn btn-primary" onclick="saveThreshold()">保存</button>
    </div>
    <p style="color:#888;font-size:13px;line-height:1.6;">
      • 增量下载时，博主作品数超过此阈值会跳过，进入<a href="/pending" style="color:#00d4ff;">待确认博主</a>列表<br>
      • 你可以在待确认页面选择"下载"或"忽略"
    </p>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">防风控延迟配置（秒）</h3>
    <p style="color:#888;font-size:13px;margin-bottom:16px;">调整提取速度探索风控边界。值越大越慢但越不容易风控。</p>
    <table style="margin-bottom:16px;">
      <thead><tr><th>场景</th><th>最小(秒)</th><th>最大(秒)</th></tr></thead>
      <tbody>
        <tr><td>作品翻页延迟</td>
          <td><input type="number" id="delay_page_min" value="{config.get('delay_page_min', '5')}" min="1" style="width:80px;"></td>
          <td><input type="number" id="delay_page_max" value="{config.get('delay_page_max', '10')}" min="1" style="width:80px;"></td>
        </tr>
        <tr><td>博主间延迟</td>
          <td><input type="number" id="delay_author_min" value="{config.get('delay_author_min', '8')}" min="1" style="width:80px;"></td>
          <td><input type="number" id="delay_author_max" value="{config.get('delay_author_max', '15')}" min="1" style="width:80px;"></td>
        </tr>
        <tr><td>喜欢列表翻页延迟</td>
          <td><input type="number" id="delay_liked_min" value="{config.get('delay_liked_min', '3')}" min="1" style="width:80px;"></td>
          <td><input type="number" id="delay_liked_max" value="{config.get('delay_liked_max', '6')}" min="1" style="width:80px;"></td>
        </tr>
      </tbody>
    </table>
    <button class="btn btn-primary" onclick="saveDelay()">保存延迟配置</button>
    <p style="color:#888;font-size:13px;line-height:1.6;margin-top:12px;">
      • <strong>作品翻页</strong>：每个博主作品列表翻页时的等待<br>
      • <strong>博主间</strong>：提取完一个博主后等多久再提取下一个<br>
      • <strong>喜欢列表翻页</strong>：从喜欢列表提取博主ID时的翻页等待<br>
      • 建议风控后调大值，没风控可以逐步调小探索边界
    </p>
  </div>

  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">关于</h3>
    <p style="color:#888;line-height:1.8;">
      • 标签：可给博主打多个标签（如"颜值,游戏,直播"）<br>
      • 类型：每个博主一个类型（如"颜值博主"）<br>
      • 在博主详情页可编辑标签和类型<br>
      • 后续可扩展更多配置项
    </p>
  </div>
</div>
<script>
function addTag() {{
  const name = document.getElementById('tag-name').value.trim();
  const color = document.getElementById('tag-color').value;
  if (!name) return alert('标签名不能为空');
  fetch('/api/tags', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{name, color}})
  }}).then(r => r.json()).then(data => {{ if (data.ok) location.reload(); }});
}}

function delTag(name) {{
  if (!confirm('删除标签「' + name + '」？')) return;
  fetch('/api/tags/' + encodeURIComponent(name), {{method: 'DELETE'}})
    .then(r => r.json()).then(data => {{ if (data.ok) location.reload(); }});
}}

function addType() {{
  const name = document.getElementById('type-name').value.trim();
  const color = document.getElementById('type-color').value;
  if (!name) return alert('类型名不能为空');
  fetch('/api/types', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{name, color}})
  }}).then(r => r.json()).then(data => {{ if (data.ok) location.reload(); }});
}}

function delType(name) {{
  if (!confirm('删除类型「' + name + '」？')) return;
  fetch('/api/types/' + encodeURIComponent(name), {{method: 'DELETE'}})
    .then(r => r.json()).then(data => {{ if (data.ok) location.reload(); }});
}}

function saveConfig() {{
  const days = parseInt(document.getElementById('liked_update_days').value);
  if (!days || days < 1) return alert('请输入有效的天数(≥1)');
  fetch('/api/settings', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{liked_update_days: days}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert('✅ 已保存：博主更新间隔 ' + days + ' 天');
    else alert('❌ 保存失败：' + (data.error || '未知错误'));
  }});
}}

function saveThreshold() {{
  const t = parseInt(document.getElementById('works_confirm_threshold').value);
  if (!t || t < 1) return alert('请输入有效的阈值(≥1)');
  fetch('/api/settings', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{works_confirm_threshold: t}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert('✅ 已保存：待确认阈值 ' + t);
    else alert('❌ 保存失败：' + (data.error || '未知错误'));
  }});
}}
function saveDelay() {{
  const cfg = {{
    delay_page_min: parseInt(document.getElementById('delay_page_min').value),
    delay_page_max: parseInt(document.getElementById('delay_page_max').value),
    delay_author_min: parseInt(document.getElementById('delay_author_min').value),
    delay_author_max: parseInt(document.getElementById('delay_author_max').value),
    delay_liked_min: parseInt(document.getElementById('delay_liked_min').value),
    delay_liked_max: parseInt(document.getElementById('delay_liked_max').value),
  }};
  for (const [k, v] of Object.entries(cfg)) {{
    if (!v || v < 1) return alert(k + ' 必须填≥1的数字');
  }}
  fetch('/api/settings', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify(cfg)
  }}).then(r => r.json()).then(data => {{
    if (data.ok) alert('✅ 延迟配置已保存');
    else alert('❌ 保存失败：' + (data.error || '未知错误'));
  }});
}}
</script>
</body></html>"""


def main():
    init(recover=True)
    port = int(os.getenv("KS_WEB_PORT", "5000"))
    print(f"快手博主管理 Web 界面 http://127.0.0.1:{port}")
    app.run(debug=False, use_reloader=False, host="127.0.0.1", port=port)
