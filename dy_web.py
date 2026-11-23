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
import re
import sys
import threading
from datetime import datetime
from flask import Flask, request, jsonify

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


def fmt_ts(ts):
    """Unix 秒时间戳 → 可读时间字符串"""
    if not ts:
        return "从未"
    try:
        return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M")
    except Exception:
        return str(ts)


# ========== 数据查询 ==========

def get_stats():
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM authors")
    total_authors = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works")
    total_works = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM works WHERE downloaded_at >= date('now', '-7 days')")
    recent_works = c.fetchone()[0]
    c.execute("SELECT nickname, downloaded_count FROM authors ORDER BY downloaded_count DESC LIMIT 5")
    top_authors = c.fetchall()
    conn.close()
    return {
        "total_authors": total_authors,
        "total_works": total_works,
        "recent_works": recent_works,
        "top_authors": top_authors,
    }


def get_authors(search="", page=1, per_page=500):
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    where = ""
    params = []
    if search:
        where = "WHERE author_id LIKE ? OR nickname LIKE ?"
        params = [f"%{search}%", f"%{search}%"]
    # 总数
    c.execute(f"SELECT COUNT(1) FROM authors {where}", params)
    total = c.fetchone()[0]
    # 分页查询
    offset = (page - 1) * per_page
    c.execute(f"""SELECT author_id, nickname, sec_uid, aweme_count,
                        last_checked, photo_count, video_count, first_seen
                 FROM authors {where}
                 ORDER BY (photo_count + video_count) DESC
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
                 FROM authors WHERE author_id = ?""", (author_id,))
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
    c.execute("SELECT author_id FROM authors")
    rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]


def get_duplicate_authors():
    """找出名字相同但 id 不同的博主（疑似重复）"""
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("""SELECT nickname, COUNT(*) AS cnt, GROUP_CONCAT(author_id, ',') AS ids
                 FROM authors
                 WHERE nickname IS NOT NULL AND nickname != ''
                 GROUP BY nickname
                 HAVING cnt > 1
                 ORDER BY cnt DESC""")
    rows = c.fetchall()
    conn.close()
    return rows


def delete_author(author_id):
    conn = dy_pipeline.get_db()
    c = conn.cursor()
    c.execute("DELETE FROM works WHERE author_id = ?", (author_id,))
    c.execute("DELETE FROM authors WHERE author_id = ?", (author_id,))
    conn.commit()
    conn.close()


# ========== 后台任务 ==========

def run_auto_background(kwargs):
    global download_status
    download_status["running"] = True
    download_status["message"] = kwargs.pop("_msg", "正在执行...")
    download_status["start_time"] = datetime.now().isoformat()
    download_status["author_count"] = kwargs.pop("_count", 0)
    download_status["log"] = ""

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
        ok = dy_pipeline.run_auto(**kwargs)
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
    authors, total = get_authors(search, page, 500)
    return render_authors(authors, search, page, total, 500)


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
    return render_pending(dy_pipeline.get_pending_authors(), threshold)


@app.route("/extract")
def extract_page():
    return render_extract()


@app.route("/settings")
def settings_page():
    skip_days = dy_pipeline.get_config("skip_downloaded_days", "3")
    threshold = dy_pipeline.get_config("works_confirm_threshold", "500")
    return render_settings(skip_days, threshold)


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


@app.route("/api/status")
def api_status():
    return jsonify(download_status)


@app.route("/api/settings", methods=["POST"])
def api_settings():
    data = request.get_json() or {}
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
               "_msg": f"正在下载 {author_id}...", "_count": 1},),
        daemon=True,
    )
    thread.start()
    return jsonify({"ok": True, "message": f"开始下载 {author_id}"})


@app.route("/api/pending/<author_id>/ignore", methods=["POST"])
def api_pending_ignore(author_id):
    dy_pipeline.clear_need_confirm(author_id)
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
"""


def nav_html():
    return """
<div class="nav">
  <span class="logo">抖音博主管理</span>
  <a href="/">统计面板</a>
  <a href="/authors">博主列表</a>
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


def render_authors(authors, search, page, total, per_page=500):
    rows_html = ""
    for r in authors:
        name = r["nickname"] or "(未知)"
        last = fmt_ts(r["last_checked"])
        first = fmt_ts(r["first_seen"])
        author_id = r["author_id"]
        photo_count = r["photo_count"] or 0
        video_count = r["video_count"] or 0
        resource_count = photo_count + video_count
        rows_html += f"""<tr>
          <td><a href="/authors/{author_id}" style="color:#00d4ff;text-decoration:none;">{name}</a></td>
          <td>{author_id}</td>
          <td>{r['aweme_count']}</td>
          <td>{resource_count}</td>
          <td>{photo_count}</td>
          <td>{video_count}</td>
          <td>{first}</td>
          <td>{last}</td>
          <td><button class="btn btn-primary btn-sm" onclick="dlAuthor('{author_id}')">下载</button>
              <button class="btn btn-danger btn-sm" onclick="delAuthor('{author_id}', '{name}')">删除</button></td>
        </tr>"""

    total_pages = max(1, (total + per_page - 1) // per_page)
    prev_url = f"/authors?page={page-1}&search={search}" if page > 1 else "#"
    next_url = f"/authors?page={page+1}&search={search}" if page < total_pages else "#"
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
  location.href = '/authors?search=' + encodeURIComponent(q);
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
    </div>
  </div>
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">已下载作品 ({len(works)}个)</h3>
    <table>
      <thead><tr><th>作品ID</th><th>类型</th><th>发布时间</th><th>下载时间</th><th>文件名</th></tr></thead>
      <tbody>{works_html if works_html else '<tr><td colspan="5" style="text-align:center;color:#888;padding:32px;">暂无下载记录</td></tr>'}</tbody>
    </table>
  </div>
  <div class="card" style="border:1px solid #e74c3c;">
    <h3 style="color:#e74c3c;margin-bottom:16px;">危险操作</h3>
    <p style="color:#888;margin-bottom:12px;">删除博主记录（仅删数据库记录，不删本地文件）</p>
    <button class="btn btn-danger" onclick="delAuthor()">删除博主</button>
  </div>
</div>
<script>
function delAuthor() {{
  if (!confirm('确认删除博主「{name}」？\\n仅删数据库记录，不删本地文件。')) return;
  fetch('/api/authors/{author_id}', {{method: 'DELETE'}})
    .then(r => r.json()).then(d => {{ if (d.ok) {{ alert('已删除'); location.href='/authors'; }} }});
}}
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
      <button class="btn btn-primary" id="btn-likes" onclick="startLikes()" {'disabled' if running else ''}>开始提取并下载</button>
      <span id="status-msg" style="color:#00d4ff;font-size:14px;">{status_msg}</span>
    </div>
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
  let msg;
  let loopCount = 1;
  if (topCount > 0) {{
    loopCount = parseInt(document.getElementById('loop-count').value) || 1;
    msg = '确认提取前 ' + topCount + ' 个新博主（跳过最近已下载），循环 ' + loopCount + ' 次？';
  }} else {{
    if (!start || !end || end < start) return alert('范围无效');
    msg = '确认从喜欢列表提取第 ' + start + '~' + end + ' 个博主？';
  }}
  if (!confirm(msg)) return;
  document.getElementById('btn-likes').disabled = true;
  document.getElementById('status-msg').textContent = '执行中...';
  fetch('/api/extract', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{mode: 'likes', start: start, end: end, workers: workers, loop_count: loopCount, top_count: topCount}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) {{ document.getElementById('status-msg').textContent = '已启动，请留意浏览器窗口'; pollStatus(); }}
    else {{ document.getElementById('btn-likes').disabled = false; document.getElementById('status-msg').textContent = '空闲'; alert('错误: ' + data.error); }}
  }});
}}
function startIds() {{
  const ids = document.getElementById('ids').value.trim();
  if (!ids) return alert('请输入博主ID');
  const workers = parseInt(document.getElementById('workers-ids').value) || {DEFAULT_WORKERS};
  if (!confirm('确认提取并下载这些博主？')) return;
  document.getElementById('btn-ids').disabled = true;
  document.getElementById('status-msg').textContent = '执行中...';
  fetch('/api/extract', {{
    method: 'POST', headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify({{mode: 'ids', ids: ids, workers: workers}})
  }}).then(r => r.json()).then(data => {{
    if (data.ok) {{ document.getElementById('status-msg').textContent = '已启动，请留意浏览器窗口'; pollStatus(); }}
    else {{ document.getElementById('btn-ids').disabled = false; document.getElementById('status-msg').textContent = '空闲'; alert('错误: ' + data.error); }}
  }});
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


def render_settings(skip_days, threshold):
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>系统配置</title>
<style>{CSS}</style></head><body>
{nav_html()}
<div class="container">
  <div class="card">
    <h3 style="margin-bottom:16px;color:#00d4ff;">系统配置</h3>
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


if __name__ == "__main__":
    dy_pipeline.init_db()
    print("=" * 50)
    print("🌐 抖音博主管理 Web 界面")
    print("   访问: http://localhost:5001")
    print("=" * 50)
    app.run(debug=False, use_reloader=False, host="127.0.0.1", port=5001)
