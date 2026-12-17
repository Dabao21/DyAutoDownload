"""Routes for the managed archive, registered by ks_web."""

import json
import os
import random
import re
import stat
import subprocess
import sys
from datetime import date, datetime, timedelta
from functools import lru_cache
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from threading import BoundedSemaphore

from flask import Response, abort, jsonify, redirect, render_template, request, send_file, url_for

from . import manager as legacy, tasks
from .library import (archive_paths, archive_root, db, excluded, folder_candidates, get, identities,
                      is_numeric, merge_archives, parse_id, register as register_author, unavailable)

PAGE_SIZE = 50
LIBRARY_ORDER = " ORDER BY a.favorite DESC,a.downloaded_count DESC,a.id"
CREATED = "CASE WHEN NULLIF(a.created_at,'') IS NOT NULL AND a.created_at=a.first_seen THEN NULL ELSE NULLIF(a.first_seen,'') END"
CHECKED = "COALESCE(NULLIF(i.baseline,''),NULLIF(a.last_checked,''))"
LAST_SCAN = "NULLIF(i.last_scan_started_at,'')"
LIBRARY_SORTS = {
    "created_desc": (CREATED, "DESC"), "created_asc": (CREATED, "ASC"),
    "scan_desc": (LAST_SCAN, "DESC"), "scan_asc": (LAST_SCAN, "ASC"),
}
THUMBNAIL_SIZE = 256
THUMBNAIL_WORKERS = BoundedSemaphore(2)


def tracking_filter(args):
    clauses = []
    parameters = []
    search = args.get("search", "").strip()
    if search:
        term = f"%{search}%"
        clauses.append("(a.name LIKE ? OR a.id LIKE ? OR EXISTS(SELECT 1 FROM ks_alias al WHERE al.author_id=a.id AND al.id LIKE ?))")
        parameters += [term, term, term]
    if args.get("tracking"):
        clauses.append("COALESCE(i.tracking,'undecided')=?")
        parameters.append(args["tracking"])
    if args.get("favorite"):
        clauses.append("a.favorite=1")
    if args.get("category"):
        clauses.append("EXISTS(SELECT 1 FROM ks_author_category c WHERE c.author_id=a.id AND c.name=? AND c.stars>=?)")
        parameters += [args["category"], args.get("stars") or 1]
    if args.get("collection"):
        clauses.append("EXISTS(SELECT 1 FROM ks_author_collection c WHERE c.author_id=a.id AND c.name=?)")
        parameters.append(args["collection"])
    return (" WHERE " + " AND ".join(clauses) if clauses else ""), parameters


def library_order(args):
    order = LIBRARY_SORTS.get(args.get("sort"))
    if order is None:
        return LIBRARY_ORDER
    column, direction = order
    return f" ORDER BY {column} IS NULL,julianday({column}) {direction},a.id"


def tracking_schedule(checked, days):
    due = tasks.next_tracking_check(checked, days)
    if due is None:
        return "尚无检查日期 · 本轮可检查"
    return f"追更基准 {checked.replace('T', ' ')} · 下次可检查 {due:%Y-%m-%d %H:%M:%S}"


def catalogue(conn):
    return {key: [row[0] for row in conn.execute(f"SELECT name FROM ks_{table} ORDER BY name")]
            for key, table in (("categories", "category"), ("collections", "collection"), ("dimensions", "dimension"))}


def config_int(data, field, default, lower, upper):
    try:
        value = int(data.get(field, default))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field} 必须是整数") from exc
    if not lower <= value <= upper:
        raise ValueError(f"{field} 必须介于 {lower} 和 {upper} 之间")
    return value


def since_param(data):
    mode = data.get("mode", "auto")
    if mode == "recent":
        return (date.today() - timedelta(days=config_int(data, "days", 30, 1, 36500))).isoformat()
    if mode == "date":
        try:
            value = date.fromisoformat(data.get("date", ""))
        except (TypeError, ValueError) as exc:
            raise ValueError("请选择有效的起始日期") from exc
        if value > date.today():
            raise ValueError("起始日期不能晚于今天")
        return value.isoformat()
    if mode == "full":
        return ""
    if mode == "auto":
        return None
    raise ValueError("请选择有效的增量起点")


def folder_for(author_id):
    with db() as conn:
        author = get(conn, "SELECT folder_path FROM authors WHERE id=?", (author_id,))
    return online_folder(author.get("folder_path"))


def online_folder(value):
    path = Path(value) if value else None
    return path if path and path.is_absolute() and path.is_dir() else None


def open_folder(folder):
    if not folder:
        raise ValueError("归档目录未登记或当前离线")
    try:
        if os.name == "nt":
            os.startfile(str(folder))
        else:
            subprocess.Popen(["open" if sys.platform == "darwin" else "xdg-open", str(folder)])
    except OSError as exc:
        raise ValueError(f"打开目录失败：{exc}") from exc
    return jsonify(ok=True)


def task_author_rows(conn, task_id, *, details):
    rows = [dict(row) for row in conn.execute("""
        SELECT r.*,a.folder_path,i.profile_id AS current_profile,
               COALESCE(i.tracking,'undecided') AS tracking,COALESCE(a.favorite,0) AS favorite,
               CASE WHEN a.id IS NOT NULL THEN 1 ELSE 0 END AS author_exists,
               (SELECT group_concat(al.id, ', ') FROM ks_alias al
                WHERE al.author_id=a.id AND al.kind='numeric') AS original_ids,
               (SELECT COUNT(*) FROM ks_task_work w
                WHERE w.task_id=r.task_id AND w.input_id=r.input_id AND w.state='pending') AS pending
        FROM ks_task_author r
        LEFT JOIN ks_alias input ON input.id=r.input_id
        LEFT JOIN authors a ON a.id=COALESCE(r.author_id,input.author_id,r.input_id)
        LEFT JOIN ks_identity i ON i.author_id=a.id
        WHERE r.task_id=? AND r.state<>'skipped'
        ORDER BY COALESCE(r.position,r.rowid)
    """, (task_id,))]
    for row in rows:
        row["folder"] = row["folder"] or row["folder_path"]
        if is_numeric(row["input_id"]):
            originals = (row["original_ids"] or "").split(", ")
            row["original_ids"] = ", ".join(sorted({*filter(None, originals), row["input_id"]}))
        if row["profile_id"] == row["current_profile"]:
            row["current_profile"] = None
        if not details:
            continue
        row["works"] = [dict(work) for work in conn.execute("""
            SELECT w.*, (SELECT group_concat(slot || ' · ' || COALESCE(error,'待下载'), ' / ')
            FROM ks_media m WHERE m.work_id=w.work_id AND m.state='pending') media_errors
            FROM ks_task_work w WHERE task_id=? AND input_id=? ORDER BY state='pending' DESC, work_id
        """, (task_id, row["input_id"]))]
        row["candidates"] = json.loads(row["candidates"] or "[]")
        for candidate in row["candidates"]:
            if candidate.get("owner"):
                candidate["archives"] = []
                for aid in (candidate["anchor"], candidate["owner"]):
                    author = get(conn, "SELECT * FROM authors WHERE id=?", (aid,))
                    if author:
                        author["paths"] = archive_paths(conn, aid)
                        author["work_count"] = conn.execute(
                            "SELECT COUNT(*) FROM works WHERE author_id=?", (aid,)).fetchone()[0]
                        candidate["archives"].append(author)
    return rows


def online_archives(author_id):
    with db() as conn:
        paths = archive_paths(conn, author_id)
    return {index: Path(path).resolve() for index, path in enumerate(paths)
            if Path(path).is_absolute() and Path(path).is_dir()}


def media_path(author_id, filename):
    index = request.args.get("archive", default=0, type=int)
    if filename in (".", "..") or any(char in filename for char in "/\\:\x00"):
        abort(404)
    with db() as conn:
        paths = archive_paths(conn, author_id)
    if not 0 <= index < len(paths) or not Path(paths[index]).is_absolute():
        abort(404)
    path = Path(paths[index]) / filename
    if path.suffix.lower() not in legacy.MEDIA_EXTS:
        abort(404)
    try:
        info = path.lstat()
    except OSError:
        abort(404)
    if not stat.S_ISREG(info.st_mode):
        abort(404)
    return path, info


@lru_cache(maxsize=768)
def thumbnail(path, modified, size):
    # File timestamps and sizes keep cached previews in sync with replaced media.
    with THUMBNAIL_WORKERS:
        if path.suffix.lower() in legacy.VIDEO_EXTS:
            from imageio_ffmpeg import get_ffmpeg_exe

            frame = subprocess.run(
                [get_ffmpeg_exe(), "-nostdin", "-loglevel", "error", "-threads", "1",
                 "-i", str(path), "-map", "0:v:0", "-an", "-frames:v", "1",
                 "-filter_threads", "1", "-vf",
                 f"scale={THUMBNAIL_SIZE}:{THUMBNAIL_SIZE}:force_original_aspect_ratio=decrease",
                 "-c:v", "mjpeg", "-threads", "1", "-q:v", "6", "-f", "image2pipe", "pipe:1"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=8, check=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            ).stdout
            if not frame:
                raise ValueError("没有可用的视频画面")
            return frame
        from PIL import Image, ImageOps

        try:
            with Image.open(path) as source:
                source.draft("RGB", (THUMBNAIL_SIZE * 2, THUMBNAIL_SIZE * 2))
                image = ImageOps.exif_transpose(source)
                image.thumbnail((THUMBNAIL_SIZE, THUMBNAIL_SIZE), Image.Resampling.LANCZOS)
                with BytesIO() as output:
                    image.convert("RGB").save(output, "JPEG", quality=76)
                    return output.getvalue()
        except Image.DecompressionBombError as exc:
            raise ValueError("图片尺寸超出缩略图处理范围") from exc


def job_link(task_id):
    return jsonify(ok=True, task_id=task_id, url=url_for("ks_task_detail", task_id=task_id), message=f"已启动任务 #{task_id}")


def tracking_batch(data):
    filters = data.get("filters", {})
    if not isinstance(filters, dict) or any(not isinstance(value, str) for value in filters.values()):
        raise ValueError("请选择有效的博主筛选条件")
    if filters.get("tracking") not in (None, "", "track"):
        raise ValueError("当前筛选没有继续追更的博主")
    selected = data.get("selected", [])
    if not isinstance(selected, list):
        raise ValueError("请选择本轮追更的博主")
    selected = {parse_id(value) for value in selected}
    scope = data.get("scope")
    if not selected:
        if scope not in ("page", "filtered"):
            raise ValueError("请勾选博主，或选择批量范围并填写本轮数量")
        raw_limit = data.get("limit")
        if type(raw_limit) is not int and not (isinstance(raw_limit, str) and re.fullmatch(r"[0-9]+", raw_limit)):
            raise ValueError("请填写本轮追更人数上限（正整数）")
        limit = config_int(data, "limit", 0, 1, 1000000)

    # For a page batch, apply pagination exactly as the library does before applying tracking eligibility.
    where, args = tracking_filter(filters if not selected and scope == "page" else {**filters, "tracking": "track"})
    query = f"""SELECT a.id,i.profile_id,{CHECKED} AS checked,i.tracking
               FROM authors a LEFT JOIN ks_identity i ON i.author_id=a.id""" + where + library_order(filters)
    if not selected and scope == "page":
        page = config_int(data, "page", 1, 1, 1000000)
        query += " LIMIT ? OFFSET ?"
        args.extend((PAGE_SIZE, (page - 1) * PAGE_SIZE))

    with db() as conn:
        rows = conn.execute(query, args).fetchall()
        if selected:
            entries = [{"id": row["id"]} for row in rows if row["id"] in selected]
            if not entries:
                raise ValueError("勾选范围内没有继续追更的博主")
            return entries
        now = datetime.now()
        days = int(legacy.get_config("tracking_update_days", "7"))
        due = []
        for row in rows:
            if row["tracking"] != "track":
                continue
            next_check = tasks.next_tracking_check(row["checked"], days)
            if (next_check and now < next_check) or unavailable(conn, row["id"], row["profile_id"]):
                continue
            due.append((next_check or datetime.min, row["id"]))
    due.sort()
    return [{"id": author_id} for _, author_id in due[:limit]]


def random_update_batch(data):
    limit = config_int(data, "count", 5, 1, 1000000)
    days = int(legacy.get_config("random_update_days", "30"))
    now = datetime.now()
    candidates = []
    with db() as conn:
        rows = conn.execute(f"""SELECT a.id,a.need_confirm,i.profile_id,i.tracking,
            COALESCE({CHECKED},(SELECT MAX(w.downloaded_at) FROM works w WHERE w.author_id=a.id)) AS checked
            FROM authors a LEFT JOIN ks_identity i ON i.author_id=a.id
            WHERE COALESCE(a.need_confirm,0)=0 AND COALESCE(i.tracking,'undecided')<>'archive'
            ORDER BY a.id""").fetchall()
        for row in rows:
            anchor, alias, identity, author = identities(conn, row["id"])
            profile = identity.get("profile_id") or row["id"]
            checked = row["checked"]
            if not profile or not checked or unavailable(conn, row["id"], profile):
                continue
            if excluded(conn, row["id"], anchor):
                continue
            due = tasks.next_tracking_check(checked, days)
            if due and now < due:
                continue
            candidates.append({"id": profile, "anchor": anchor})
    if not candidates:
        return []
    return random.sample(candidates, min(limit, len(candidates)))


def register(app):
    @app.errorhandler(ValueError)
    def invalid(exc):
        return jsonify(ok=False, error=str(exc)), 400

    @app.get("/library")
    def ks_authors():
        page = max(1, request.args.get("page", default=1, type=int))
        where, args = tracking_filter(request.args)
        join = " FROM authors a LEFT JOIN ks_identity i ON i.author_id=a.id"
        tracking_days = int(legacy.get_config("tracking_update_days", "7"))
        with db() as conn:
            count = conn.execute("SELECT COUNT(*)" + join + where, args).fetchone()[0]
            rows = [dict(row) for row in conn.execute(f"""
                SELECT a.*,i.profile_id,i.last_scan_started_at,COALESCE(i.tracking,'undecided') tracking,
                       {CHECKED} AS checked,{CREATED} AS library_added_at,{LAST_SCAN} AS last_scan
            """ + join + where + library_order(request.args) + " LIMIT ? OFFSET ?", (*args, PAGE_SIZE, (page - 1) * PAGE_SIZE))]
            for row in rows:
                aid = row["id"]
                row["tracking_schedule"] = tracking_schedule(row["checked"], tracking_days)
                row["excluded"] = excluded(conn, aid, aid)
                row["aliases"] = [dict(r) for r in conn.execute("SELECT id,kind FROM ks_alias WHERE author_id=? ORDER BY kind,id", (aid,))]
                row["original_ids"] = ", ".join(alias["id"] for alias in row["aliases"] if alias["kind"] == "numeric")
                row["categories"] = {r[0]: r[1] for r in conn.execute("SELECT name,stars FROM ks_author_category WHERE author_id=?", (aid,))}
                row["collections"] = {r[0] for r in conn.execute("SELECT name FROM ks_author_collection WHERE author_id=?", (aid,))}
                row["reviews"] = {r[0]: {"stars": r[1], "note": r[2]} for r in conn.execute(
                    "SELECT name,stars,note FROM ks_author_rating WHERE author_id=?", (aid,))}
        return render_template("ks_authors.html", rows=rows, total=count, page=page,
                               maximum=max(1, (count + PAGE_SIZE - 1) // PAGE_SIZE),
                               filters={k: v for k, v in request.args.items() if k != "page"}, **catalogue_data())

    def catalogue_data():
        with db() as conn:
            return catalogue(conn)

    @app.post("/api/library/catalogue")
    def ks_catalogue():
        data = request.get_json()
        table = {"category": "category", "collection": "collection", "dimension": "dimension"}.get(data.get("kind"))
        name = str(data.get("name", "")).strip()
        if not table or not 1 <= len(name) <= 80:
            raise ValueError("请输入有效名称")
        with db() as conn:
            conn.execute(f"INSERT OR IGNORE INTO ks_{table}(name) VALUES (?)", (name,))
        return jsonify(ok=True)

    @app.post("/api/library/authors/<author_id>")
    def ks_author_settings(author_id):
        data = request.get_json()
        with db() as conn:
            if not get(conn, "SELECT id FROM authors WHERE id=?", (author_id,)):
                abort(404)
            action = data.get("action")
            if action == "tracking":
                state = data.get("value")
                if state not in {"track", "archive", "undecided"}:
                    raise ValueError("追更状态无效")
                conn.execute("INSERT INTO ks_identity(author_id,tracking) VALUES (?,?) "
                             "ON CONFLICT(author_id) DO UPDATE SET tracking=excluded.tracking", (author_id, state))
                checked = get(conn, f"""SELECT {CHECKED} AS checked FROM authors a
                              JOIN ks_identity i ON i.author_id=a.id WHERE a.id=?""", (author_id,))["checked"]
                tracking_days = int(legacy.get_config("tracking_update_days", "7"))
                return jsonify(ok=True, tracking=state, schedule=tracking_schedule(checked, tracking_days))
            elif action == "favorite":
                conn.execute("UPDATE authors SET favorite=1-COALESCE(favorite,0) WHERE id=?", (author_id,))
            elif action in {"category", "collection", "rating"}:
                name = data.get("name")
                table = {"category": "category", "collection": "collection", "rating": "dimension"}[action]
                if not get(conn, f"SELECT name FROM ks_{table} WHERE name=?", (name,)):
                    raise ValueError("请先配置该名称")
                target = f"ks_author_{action}"
                conn.execute(f"DELETE FROM {target} WHERE author_id=? AND name=?", (author_id, name))
                if data.get("value"):
                    if action == "collection":
                        conn.execute(f"INSERT INTO {target} VALUES (?,?)", (author_id, name))
                    elif action == "category":
                        conn.execute(f"INSERT INTO {target} VALUES (?,?,?)",
                                     (author_id, name, config_int(data, "value", 1, 1, 5)))
                    else:
                        conn.execute(f"INSERT INTO {target} VALUES (?,?,?,?)", (author_id, name,
                                     config_int(data, "value", 1, 1, 5), str(data.get("note", "")).strip()[:3000]))
            else:
                raise ValueError("未知操作")
        return jsonify(ok=True)

    @app.get("/api/library/previews/<author_id>")
    def ks_previews(author_id):
        folders = online_archives(author_id)
        if not folders:
            return jsonify(items=[], message="归档目录未登记或当前离线")
        groups = {}
        for index, folder in folders.items():
            try:
                with os.scandir(folder) as entries:
                    for entry in entries:
                        stem, suffix = os.path.splitext(entry.name)
                        suffix = suffix.lower()
                        if suffix not in legacy.MEDIA_EXTS or not entry.is_file(follow_symlinks=False):
                            continue
                        key = re.sub(r"(?:_\d+|\(\d+\))$", "", stem) if suffix in legacy.PHOTO_EXTS else stem
                        groups.setdefault(key, []).append((index, entry.name, suffix in legacy.VIDEO_EXTS))
            except OSError:
                continue
        try:
            limit = max(1, min(15, int(request.args.get("limit", 9))))
        except (TypeError, ValueError):
            limit = 9
        skip = set(request.args.getlist("skip"))
        preferred, others = [], []
        for group in groups.values():
            fresh = [item for item in group if item[1] not in skip]
            (preferred if fresh else others).append(fresh or group)
        selected = random.sample(preferred, min(limit, len(preferred)))
        selected.extend(random.sample(others, min(limit - len(selected), len(others))))
        files = [random.choice(group) for group in selected]
        if len(files) < limit:
            chosen = set(files)
            pool = [item for group in groups.values() for item in group if item not in chosen]
            files.extend(random.sample(pool, min(limit - len(files), len(pool))))
        return jsonify(items=[
            {"name": name, "video": video,
             "url": url_for("ks_media", author_id=author_id, filename=name, archive=index),
             "thumbnail": url_for("ks_thumbnail", author_id=author_id, filename=name, archive=index)}
            for index, name, video in files
        ])

    @app.get("/library/media/<author_id>/<filename>")
    def ks_media(author_id, filename):
        path, _ = media_path(author_id, filename)
        try:
            return send_file(path, conditional=True)
        except OSError:
            abort(404)

    @app.get("/library/thumbnail/<author_id>/<filename>")
    def ks_thumbnail(author_id, filename):
        path, info = media_path(author_id, filename)
        try:
            etag = sha256(os.fsencode(f"{path}:{info.st_mtime_ns}:{info.st_size}")).hexdigest()
            if etag in request.if_none_match:
                response = Response(status=304)
                response.set_etag(etag)
                return response
            jpeg = thumbnail(path, info.st_mtime_ns, info.st_size)
        except ImportError:
            return jsonify(error="缩略图依赖未安装，请在项目目录运行 python -m pip install -r requirements.txt"), 503
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            abort(404)
        return send_file(BytesIO(jpeg), mimetype="image/jpeg", etag=etag)

    @app.post("/api/library/open/<author_id>")
    def ks_open_folder(author_id):
        return open_folder(folder_for(author_id))

    @app.get("/creator/<author_id>")
    def ks_creator(author_id):
        with db() as conn:
            aid, _, identity, author = identities(conn, author_id)
            if not author:
                abort(404)
            if aid != author_id:
                return redirect(url_for("ks_creator", author_id=aid))
            categories = conn.execute("SELECT name,stars FROM ks_author_category WHERE author_id=? ORDER BY name", (author_id,)).fetchall()
            collections = [r[0] for r in conn.execute("SELECT name FROM ks_author_collection WHERE author_id=? ORDER BY name", (author_id,))]
            reviews = conn.execute("SELECT name,stars,note FROM ks_author_rating WHERE author_id=? ORDER BY name", (author_id,)).fetchall()
            works = [dict(r) for r in conn.execute("SELECT * FROM works WHERE author_id=? ORDER BY downloaded_at DESC,work_id DESC", (author_id,))]
        folder = folder_for(author_id)
        files = []
        for index, archive in online_archives(author_id).items():
            try:
                with os.scandir(archive) as entries:
                    for entry in entries:
                        if os.path.splitext(entry.name)[1].lower() not in legacy.MEDIA_EXTS:
                            continue
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except OSError:
                            continue
                        if stat.S_ISREG(info.st_mode):
                            files.append((info.st_mtime, index, entry.name))
            except OSError:
                continue
        order = "old" if request.args.get("order") == "old" else "new"
        files.sort(key=lambda f: f[0], reverse=order == "new")
        page = max(1, request.args.get("page", default=1, type=int))
        file_count = len(files)
        files = [
            {"name": name, "video": os.path.splitext(name)[1].lower() in legacy.VIDEO_EXTS,
             "url": url_for("ks_media", author_id=author_id, filename=name, archive=index),
             "thumbnail": url_for("ks_thumbnail", author_id=author_id, filename=name, archive=index)}
            for _, index, name in files[(page-1)*60:page*60]
        ]
        with db() as conn:
            identity["aliases"] = [r[0] for r in conn.execute(
                "SELECT id FROM ks_alias WHERE author_id=? ORDER BY kind,id", (author_id,))]
        return render_template("ks_creator.html", author=author, identity=identity, folder=folder,
                               files=files, works=works, categories=categories, collections=collections, reviews=reviews,
                               page=page, file_count=file_count, order=order)

    @app.get("/recall")
    def ks_recall():
        return render_template("ks_recall.html", root=str(archive_root()),
                               profile=legacy.get_config("my_profile_id", "3xs57fq36w77qny"))

    @app.post("/api/library/folders")
    def ks_folders():
        try:
            entries = folder_candidates(request.get_json().get("root", ""))
        except OSError as exc:
            raise ValueError(str(exc)) from exc
        with db() as conn:
            counts = {}
            for row in entries:
                anchor, _, identity, author = identities(conn, row["id"])
                counts[anchor] = counts.get(anchor, 0) + 1
                row.update(anchor=anchor, existing=author.get("folder_path"), baseline=identity.get("baseline"),
                           last_checked=author.get("last_checked"))
            for row in entries:
                row["conflict"] = counts[row["anchor"]] > 1 or bool(row["existing"] and
                                                                    row["existing"] != row["folder"])
        return jsonify(ok=True, entries=entries)

    @app.post("/api/library/jobs")
    def ks_start():
        data = request.get_json() or {}
        kind = data.get("kind", "recall")
        if kind not in {"recall", "tracking", "likes", "verify", "random_update"}:
            raise ValueError("未知任务类型")
        params = {"port": config_int(data, "port", 9222, 0, 65535),
                  "workers": config_int(data, "workers", 4, 1, 16), "since": since_param(data),
                  "preview": bool(data.get("preview")),
                  "warmup": bool(data.get("warmup")), "entries": []}
        if kind == "likes":
            my_id = parse_id(data.get("my_id", ""))
            scope = data.get("likes_scope")
            if scope == "first_n":
                start, end, first_n = 1, config_int(data, "count", 5, 1, 1000000), True
            elif scope in (None, "range"):
                start = config_int(data, "start", 1, 1, 1000000)
                end = config_int(data, "end", 10, start, 1000000)
                first_n = scope is None and bool(data.get("first_n"))
            else:
                raise ValueError("请选择喜欢列表提取方式")
            legacy.set_config("my_profile_id", my_id)
            params.update(my_id=my_id,start=start,end=end,first_n=first_n,
                          download=bool(data.get("download")),favorite=bool(data.get("favorite")))
        elif kind == "tracking":
            params["entries"] = tracking_batch(data)
            params["tracking_scope"] = "selected" if data.get("selected") else data["scope"]
            if not params["entries"]:
                return jsonify(ok=True, message="所选范围内没有到期博主")
        elif kind == "random_update":
            params["entries"] = random_update_batch(data)
            params["random_update_days"] = int(legacy.get_config("random_update_days", "30"))
            params["random_update_account_id"] = legacy.get_config("random_update_account_id", "").strip()
            params["warmup"] = legacy.get_config("random_update_warmup_enabled", "1") == "1"
            params["warmup_count"] = int(legacy.get_config("random_update_warmup_count", "2"))
            params["warmup_seconds"] = int(legacy.get_config("random_update_warmup_seconds", "20"))
            params["auto_like"] = legacy.get_config("random_update_auto_like", "1") == "1"
            params["like_min"] = int(legacy.get_config("random_update_like_min", "1"))
            params["like_max"] = int(legacy.get_config("random_update_like_max", "2"))
            params["auto_follow"] = legacy.get_config("random_update_auto_follow", "0") == "1"
            if not params["entries"]:
                return jsonify(ok=True, message="没有到期且符合条件的已归档博主")
        else:
            entries = data.get("entries") or [{"id": v} for v in re.split(r"[\s,，]+", data.get("ids", "").strip()) if v]
            for entry in entries:
                item = {"id": parse_id(entry["id"])}
                if entry.get("folder"):
                    path = Path(entry["folder"]).expanduser().resolve()
                    if not path.is_dir():
                        raise ValueError(f"目录不可用：{path}")
                    item.update(folder=str(path), use_folder=bool(entry.get("use_folder")))
                if kind == "verify":
                    item["force"] = True
                    if entry.get("chosen"):
                        item["chosen"] = parse_id(entry["chosen"])
                    if entry.get("anchor"):
                        item["anchor"] = parse_id(entry["anchor"])
                params["entries"].append(item)
            folders = {}
            with db() as conn:
                for entry in params["entries"]:
                    if entry.get("folder"):
                        aid = identities(conn, entry["id"])[0]
                        if aid in folders and folders[aid] != entry["folder"]:
                            raise ValueError(f"{aid} 有多个候选目录，请选一个")
                        folders[aid] = entry["folder"]
        if kind != "likes" and not params["entries"]:
            raise ValueError("没有可处理的博主")
        return job_link(tasks.launch(kind, params))

    @app.get("/tasks")
    def ks_task_list():
        with db() as conn:
            rows = conn.execute("SELECT * FROM ks_task ORDER BY id DESC LIMIT 200").fetchall()
        return render_template("ks_tasks.html", rows=rows, states=tasks.DETAILS)

    @app.get("/tasks/<int:task_id>")
    def ks_task_detail(task_id):
        with db() as conn:
            job = get(conn, "SELECT * FROM ks_task WHERE id=?", (task_id,))
            if not job:
                abort(404)
            rows = task_author_rows(conn, task_id, details=job["state"] != "running")
        can_restart = job["kind"] != "tracking" or bool(json.loads(job["params"]).get("tracking_scope"))
        can_continue = tasks.continuation_info(task_id) is not None
        return render_template("ks_task.html", job=job, rows=rows, states=tasks.DETAILS,
                               can_restart=can_restart, can_continue=can_continue)

    @app.get("/api/library/tasks/<int:task_id>/authors")
    def ks_task_authors(task_id):
        with db() as conn:
            if not get(conn, "SELECT id FROM ks_task WHERE id=?", (task_id,)):
                abort(404)
            rows = task_author_rows(conn, task_id, details=False)
        return render_template("ks_task_rows.html", job={"id": task_id, "state": "running"},
                               rows=rows, states=tasks.DETAILS)

    @app.post("/api/library/tasks/<int:task_id>/open/<input_id>")
    def ks_task_open_folder(task_id, input_id):
        with db() as conn:
            row = get(conn, """
                SELECT r.folder,a.folder_path FROM ks_task_author r
                LEFT JOIN ks_alias input ON input.id=r.input_id
                LEFT JOIN authors a ON a.id=COALESCE(r.author_id,input.author_id,r.input_id)
                WHERE r.task_id=? AND r.input_id=?
            """, (task_id, input_id))
        if not row:
            abort(404)
        return open_folder(online_folder(row["folder"] or row["folder_path"]))

    @app.get("/api/library/status")
    def ks_status():
        return jsonify(tasks.status())

    @app.post("/api/library/tasks/<int:task_id>/stop")
    def ks_stop(task_id):
        if tasks.status()["task_id"] == task_id and tasks.status()["running"]:
            legacy.request_task_stop()
        return jsonify(ok=True)

    @app.post("/api/library/tasks/<int:task_id>/action")
    def ks_task_action(task_id):
        data = request.get_json() or {}
        action = data.get("action")
        if action in {"pause", "resume"}:
            if tasks.status()["task_id"] != task_id or not tasks.status()["running"]:
                raise ValueError("该任务当前不在运行")
            tasks.request_pause(action == "pause")
            return jsonify(ok=True, message="已请求暂停" if action == "pause" else "任务已继续")
        if action == "confirm_random_account":
            tasks.confirm_random_account(task_id)
            return jsonify(ok=True, message="已收到确认，正在读取当前登录账号")
        if tasks.LOCK.locked() and action not in {"task_tracking", "task_favorite"}:
            raise ValueError("请等当前任务结束")
        with db() as conn:
            task = get(conn, "SELECT * FROM ks_task WHERE id=?", (task_id,))
            row = get(conn, "SELECT * FROM ks_task_author WHERE task_id=? AND input_id=?", (task_id, data.get("id")))
        if not task:
            abort(404)
        params = json.loads(task["params"])
        if action == "delete_author":
            if tasks.LOCK.locked():
                raise ValueError("请等当前任务结束后再删除博主记录")
            author_id = row.get("author_id")
            with db() as conn:
                if not author_id:
                    author_id = identities(conn, data.get("id"))[0]
                if not get(conn, "SELECT id FROM authors WHERE id=?", (author_id,)):
                    return jsonify(ok=True, message="博主资料库记录已不存在，任务记录已保留")
                conn.execute("""DELETE FROM ks_media WHERE work_id IN
                             (SELECT work_id FROM works WHERE author_id=?)""", (author_id,))
                conn.execute("DELETE FROM works WHERE author_id=?", (author_id,))
                for table in ("ks_alias", "ks_identity", "ks_archive", "ks_author_category",
                              "ks_author_collection", "ks_author_rating", "ks_manual"):
                    conn.execute(f"DELETE FROM {table} WHERE author_id=?", (author_id,))
                conn.execute("UPDATE ks_unavailable SET author_id=NULL WHERE author_id=?", (author_id,))
                conn.execute("DELETE FROM authors WHERE id=?", (author_id,))
            return jsonify(ok=True, message="已删除博主资料库记录，任务记录和本地文件均保留")
        if action == "continue":
            if task["state"] == "running":
                raise ValueError("任务正在运行")
            return job_link(tasks.continue_task(task_id))
        if action == "restart":
            if task["kind"] == "tracking" and not params.get("tracking_scope"):
                raise ValueError("请从博主列表重新选择追更范围和数量")
            return job_link(tasks.launch(task["kind"], params))
        if action == "download_registered":
            if task["kind"] != "likes":
                raise ValueError("只有喜欢列表登记任务可以执行这项操作")
            with db() as conn:
                registered = conn.execute("""
                    SELECT input_id,author_id,name
                    FROM ks_task_author
                    WHERE task_id=? AND state='registered' AND COALESCE(author_id,'')<>''
                    ORDER BY COALESCE(position,rowid)
                """, (task_id,)).fetchall()
            if not registered:
                raise ValueError("这个任务没有可下载的已登记博主")
            entries = [{"id": row["input_id"], "anchor": row["author_id"],
                        "name": row["name"] or ""} for row in registered]
            download_params = {
                "port": params.get("port", 9222),
                "workers": params.get("workers", 4),
                "since": None,
                "preview": False,
                "entries": entries,
            }
            return job_link(tasks.launch("recall", download_params))
        if not row:
            abort(404)
        aid = row["author_id"] or row["input_id"]
        if action in {"task_tracking", "task_favorite"}:
            with db() as conn:
                aid, _, identity, author = identities(conn, aid)
                favorite = bool(author.get("favorite"))
            register_author(row["input_id"], aid, row.get("profile_id") or identity.get("profile_id"),
                            row.get("name") or author.get("name") or "")
            if action == "task_tracking":
                with db() as conn:
                    conn.execute("INSERT INTO ks_identity(author_id,tracking) VALUES (?,'track') "
                                 "ON CONFLICT(author_id) DO UPDATE SET tracking='track'", (aid,))
                return jsonify(ok=True, message="已加入追更")
            favorite = not favorite
            legacy.set_favorite(aid, favorite)
            return jsonify(ok=True, message="已设为特别喜欢" if favorite else "已取消特别喜欢")
        if action == "manual":
            note = str(data.get("note", "")).strip()
            if not note:
                raise ValueError("请输入人工确认原因")
            tasks.finalize(task_id, row["input_id"], data.get("work"), note[:1000])
            return jsonify(ok=True)
        if action == "ignore":
            if row["state"] != "approval":
                raise ValueError("只有待批准的博主可以忽略")
            with db() as conn:
                conn.execute("UPDATE ks_task_author SET state='ignored',message='已忽略' WHERE task_id=? AND input_id=?",
                             (task_id, row["input_id"]))
                conn.execute("""UPDATE authors SET need_confirm=EXISTS
                             (SELECT 1 FROM ks_task_author WHERE author_id=? AND state='approval')
                             WHERE id=?""", (aid, aid))
                tasks.reconcile(conn, {task_id})
            return jsonify(ok=True)
        entry = next((dict(e) for e in params.get("entries", []) if e["id"] == row["input_id"]),
                     {"id": row["input_id"], "anchor": aid})
        params.update(preview=False, entries=[entry])
        if action == "approve" and row["state"] == "approval":
            entry.update(approved=True, approval_task=task_id, source_id=row["input_id"])
            params["since"] = row["since"]
        elif action == "retry":
            entry.pop("work", None)
            entry.update(retry=task_id, source_id=row["input_id"])
            if data.get("work"):
                if data["work"] not in tasks.pending_for(task_id, row["input_id"]):
                    raise ValueError("该作品已处理")
                entry["work"] = data["work"]
        elif action == "verify":
            entry["force"] = True
            return job_link(tasks.launch("verify", params))
        elif action == "choose":
            if row["state"] != "ambiguous" or not any(
                    item["id"] == data.get("chosen") and not item.get("owner")
                    for item in json.loads(row["candidates"] or "[]")):
                raise ValueError("请选择当前任务显示的候选主页")
            entry.update(chosen=parse_id(data.get("chosen", "")), force=True)
            if task["kind"] == "verify":
                return job_link(tasks.launch("verify", params))
        elif action == "merge" and row["state"] == "ambiguous":
            pair = json.loads(row["candidates"] or "[]")
            chosen = next((item for item in pair if item.get("owner") and item["id"] == data.get("chosen")), None)
            primary = data.get("primary")
            if not chosen or primary not in (chosen["anchor"], chosen["owner"]):
                raise ValueError("请选择要保留设置的本地档案")
            secondary = chosen["owner"] if primary == chosen["anchor"] else chosen["anchor"]
            merge_archives(primary, secondary, data.get("folder", ""), chosen["id"])
            with db() as conn:
                conn.execute("""UPDATE ks_task_author SET author_id=?,state='registered',message=?,candidates=NULL
                                WHERE task_id=? AND input_id=?""",
                             (primary, "已关联两个本地档案", task_id, row["input_id"]))
                tasks.reconcile(conn, {task_id})
            return jsonify(ok=True, message="已关联。可从博主管理或召回继续检查。")
        elif action == "download" and row["state"] == "preview":
            params["since"] = row["since"]
        elif action == "baseline":
            params["since"] = since_param(data)
            if params["since"] is None:
                raise ValueError("请选择起点")
        else:
            raise ValueError("当前状态无法执行该操作")
        return job_link(tasks.launch("recall", params))

    @app.get("/identity")
    def ks_identity():
        with db() as conn:
            dead = conn.execute("""SELECT u.*,a.name,a.folder_path,i.profile_id FROM ks_unavailable u
                        LEFT JOIN authors a ON a.id=u.author_id LEFT JOIN ks_identity i ON i.author_id=u.author_id
                        ORDER BY u.checked_at DESC""").fetchall()
            blocked = conn.execute("SELECT id FROM ks_excluded ORDER BY id").fetchall()
        return render_template("ks_identity.html", dead=dead, blocked=blocked)

    @app.post("/api/library/exclusions")
    def ks_exclusions():
        data = request.get_json()
        value = parse_id(data.get("id", ""))
        with db() as conn:
            anchor, _, _, _ = identities(conn, value)
            if data.get("remove"):
                conn.execute("""DELETE FROM ks_excluded WHERE id=? OR id IN
                                (SELECT id FROM ks_alias WHERE author_id=? AND kind<>'historical')""", (value, anchor))
            else:
                conn.execute("INSERT OR IGNORE INTO ks_excluded VALUES (?)", (value,))
        return jsonify(ok=True)

    @app.get("/library/settings")
    def ks_settings():
        return render_template("ks_settings.html", root=str(archive_root()),
                               settings={key: legacy.get_config(key) for key in
                                         ("works_confirm_threshold", "liked_update_days", "tracking_update_days",
                                          "random_update_days", "random_update_account_id",
                                          "random_update_warmup_enabled", "random_update_warmup_count",
                                          "random_update_warmup_seconds", "random_update_auto_like",
                                          "random_update_like_min", "random_update_like_max",
                                          "random_update_auto_follow", "task_retention_days")},
                               **catalogue_data())

    @app.post("/api/library/settings")
    def ks_save():
        data = request.get_json()
        root = str(data.get("download_root", "")).strip()
        if not root or not Path(root).expanduser().is_absolute():
            raise ValueError("下载目录需要是本机绝对路径")
        threshold = config_int(data, "works_confirm_threshold", 400, 1, 1000000)
        days = config_int(data, "liked_update_days", 7, 1, 365)
        tracking_days = config_int(data, "tracking_update_days",
                                   legacy.get_config("tracking_update_days", "7"), 1, 365)
        random_days = config_int(data, "random_update_days",
                                 legacy.get_config("random_update_days", "30"), 1, 36500)
        account_id = str(data.get("random_update_account_id", "")).strip()
        if account_id:
            account_id = parse_id(account_id)
        warmup_enabled = bool(data.get("random_update_warmup_enabled"))
        warmup_count = config_int(data, "random_update_warmup_count", 2, 1, 20)
        warmup_seconds = config_int(data, "random_update_warmup_seconds", 20, 1, 600)
        auto_like = bool(data.get("random_update_auto_like"))
        like_min = config_int(data, "random_update_like_min", 1, 1, 20)
        like_max = config_int(data, "random_update_like_max", 2, like_min, 20)
        auto_follow = bool(data.get("random_update_auto_follow"))
        retention_days = config_int(data, "task_retention_days",
                                    legacy.get_config("task_retention_days", "30"), 0, 36500)
        legacy.set_config("download_root", root)
        legacy.set_config("works_confirm_threshold", threshold)
        legacy.set_config("liked_update_days", days)
        legacy.set_config("tracking_update_days", tracking_days)
        legacy.set_config("random_update_days", random_days)
        legacy.set_config("random_update_account_id", account_id)
        legacy.set_config("random_update_warmup_enabled", int(warmup_enabled))
        legacy.set_config("random_update_warmup_count", warmup_count)
        legacy.set_config("random_update_warmup_seconds", warmup_seconds)
        legacy.set_config("random_update_auto_like", int(auto_like))
        legacy.set_config("random_update_like_min", like_min)
        legacy.set_config("random_update_like_max", like_max)
        legacy.set_config("random_update_auto_follow", int(auto_follow))
        legacy.set_config("task_retention_days", retention_days)
        return jsonify(ok=True)
