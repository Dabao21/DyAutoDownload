"""Preview or repair Kuaishou task-author states after a risk-control run.

The default mode is read-only. Pass --apply to create a SQLite backup and
mark failed author cards in the selected task-position range as complete.
"""

import argparse
import sqlite3
from datetime import datetime
from pathlib import Path
from urllib.parse import quote


RESUMABLE_STATES = ("interrupted", "failed", "running", "waiting")


def connect(path, *, readonly=False):
    if readonly:
        uri_path = quote(path.resolve().as_posix(), safe="/:\\")
        uri = f"file:{uri_path}?mode=ro"
        return sqlite3.connect(uri, uri=True, timeout=30)
    return sqlite3.connect(path, timeout=30)


def backup_database(database_path):
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = database_path.with_name(
        f"{database_path.stem}.before_task_repair_{stamp}{database_path.suffix or '.db'}"
    )
    if backup_path.exists():
        raise FileExistsError(f"备份文件已存在：{backup_path}")

    with connect(database_path) as source:
        with sqlite3.connect(backup_path) as backup:
            source.backup(backup)
    return backup_path


def main():
    parser = argparse.ArgumentParser(
        description="修复快手任务中被风控失败状态覆盖的作者卡片"
    )
    parser.add_argument("--db", type=Path, default=Path("ks_manager.db"),
                        help="数据库路径，默认是当前目录下的 ks_manager.db")
    parser.add_argument("--task-id", type=int, default=8, help="任务 ID，默认 8")
    parser.add_argument("--start-position", type=int, default=94,
                        help="修复范围起始点赞位次，默认 94")
    parser.add_argument("--end-position", type=int, default=117,
                        help="修复范围结束点赞位次，默认 117")
    parser.add_argument("--apply", action="store_true",
                        help="创建数据库备份后执行修复，未指定时只预览")
    args = parser.parse_args()

    database_path = args.db.expanduser().resolve()
    if not database_path.is_file():
        parser.error(f"数据库文件不存在：{database_path}")
    if args.start_position < 1 or args.end_position < args.start_position:
        parser.error("点赞位次范围无效")

    with connect(database_path, readonly=True) as conn:
        conn.row_factory = sqlite3.Row
        task = conn.execute("SELECT * FROM ks_task WHERE id=?", (args.task_id,)).fetchone()
        if task is None:
            parser.error(f"找不到任务 #{args.task_id}")
        cards = conn.execute(
            """SELECT input_id,name,position,state,found,completed,target,message
               FROM ks_task_author
               WHERE task_id=? AND position BETWEEN ? AND ?
               ORDER BY position,rowid""",
            (args.task_id, args.start_position, args.end_position),
        ).fetchall()
        failed_cards = [card for card in cards if card["state"] == "failed"]

    print(f"数据库：{database_path}")
    print(f"任务：#{args.task_id}，当前状态 {task['state']}")
    print(f"修复范围：点赞位次 {args.start_position}–{args.end_position}")
    print(f"范围内作者卡片：{len(cards)}，当前失败：{len(failed_cards)}")
    for card in cards:
        print(
            f"  {card['position']:>4}  {card['input_id']}  {card['name'] or ''}  "
            f"{card['state']}  {card['completed']}/{card['target']}"
        )

    if not args.apply:
        print("预览模式，没有修改数据库。确认范围正确后添加 --apply 执行。")
        return
    if not failed_cards:
        print("范围内没有失败卡片，无需修复。")
        return

    backup_path = backup_database(database_path)
    print(f"已创建数据库备份：{backup_path}")

    stamp = datetime.now().isoformat(timespec="seconds")
    with connect(database_path) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """UPDATE ks_task_author
                   SET state='complete', message='已完成（历史状态不可恢复，按用户确认修复）'
                   WHERE task_id=? AND position BETWEEN ? AND ? AND state='failed'""",
                (args.task_id, args.start_position, args.end_position),
            )
            next_author = conn.execute(
                """SELECT input_id,position,state FROM ks_task_author
                   WHERE task_id=? AND state IN (?,?,?,?)
                   ORDER BY COALESCE(position,2147483647),rowid LIMIT 1""",
                (args.task_id, *RESUMABLE_STATES),
            ).fetchone()

            if next_author:
                checkpoint_id = next_author["input_id"]
                checkpoint_position = next_author["position"]
                checkpoint_state = "processing"
            else:
                checkpoint_id = None
                checkpoint_position = None
                checkpoint_state = None

            conn.execute(
                """UPDATE ks_task
                   SET state='interrupted',ended_at=?,checkpoint_input_id=?,
                       checkpoint_position=?,checkpoint_index=NULL,checkpoint_state=?,
                       checkpoint_updated_at=?
                   WHERE id=?""",
                (stamp, checkpoint_id, checkpoint_position, checkpoint_state, stamp, args.task_id),
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise

    print(f"已将 {len(failed_cards)} 张失败卡片设为完成，原 found/completed/target 数值已保留。")
    if next_author:
        print(
            f"任务状态已设为中断，继续时应从博主 ID {next_author['input_id']} "
            f"（记录位次 {next_author['position']}）恢复。"
        )
    else:
        print("任务状态已设为中断，数据库中没有失败或中断作者可作为恢复目标。")


if __name__ == "__main__":
    main()
