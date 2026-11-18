"""SQLite 登记 + 下游目录原子发布 + 启动一致性恢复。

设计要点
--------
* SQLite 是版本/行数登记的唯一真相源；下游目录中的 CSV 只是它的镜像。
* 发布在单个 ``BEGIN IMMEDIATE`` 事务内完成：先写同目录临时文件并 fsync，
  再 ``os.replace`` 原子改名（下游只会看到完整的旧文件或新文件），
  最后提交事务登记新版本。
* 提交后进程若在改名完成前崩溃：重启时按数据库登记重新生成 CSV，
  并清理遗留临时文件；登记里不存在的游离文件会被移入 quarantine 隔离。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone

from .validation import (
    format_concentration,
    render_csv,
    validate_receipt_csv,
)

LIVE_FILENAME = "published_results.csv"


class PublishConflictError(Exception):
    """确认发布时基线版本已过期，需要重新预览。"""


class ReceiptRejectedError(Exception):
    """回执校验失败（重复键/非法浓度等），整份拒绝，不改动既有报告。"""

    def __init__(self, errors: list[str]):
        super().__init__("；".join(errors))
        self.errors = errors


class VersionNotFoundError(Exception):
    """对账时选择的发布版本不存在。"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Storage:
    def __init__(self, data_dir: str, downstream_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.downstream_dir = os.path.abspath(downstream_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.downstream_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "wq_publish.db")
        self.live_path = os.path.join(self.downstream_dir, LIVE_FILENAME)
        self.quarantine_dir = os.path.join(self.data_dir, "quarantine")
        os.makedirs(self.quarantine_dir, exist_ok=True)
        # 回执接收顺序锁：同一进程内保证“先到达的先处理完”，
        # 慢的早传请求不可能被后到达的请求抢先落库（配合 BEGIN IMMEDIATE 事务）。
        self._receipt_lock = threading.Lock()
        self._init_db()
        self.recover()

    # ---------- 基础 ----------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=15000")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS registry (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_version INTEGER NOT NULL,
                    batch_no TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    published_at TEXT NOT NULL,
                    content_hash TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    version INTEGER NOT NULL,
                    batch_no TEXT NOT NULL,
                    sample_no TEXT NOT NULL,
                    analyte TEXT NOT NULL,
                    concentration REAL NOT NULL CHECK (concentration >= 0),
                    UNIQUE (version, sample_no, analyte)
                );
                CREATE INDEX IF NOT EXISTS idx_results_version
                    ON results(version);
                CREATE TABLE IF NOT EXISTS revision_sessions (
                    token TEXT PRIMARY KEY,
                    batch_no TEXT NOT NULL,
                    base_version INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('pending','published','obsolete','cancelled'))
                );
                CREATE TABLE IF NOT EXISTS event_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    detail TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS published_versions (
                    version INTEGER PRIMARY KEY,
                    batch_no TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    published_at TEXT NOT NULL,
                    content_hash TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reconciliation_reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    version INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    received_count INTEGER NOT NULL,
                    missing_count INTEGER NOT NULL,
                    extra_count INTEGER NOT NULL,
                    mismatch_count INTEGER NOT NULL,
                    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
                    filename TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE (version, seq)
                );
                CREATE INDEX IF NOT EXISTS idx_recon_version
                    ON reconciliation_reports(version);
                """
            )
            self._migrate(conn)

    def _migrate(self, conn: sqlite3.Connection) -> None:
        """老库升级：从 results/registry 回填 published_versions。"""
        has_versions = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='published_versions'"
        ).fetchone()
        if not has_versions:
            return
        existing = conn.execute("SELECT COUNT(*) AS n FROM published_versions").fetchone()
        if existing["n"] > 0:
            return
        # 以每个版本在 results 中的行数、registry 中保留的发布元信息回填
        reg = conn.execute("SELECT * FROM registry WHERE id = 1").fetchone()
        version_rows = conn.execute(
            "SELECT version, COUNT(*) AS n FROM results GROUP BY version"
        ).fetchall()
        for vr in version_rows:
            version = vr["version"]
            if reg is not None and version == reg["current_version"]:
                conn.execute(
                    "INSERT INTO published_versions(version, batch_no, row_count,"
                    " published_at, content_hash) VALUES (?,?,?,?,?)",
                    (version, reg["batch_no"], vr["n"], reg["published_at"],
                     reg["content_hash"]),
                )
            else:
                conn.execute(
                    "INSERT INTO published_versions(version, batch_no, row_count,"
                    " published_at, content_hash) VALUES (?,?,?,?,?)",
                    (version, f"v{version}（历史版本，迁移补登）", vr["n"],
                     _now(), ""),
                )

    def _log(self, conn: sqlite3.Connection, kind: str, detail: str) -> None:
        conn.execute(
            "INSERT INTO event_log(ts, kind, detail) VALUES (?,?,?)",
            (_now(), kind, detail),
        )

    def log(self, kind: str, detail: str) -> None:
        with self._connect() as conn:
            self._log(conn, kind, detail)

    # ---------- 启动恢复 ----------
    def recover(self) -> list[str]:
        """重启后核对下游文件与登记的一致性，返回本次恢复动作说明。"""
        actions: list[str] = []
        with self._connect() as conn:
            reg = conn.execute("SELECT * FROM registry WHERE id = 1").fetchone()

            # 1) 清理崩溃遗留的临时文件（可能只写了一半，绝不能被下游读到）
            for name in os.listdir(self.downstream_dir):
                if name.startswith(".tmp-publish-"):
                    path = os.path.join(self.downstream_dir, name)
                    try:
                        os.unlink(path)
                    except OSError:
                        pass
                    msg = f"清理遗留临时文件 downstream/{name}"
                    actions.append(msg)
                    self._log(conn, "recover", msg)

            # 2) 登记为空：正式文件（若存在）属于无登记游离文件，隔离并保留
            if reg is None:
                if os.path.exists(self.live_path):
                    dest = self._quarantine(LIVE_FILENAME)
                    msg = f"数据库无任何发布登记，将下游游离文件移入 {os.path.basename(dest)}"
                    actions.append(msg)
                    self._log(conn, "recover", msg)
                return actions

            expected_csv = self._render_version(conn, reg["current_version"])
            expected_hash = hashlib.sha256(expected_csv.encode("utf-8")).hexdigest()

            # 3) 文件缺失/哈希不符：以登记为准原子重建
            need_rewrite = True
            if os.path.exists(self.live_path):
                with open(self.live_path, "rb") as fh:
                    actual_hash = hashlib.sha256(fh.read()).hexdigest()
                need_rewrite = actual_hash != expected_hash

            if need_rewrite:
                self._atomic_write(expected_csv)
                msg = (
                    f"下游 CSV 与登记 v{reg['current_version']} 不一致，"
                    "已按数据库登记重建（恢复为完整新版本）"
                )
                actions.append(msg)
                self._log(conn, "recover", msg)
            else:
                self._log(
                    conn,
                    "recover",
                    f"启动核对通过：下游 CSV 与登记 v{reg['current_version']} 一致",
                )

            # 4) 同目录下游文件白名单：非登记文件一律隔离
            for name in os.listdir(self.downstream_dir):
                full = os.path.join(self.downstream_dir, name)
                if os.path.isfile(full) and name != LIVE_FILENAME:
                    dest = self._quarantine(name)
                    msg = f"下游目录存在未登记文件 {name}，已移入 {os.path.basename(dest)}"
                    actions.append(msg)
                    self._log(conn, "recover", msg)

            # 5) 超过 24 小时仍未确认的预览会话作废，避免无限期堆积
            cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat(
                timespec="seconds"
            )
            stale = conn.execute(
                "SELECT token FROM revision_sessions "
                "WHERE status='pending' AND created_at < ?",
                (cutoff,),
            ).fetchall()
            for s in stale:
                conn.execute(
                    "UPDATE revision_sessions SET status='obsolete' WHERE token=?",
                    (s["token"],),
                )
                self._log(
                    conn, "recover",
                    f"预览会话 {s['token'][:8]} 超过 24 小时未确认，已作废",
                )
        return actions

    def _quarantine(self, name: str) -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        dest = os.path.join(self.quarantine_dir, f"{stamp}-{name}")
        os.replace(os.path.join(self.downstream_dir, name), dest)
        return dest

    def _atomic_write(self, csv_text: str) -> None:
        """同目录临时文件 + fsync + 原子改名，保证下游只看到完整文件。"""
        tmp_path = os.path.join(
            self.downstream_dir, f".tmp-publish-{uuid.uuid4().hex}.csv"
        )
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
                fh.write(csv_text)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self.live_path)
            self._fsync_dir(self.downstream_dir)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    # ---------- 读 ----------
    def current_registry(self):
        with self._connect() as conn:
            return conn.execute("SELECT * FROM registry WHERE id = 1").fetchone()

    def current_rows(self) -> list[dict]:
        with self._connect() as conn:
            reg = conn.execute("SELECT * FROM registry WHERE id = 1").fetchone()
            if reg is None:
                return []
            return self._version_rows(conn, reg["current_version"])

    def _version_rows(self, conn: sqlite3.Connection, version: int) -> list[dict]:
        cur = conn.execute(
            "SELECT sample_no, analyte, concentration FROM results "
            "WHERE version = ? ORDER BY sample_no, analyte",
            (version,),
        )
        return [dict(r) for r in cur.fetchall()]

    def _render_version(self, conn: sqlite3.Connection, version: int) -> str:
        return render_csv(self._version_rows(conn, version))

    def recent_events(self, limit: int = 20):
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM event_log ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()

    def get_session(self, token: str):
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM revision_sessions WHERE token = ?", (token,)
            ).fetchone()
            if row is None:
                return None
            data = dict(row)
            data["rows"] = json.loads(data["payload"])
            return data

    def create_session(self, batch_no: str, base_version: int, rows: list[dict]) -> str:
        token = uuid.uuid4().hex
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO revision_sessions(token, batch_no, base_version, payload,"
                " created_at, status) VALUES (?,?,?,?,?,?)",
                (
                    token,
                    batch_no,
                    base_version,
                    json.dumps(rows, ensure_ascii=False),
                    _now(),
                    "pending",
                ),
            )
        return token

    def mark_obsolete(self, token: str, current_version: int) -> None:
        """预览在确认前已被其他发布超越：作废该会话，强制重新预览。"""
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE revision_sessions SET status='obsolete' "
                "WHERE token=? AND status='pending'",
                (token,),
            )
            if cur.rowcount:
                self._log(
                    conn, "conflict",
                    f"会话 {token[:8]} 已过期（当前 v{current_version}），"
                    "拒绝覆盖，需重新预览",
                )

    def cancel_session(self, token: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE revision_sessions SET status='cancelled' "
                "WHERE token=? AND status='pending'",
                (token,),
            )
            if cur.rowcount:
                self._log(conn, "cancel", f"放弃修订会话 {token[:8]}")
                return cur.rowcount > 0
        return False

    # ---------- 预览差异 ----------
    def preview_diff(self, new_rows: list[dict]) -> dict:
        """与当前已发布版本比对，返回 增/改/删/不变 四类差异。"""
        old = {(r["sample_no"], r["analyte"]): r["concentration"]
               for r in self.current_rows()}
        new = {(r["sample_no"], r["analyte"]): r["concentration"] for r in new_rows}
        inserts, updates, deletes, unchanged = [], [], [], []
        for key, val in new.items():
            if key not in old:
                inserts.append({"sample_no": key[0], "analyte": key[1], "new": val})
            elif old[key] != val:
                updates.append(
                    {"sample_no": key[0], "analyte": key[1],
                     "old": old[key], "new": val}
                )
            else:
                unchanged.append({"sample_no": key[0], "analyte": key[1], "value": val})
        for key, val in old.items():
            if key not in new:
                deletes.append({"sample_no": key[0], "analyte": key[1], "old": val})
        inserts.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        updates.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        deletes.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        unchanged.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        return {
            "inserts": inserts, "updates": updates,
            "deletes": deletes, "unchanged": unchanged,
        }

    # ---------- 确认发布（核心事务） ----------
    def publish(self, token: str) -> tuple[int, int]:
        """确认整批替换。返回 (新版本号, 行数)。

        并发控制：BEGIN IMMEDIATE 立即拿写锁，事务内再次核对会话基线版本，
        若期间已有别人发布（current_version > base_version），本会话作废，
        抛出 PublishConflictError，调用方须重新预览。
        """
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            session = conn.execute(
                "SELECT * FROM revision_sessions WHERE token=?", (token,)
            ).fetchone()
            if session is None:
                raise PublishConflictError("修订会话不存在或已失效，请重新上传预览")
            if session["status"] != "pending":
                label = {"published": "已发布", "obsolete": "已过期",
                         "cancelled": "已取消"}.get(session["status"], session["status"])
                raise PublishConflictError(f"该修订会话{label}，请重新上传预览")

            reg = conn.execute("SELECT * FROM registry WHERE id=1").fetchone()
            current_version = reg["current_version"] if reg else 0
            if session["base_version"] != current_version:
                conn.execute(
                    "UPDATE revision_sessions SET status='obsolete' WHERE token=?",
                    (token,),
                )
                self._log(
                    conn, "conflict",
                    f"会话 {token[:8]} 基于 v{session['base_version']} 发起，"
                    f"当前已为 v{current_version}，拒绝覆盖，需重新预览",
                )
                raise PublishConflictError(
                    f"版本已变化：您基于 v{session['base_version']} 预览，"
                    f"当前已是 v{current_version}，请重新预览后再发布"
                )

            rows = json.loads(session["payload"])
            new_version = current_version + 1
            csv_text = render_csv(rows)
            content_hash = hashlib.sha256(csv_text.encode("utf-8")).hexdigest()

            # 先原子替换文件（旧文件在 replace 前始终完整可用）
            self._atomic_write(csv_text)

            # 再落库登记；若此后进程崩溃，重启 recover() 以登记为准重建/核对
            conn.executemany(
                "INSERT INTO results(version, batch_no, sample_no, analyte, concentration)"
                " VALUES (?,?,?,?,?)",
                [
                    (new_version, session["batch_no"], r["sample_no"],
                     r["analyte"], r["concentration"])
                    for r in rows
                ],
            )
            conn.execute(
                "INSERT INTO registry(id, current_version, batch_no, row_count,"
                " published_at, content_hash) VALUES (1,?,?,?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET current_version=excluded.current_version,"
                " batch_no=excluded.batch_no, row_count=excluded.row_count,"
                " published_at=excluded.published_at, content_hash=excluded.content_hash",
                (new_version, session["batch_no"], len(rows), _now(), content_hash),
            )
            conn.execute(
                "INSERT INTO published_versions(version, batch_no, row_count,"
                " published_at, content_hash) VALUES (?,?,?,?,?)",
                (new_version, session["batch_no"], len(rows), _now(), content_hash),
            )
            conn.execute(
                "UPDATE revision_sessions SET status='published' WHERE token=?",
                (token,),
            )
            self._log(
                conn, "publish",
                f"发布 v{new_version}：批次 {session['batch_no']}，{len(rows)} 行，"
                f"sha256={content_hash[:12]}…",
            )
            return new_version, len(rows)

    # ---------- 下游接收对账 ----------
    def list_versions(self) -> list[sqlite3.Row]:
        """全部已发布版本（新→旧），并附带每版本最新对账状态。"""
        with self._connect() as conn:
            versions = conn.execute(
                "SELECT * FROM published_versions ORDER BY version DESC"
            ).fetchall()
            result = []
            for v in versions:
                item = dict(v)
                latest = self._latest_report_row(conn, v["version"])
                item["recon_complete"] = bool(latest["complete"]) if latest else None
                item["recon_report_id"] = latest["id"] if latest else None
                result.append(item)
            return result

    def version_info(self, version: int):
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM published_versions WHERE version = ?", (version,)
            ).fetchone()

    def version_rows(self, version: int) -> list[dict]:
        """指定发布版本留存的全部结果（对账基准，永不被回执修改）。"""
        with self._connect() as conn:
            return self._version_rows(conn, version)

    @staticmethod
    def _latest_report_row(conn: sqlite3.Connection, version: int):
        return conn.execute(
            "SELECT * FROM reconciliation_reports WHERE version = ? "
            "ORDER BY seq DESC LIMIT 1",
            (version,),
        ).fetchone()

    def latest_report(self, version: int):
        with self._connect() as conn:
            row = self._latest_report_row(conn, version)
            return self._report_to_dict(row) if row else None

    def list_reports(self, version: int) -> list[dict]:
        """同一版本的历次对账报告（新→旧），旧报告始终保留可查。"""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM reconciliation_reports WHERE version = ? "
                "ORDER BY seq DESC",
                (version,),
            ).fetchall()
            return [self._report_to_dict(r) for r in rows]

    def get_report(self, report_id: int):
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM reconciliation_reports WHERE id = ?", (report_id,)
            ).fetchone()
            return self._report_to_dict(row) if row else None

    @staticmethod
    def _report_to_dict(row: sqlite3.Row) -> dict:
        data = dict(row)
        data["detail"] = json.loads(data["detail"])
        data["complete"] = bool(data["complete"])
        return data

    @staticmethod
    def build_reconciliation(published_rows: list[dict],
                             received_rows: list[dict]) -> dict:
        """逐项比对留存结果与下游回执，返回漏收/多收/浓度不符三类记录。

        键为 (样本号, 检测项目)；received_rows 为空（仅表头回执）时，
        留存结果全部进入漏收。
        """
        published = {(r["sample_no"], r["analyte"]): r["concentration"]
                     for r in published_rows}
        received = {(r["sample_no"], r["analyte"]): r["concentration"]
                    for r in received_rows}
        missing, extra, mismatch = [], [], []
        for key, val in published.items():
            if key not in received:
                missing.append({"sample_no": key[0], "analyte": key[1],
                                "published": val})
            elif received[key] != val:
                mismatch.append({"sample_no": key[0], "analyte": key[1],
                                 "published": val, "received": received[key]})
        for key, val in received.items():
            if key not in published:
                extra.append({"sample_no": key[0], "analyte": key[1],
                              "received": val})
        missing.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        extra.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        mismatch.sort(key=lambda d: (d["sample_no"], d["analyte"]))
        return {"missing": missing, "extra": extra, "mismatch": mismatch}

    def save_reconciliation(self, version: int, raw_bytes: bytes,
                            filename: str) -> dict:
        """校验并保存一份对账报告，返回报告 dict。

        顺序与原子性：
        * 进程内 ``_receipt_lock`` 让回执按上传到达顺序串行处理——先到的请求
          即使处理更慢，也一定先于后到请求落库，后者不可能反向覆盖；
        * 落库在 ``BEGIN IMMEDIATE`` 单事务内完成，校验失败直接抛
          :class:`ReceiptRejectedError`，不写入任何报告、不改变上次完整报告；
        * 报告只追加（version+seq 唯一），“采齐”状态由该版本最新报告派生，
          重传回执不会删除旧报告。
        """
        # 先取顺序锁再做任何校验/写库，保证到达顺序即处理顺序
        with self._receipt_lock:
            rows, errors = validate_receipt_csv(raw_bytes)
            if errors:
                raise ReceiptRejectedError(errors)

            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                ver = conn.execute(
                    "SELECT * FROM published_versions WHERE version = ?",
                    (version,),
                ).fetchone()
                if ver is None:
                    raise VersionNotFoundError(f"发布版本 v{version} 不存在")

                published_rows = self._version_rows(conn, version)
                diff = self.build_reconciliation(published_rows, rows)
                complete = not (diff["missing"] or diff["extra"]
                                or diff["mismatch"])
                last = conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) AS m FROM reconciliation_reports "
                    "WHERE version = ?",
                    (version,),
                ).fetchone()
                seq = last["m"] + 1
                detail_json = json.dumps(diff, ensure_ascii=False)
                safe_name = os.path.basename(filename or "receipt.csv")[:255]
                cur = conn.execute(
                    "INSERT INTO reconciliation_reports(version, seq, received_count,"
                    " missing_count, extra_count, mismatch_count, complete, filename,"
                    " detail, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (version, seq, len(rows), len(diff["missing"]),
                     len(diff["extra"]), len(diff["mismatch"]),
                     1 if complete else 0, safe_name, detail_json, _now()),
                )
                report_id = cur.lastrowid
                self._log(
                    conn, "reconcile",
                    f"v{version} 第 {seq} 份回执 {safe_name}：接收 {len(rows)} 行，"
                    f"漏收 {len(diff['missing'])} / 多收 {len(diff['extra'])} / "
                    f"浓度不符 {len(diff['mismatch'])}，"
                    f"结论={'采齐' if complete else '未采齐'}",
                )
                row = conn.execute(
                    "SELECT * FROM reconciliation_reports WHERE id = ?", (report_id,)
                ).fetchone()
                return self._report_to_dict(row)

    # ---------- 页面辅助 ----------
    @staticmethod
    def display_concentration(value: float) -> str:
        return format_concentration(value)
