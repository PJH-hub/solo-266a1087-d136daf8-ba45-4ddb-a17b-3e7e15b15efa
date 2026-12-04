"""SQLite 入账账本。

网关每完整受理一条上报流（一个 item）就写入一笔账，与是否向客户端
返回回执无关——旧网关扣住回执时，账仍然在，可供事后核对。

修复要点（单项提交失败不得污染账本 / 不得拖垮连接）：

- 每个 item 的 INSERT+COMMIT 是独立原子事务；提交失败一律先 ``ROLLBACK``，
  失败的 INSERT 不会留在未决事务里，因此**绝不会被下一笔成功写入顺带提交**
  （历史缺陷：commit 报 locked 后未回滚，下一条 record 的 commit 会把
  “已报失败”的那一项一起入账）。
- SQLite 短暂锁争用通过 ``busy_timeout`` + 有界重试限时等待；超过预算仍
  失败则抛出 :class:`LedgerCommitError`，由 h2 层给**该流**回明确的
  未入账回执。
- 账本表里只可能存在已成功 COMMIT 的记录；查询接口天然只返回已提交数据。
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

log = logging.getLogger("gateway.ledger")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger_entries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at     TEXT    NOT NULL,
    generation      TEXT    NOT NULL,
    batch_id        TEXT,
    item_id         TEXT,
    stream_id       INTEGER,
    body_bytes      INTEGER NOT NULL,
    body_sha256     TEXT    NOT NULL,
    body_text       TEXT,
    scenario_mode   TEXT,
    receipt_sent    INTEGER NOT NULL DEFAULT 0,
    detail          TEXT
);
CREATE INDEX IF NOT EXISTS idx_ledger_batch ON ledger_entries(batch_id);
CREATE INDEX IF NOT EXISTS idx_ledger_item  ON ledger_entries(item_id);
CREATE INDEX IF NOT EXISTS idx_ledger_gen   ON ledger_entries(generation);
"""

# SQLite 主错误码：5 = SQLITE_BUSY（库被其他连接锁住），
# 6 = SQLITE_LOCKED（表级锁，同一连接内的表锁冲突）。
_SQLITE_BUSY_CODES = {5, 6}


class LedgerCommitError(RuntimeError):
    """一笔入账在限时等待 + 重试后仍未能提交。

    ``committed`` 语义上恒为 False：调用方必须把该流视为“未入账”，
    可按原 item_id 安全重试。
    """

    def __init__(
        self,
        message: str,
        *,
        attempts: int = 1,
        retryable: bool = True,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.attempts = attempts
        self.retryable = retryable
        self.cause = cause

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_code": "LEDGER_COMMIT_FAILED",
            "attempts": self.attempts,
            "retryable": self.retryable,
            "committed": False,
            "message": str(self),
        }


def is_lock_contention(exc: BaseException) -> bool:
    """判断异常是否为可通过短暂等待解除的 SQLite 锁争用。"""
    if isinstance(exc, sqlite3.OperationalError):
        code = getattr(exc, "sqlite_errorcode", None)
        if code in _SQLITE_BUSY_CODES:
            return True
        text = str(exc).lower()
        if "database is locked" in text or "database table is locked" in text:
            return True
    return False


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + (
        f".{int(time.time() * 1000) % 1000:03d}Z"
    )


class Ledger:
    """线程安全的 SQLite 账本（h2 连接线程 + FastAPI 管理线程共用）。

    进程内所有写操作经 ``self._lock`` 串行化到同一条连接；跨连接/跨进程的
    锁争用由 ``busy_timeout_ms`` 与 :meth:`_commit_write` 的有界重试覆盖。
    """

    def __init__(
        self,
        db_path: str,
        generation: str,
        *,
        busy_timeout_ms: int = 5000,
        lock_retry_attempts: int = 3,
        lock_retry_delay: float = 0.05,
    ):
        self.generation = generation
        self.busy_timeout_ms = max(0, int(busy_timeout_ms))
        self.lock_retry_attempts = max(1, int(lock_retry_attempts))
        self.lock_retry_delay = max(0.0, float(lock_retry_delay))
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        # connect 的 timeout 即 SQLite busy timeout（秒）；下面再显式 PRAGMA
        # 一次，确保与参数一致。
        self._conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
            timeout=self.busy_timeout_ms / 1000.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    # ------------------------------------------------------------------ #
    # 底层写入：原子提交 + 锁争用限时重试 + 失败必回滚
    # ------------------------------------------------------------------ #
    def _rollback_quiet(self) -> None:
        try:
            self._conn.rollback()
        except sqlite3.Error:
            pass

    def _commit_write(
        self,
        label: str,
        sql: str,
        params: tuple[Any, ...],
        *,
        inject_commit_lock_failure: bool = False,
    ) -> int:
        """执行一条写语句并提交，返回 ``lastrowid``。

        锁争用时按 ``lock_retry_attempts`` 有界重试，每次失败先回滚，
        保证不会把失败语句的残留事务带给下一笔写入。
        """
        with self._lock:
            lastrowid: int | None = None
            for attempt in range(1, self.lock_retry_attempts + 1):
                try:
                    cur = self._conn.execute(sql, params)
                    lastrowid = cur.lastrowid
                    if inject_commit_lock_failure:
                        # 故障注入：模拟“INSERT 已执行、COMMIT 时遇到锁”。
                        raise sqlite3.OperationalError(
                            "database is locked: fault-injected commit failure"
                        )
                    self._conn.commit()
                    return int(lastrowid) if lastrowid is not None else 0
                except sqlite3.OperationalError as exc:
                    # 关键：无论重试与否，先撤销本尝试未提交的写入，
                    # 避免失败项残留在事务里被下一笔 commit 顺带入账。
                    self._rollback_quiet()
                    contended = is_lock_contention(exc)
                    if not contended or attempt >= self.lock_retry_attempts:
                        raise LedgerCommitError(
                            f"{label} 提交失败（共尝试 {attempt} 次）: {exc}",
                            attempts=attempt,
                            retryable=contended,
                            cause=exc,
                        ) from exc
                    delay = self.lock_retry_delay * attempt
                    log.warning(
                        "%s 遇到 SQLite 锁争用，%.3fs 后限时重试 (%s/%s): %s",
                        label,
                        delay,
                        attempt,
                        self.lock_retry_attempts,
                        exc,
                    )
                    time.sleep(delay)
                except sqlite3.Error as exc:
                    self._rollback_quiet()
                    raise LedgerCommitError(
                        f"{label} 提交失败: {exc}",
                        attempts=attempt,
                        retryable=False,
                        cause=exc,
                    ) from exc
            raise LedgerCommitError(f"{label} 提交失败：重试预算耗尽")  # pragma: no cover

    def record(
        self,
        *,
        batch_id: str | None,
        item_id: str | None,
        stream_id: int,
        body: bytes,
        mode: str,
        detail: dict[str, Any] | None = None,
        receipt_sent: bool = False,
        inject_commit_lock_failure: bool = False,
    ) -> dict[str, Any]:
        body_text = body.decode("utf-8", errors="replace")
        sha = hashlib.sha256(body).hexdigest()
        last_id = self._commit_write(
            f"ledger.record(item={item_id}, stream={stream_id})",
            """
            INSERT INTO ledger_entries
                (recorded_at, generation, batch_id, item_id, stream_id,
                 body_bytes, body_sha256, body_text, scenario_mode,
                 receipt_sent, detail)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                _now_iso(),
                self.generation,
                batch_id,
                item_id,
                stream_id,
                len(body),
                sha,
                body_text,
                mode,
                1 if receipt_sent else 0,
                json.dumps(detail, ensure_ascii=False) if detail is not None else None,
            ),
            inject_commit_lock_failure=inject_commit_lock_failure,
        )
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM ledger_entries WHERE id = ?", (last_id,)
            ).fetchone()
        if row is None:  # pragma: no cover - 防御
            raise LedgerCommitError(
                f"入账行 id={last_id} 提交后不可读", attempts=1, retryable=True
            )
        return dict(row)

    def mark_receipt_sent(self, ledger_id: int) -> None:
        """把回执已发标记置 1；失败只记录/抛出，由调用方决定是否影响流。"""
        self._commit_write(
            f"ledger.mark_receipt_sent(id={ledger_id})",
            "UPDATE ledger_entries SET receipt_sent = 1 WHERE id = ?",
            (ledger_id,),
        )

    def query(
        self,
        *,
        batch_id: str | None = None,
        item_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ledger_entries WHERE 1=1"
        params: list[Any] = []
        if batch_id:
            sql += " AND batch_id = ?"
            params.append(batch_id)
        if item_id:
            sql += " AND item_id = ?"
            params.append(item_id)
        sql += " ORDER BY id ASC LIMIT ?"
        params.append(max(1, min(int(limit), 2000)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self._conn.execute(
                "SELECT COUNT(*) AS c FROM ledger_entries"
            ).fetchone()["c"]
            by_mode = {
                r["scenario_mode"] or "unknown": r["c"]
                for r in self._conn.execute(
                    "SELECT scenario_mode, COUNT(*) AS c "
                    "FROM ledger_entries GROUP BY scenario_mode"
                ).fetchall()
            }
            receipts = self._conn.execute(
                "SELECT COUNT(*) AS c FROM ledger_entries WHERE receipt_sent = 1"
            ).fetchone()["c"]
            batches = [
                r["batch_id"]
                for r in self._conn.execute(
                    "SELECT DISTINCT batch_id FROM ledger_entries "
                    "WHERE batch_id IS NOT NULL ORDER BY batch_id"
                ).fetchall()
            ]
        return {
            "generation": self.generation,
            "total_entries": total,
            "receipts_sent": receipts,
            "receipts_withheld": total - receipts,
            "by_scenario_mode": by_mode,
            "batches": batches,
            "busy_timeout_ms": self.busy_timeout_ms,
            "lock_retry_attempts": self.lock_retry_attempts,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()
