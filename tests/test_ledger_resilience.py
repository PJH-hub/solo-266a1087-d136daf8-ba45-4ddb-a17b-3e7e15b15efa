"""账本韧性测试：提交失败必回滚、失败项不随下一笔入账、锁争用限时等待。"""

from __future__ import annotations

import sqlite3
import threading
import time

import pytest

from gateway_pkg.ledger import Ledger, LedgerCommitError, is_lock_contention


def _external_rows(db_path: str) -> list[sqlite3.Row]:
    """用独立连接（模拟查账/外部审计）只看已提交数据。"""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(
            "SELECT id, batch_id, item_id, stream_id, body_text FROM ledger_entries "
            "ORDER BY id"
        ).fetchall()]
    finally:
        conn.close()


def test_injected_commit_failure_leaves_no_row_and_no_carryover(tmp_path):
    db = str(tmp_path / "ledger.db")
    led = Ledger(db, "old", lock_retry_attempts=3, lock_retry_delay=0.0)

    # 目标项：提交在重试预算内始终失败 ->  typed 未入账错误
    with pytest.raises(LedgerCommitError) as ei:
        led.record(
            batch_id="B1", item_id="bad-item", stream_id=3,
            body=b'{"item":"bad"}', mode="ledger_fail",
            inject_commit_lock_failure=True,
        )
    assert ei.value.retryable is True
    assert ei.value.attempts == 3
    assert is_lock_contention(ei.value.cause)

    # 账本（同一连接）查不到失败项；外部连接同样只看到已提交记录
    assert led.query(batch_id="B1") == []
    assert _external_rows(db) == []

    # 下一笔成功写入必须只包含它自己，不能顺带带上 bad-item
    good = led.record(
        batch_id="B1", item_id="good-item", stream_id=5,
        body=b'{"item":"good"}', mode="ledger_fail",
    )
    rows = led.query(batch_id="B1")
    assert [r["item_id"] for r in rows] == ["good-item"]
    assert rows[0]["id"] == good["id"]
    assert rows[0]["body_text"] == '{"item":"good"}'

    ext = _external_rows(db)
    assert [(r["item_id"], r["stream_id"]) for r in ext] == [("good-item", 5)]
    led.close()


def test_busy_timeout_pragma_applied(tmp_path):
    led = Ledger(str(tmp_path / "l.db"), "old", busy_timeout_ms=1234)
    got = led._conn.execute("PRAGMA busy_timeout").fetchone()[0]
    assert got == 1234
    led.close()


def test_brief_lock_contention_is_waited_out_and_commits(tmp_path):
    """另一个连接短暂持有写锁（~0.4s）：账本在 busy_timeout 内等待后成功。"""
    db = str(tmp_path / "lock.db")
    led = Ledger(db, "old", busy_timeout_ms=5000, lock_retry_attempts=2)

    holder_ready = threading.Event()

    def hold_lock() -> None:
        h = sqlite3.connect(db, timeout=0)
        try:
            h.execute("BEGIN IMMEDIATE")
            h.execute(
                "INSERT INTO ledger_entries (recorded_at, generation, "
                "body_bytes, body_sha256) VALUES ('t','probe',1,'x')"
            )
            holder_ready.set()
            # 持锁约 0.4 秒后自行提交释放，模拟短暂锁争用
            time.sleep(0.4)
            h.commit()
        finally:
            h.close()

    t = threading.Thread(target=hold_lock, name="lock-holder", daemon=True)
    t.start()
    assert holder_ready.wait(timeout=5)

    t0 = time.monotonic()
    row = led.record(
        batch_id="contend", item_id="after-lock", stream_id=1,
        body=b"ok", mode="normal",
    )
    elapsed = time.monotonic() - t0
    t.join(timeout=5)

    assert row["item_id"] == "after-lock"
    assert 0.2 < elapsed < 3.0  # 确实等待了锁释放，而不是立即失败/死等
    rows = led.query(batch_id="contend")
    assert [r["item_id"] for r in rows] == ["after-lock"]
    led.close()


def test_persistent_lock_exhausts_budget_then_next_write_is_clean(tmp_path):
    """锁持续超过等待预算 -> LedgerCommitError；锁解除后下一笔正常且无残留。"""
    db = str(tmp_path / "persist.db")
    led = Ledger(
        db, "old",
        busy_timeout_ms=120, lock_retry_attempts=2, lock_retry_delay=0.01,
    )

    holder_ready = threading.Event()
    done = threading.Event()

    def hold_long() -> None:
        h = sqlite3.connect(db, timeout=0)
        try:
            h.execute("BEGIN IMMEDIATE")
            holder_ready.set()
            done.wait(timeout=10)
            h.commit()
        finally:
            h.close()

    t = threading.Thread(target=hold_long, name="long-holder", daemon=True)
    t.start()
    assert holder_ready.wait(timeout=5)

    t0 = time.monotonic()
    with pytest.raises(LedgerCommitError) as ei:
        led.record(
            batch_id="B", item_id="doomed", stream_id=1,
            body=b"x", mode="normal",
        )
    failed_elapsed = time.monotonic() - t0
    assert ei.value.retryable is True
    assert ei.value.attempts == 2
    assert failed_elapsed < 3.0  # 有界等待，不会挂死

    # 失败后账本里没有 doomed 的残留
    assert led.query(batch_id="B") == []

    # 解除外部锁，下一笔成功
    done.set()
    t.join(timeout=5)
    row = led.record(
        batch_id="B", item_id="recovered", stream_id=3,
        body=b"y", mode="normal",
    )
    assert row["item_id"] == "recovered"
    assert [(r["item_id"]) for r in led.query(batch_id="B")] == ["recovered"]
    led.close()
