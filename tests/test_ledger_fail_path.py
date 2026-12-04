"""ledger_fail 路径全链路测试：

- 同一条 h2 连接上一项入账提交失败 -> 该流收到明确 500 未入账回执；
- 连接不断、其他流按各自入账结果回 200；
- 账本只有已提交记录，失败项不残留、不被后续写入顺带带入；
- 故障复位后用相同 batch_id/item_id 重交成功；
- relay /api/v1/relay/run 首批结果逐项区分 ledger_submit_failed 与
  pending_verification。
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from relay_pkg.admin_client import AdminAPIError, admin_post
from relay_pkg.api import app
from relay_pkg.h2_session import H2ClientSession
from relay_pkg.models import RelayRequest, ScenarioSpec
from relay_pkg.orchestrator import run_relay


def _urls(req: RelayRequest, stack: dict) -> RelayRequest:
    return req.model_copy(
        update={
            "old_h2_url": stack["old_h2"],
            "new_h2_url": stack["new_h2"],
            "old_admin_url": stack["old_admin"],
            "new_admin_url": stack["new_admin"],
        }
    )


def _mixed_batch(batch_id: str, fail_index: int = 1) -> RelayRequest:
    return RelayRequest(
        batch_id=batch_id,
        budget_bytes=0,
        scenario=ScenarioSpec(mode="ledger_fail", fail_index=fail_index),
        items=[
            {"item_id": "lf-a", "body": "A" * 300},
            {"item_id": "lf-bad", "body": "B" * 500},
            {"item_id": "lf-c", "body": "C" * 700},
        ],
    )


def test_ledger_fail_mixed_batch_classifies_each_item(stack):
    batch = "pytest-LF-mixed"
    r = run_relay(_urls(_mixed_batch(batch), stack))

    assert r["ok"] is True
    assert r["scenario"] == "ledger_fail"
    assert r["status_counts"] == {
        "acknowledged": 2,
        "pending_verification": 0,
        "ledger_submit_failed": 1,
        "resent": 0,
        "budget_deferred": 0,
        "resend_failed": 0,
    }

    m = {it["item_id"]: it for it in r["items"]}
    # 同批成功项：正常 200 + ledger_id
    assert m["lf-a"]["status"] == "acknowledged"
    assert m["lf-a"]["original_stream_id"] == 1
    assert m["lf-a"]["receipt"]["http_status"] == 200
    assert isinstance(m["lf-a"]["receipt"]["body"]["ledger_id"], int)
    assert m["lf-c"]["status"] == "acknowledged"
    assert m["lf-c"]["original_stream_id"] == 5
    assert m["lf-c"]["receipt"]["http_status"] == 200

    # 失败项：明确的可重试未入账回执（HTTP 500 + committed=false）
    bad = m["lf-bad"]
    assert bad["original_stream_id"] == 3
    assert bad["status"] == "ledger_submit_failed"
    assert bad["retryable"] is True
    assert bad["classification_reason"] == "gateway_explicit_uncommitted_receipt"
    assert bad["receipt"]["http_status"] == 500
    body = bad["receipt"]["body"]
    assert body["committed"] is False
    assert body["ledger_status"] == "commit_failed"
    assert body["error_code"] == "LEDGER_COMMIT_FAILED"
    assert body["retryable"] is True
    assert bad["error"]  # 带错误信息

    # 连接没有断：无 GOAWAY、无断开原因，两个成功流都有 2xx
    oc = r["old_connection"]
    assert oc["goaway_received"] is False
    assert oc["goaway_last_stream_id"] is None
    assert oc["disconnect_reason"] is None
    assert oc["receipted_stream_ids"] == [1, 5]

    # 结构化可重试清单
    assert [f["item_id"] for f in r["retryable_failures"]] == ["lf-bad"]
    assert r["retryable_failures"][0]["original_stream_id"] == 3
    assert r["pending_verification"] == []

    # 账本核对：只显示已提交的 2 笔；失败项不存在；后续成功项正文独立
    rows = stack["old_ledger"].query(batch_id=batch)
    assert [(e["item_id"], e["stream_id"]) for e in rows] == [
        ("lf-a", 1),
        ("lf-c", 5),
    ]
    assert all(e["receipt_sent"] == 1 for e in rows)
    by_item = {e["item_id"]: e for e in rows}
    assert by_item["lf-a"]["body_bytes"] == 300
    assert by_item["lf-c"]["body_bytes"] == 700
    assert "lf-bad" not in by_item

    # 新网关不应有任何入账（ledger_fail 不走预算补送）
    assert stack["new_ledger"].query(batch_id=batch) == []


def test_ledger_fail_recovery_then_resubmit_same_batch(stack):
    batch = "pytest-LF-retry"
    r1 = run_relay(_urls(_mixed_batch(batch), stack))
    assert r1["status_counts"]["ledger_submit_failed"] == 1

    # 故障解除：经管理 API 复位（与示例脚本同一动作）
    reset = admin_post(stack["old_admin"], "/admin/fault/reset", {})
    assert reset["ok"] is True
    assert reset["armed"]["mode"] == "normal"

    # 用相同 batch_id / item_id / 正文重交失败项；arm_old_gateway=False，
    # 不再武装任何故障。
    retry_req = RelayRequest(
        batch_id=batch,
        budget_bytes=0,
        arm_old_gateway=False,
        scenario=ScenarioSpec(mode="normal"),
        items=[{"item_id": "lf-bad", "body": "B" * 500}],
    )
    r2 = run_relay(_urls(retry_req, stack))
    it = r2["items"][0]
    assert it["status"] == "acknowledged", r2
    assert it["receipt"]["http_status"] == 200
    assert isinstance(it["receipt"]["body"]["ledger_id"], int)

    # 账本最终 3 笔：首轮两个成功 + 重交的失败项；lf-bad 恰好一行
    rows = stack["old_ledger"].query(batch_id=batch)
    assert len(rows) == 3
    assert [e["item_id"] for e in rows].count("lf-bad") == 1
    bad_rows = [e for e in rows if e["item_id"] == "lf-bad"]
    assert bad_rows[0]["body_bytes"] == 500
    assert bad_rows[0]["receipt_sent"] == 1
    # 首轮失败没有留下任何“幽灵”行（id 连续语义上无 bad 的失败记录）
    assert sorted(e["stream_id"] for e in rows) == [1, 1, 5]


def test_h2_connection_stays_alive_after_one_stream_commit_failure(stack):
    """帧级直连：3 条流同连接，中间流 500，前后流 200，之后还能开新流。"""
    stack["old_fault"].arm(
        mode="ledger_fail",
        ledger_fail_item_id="direct-b",
        ledger_fail_stream_id=3,
    )
    sess = H2ClientSession(stack["old_h2"], read_timeout=8)
    sess.connect()
    try:
        for sid, iid, body in [
            (1, "direct-a", b"a" * 100),
            (3, "direct-b", b"b" * 200),
            (5, "direct-c", b"c" * 300),
        ]:
            sess.send_report(sid, body, item_id=iid, batch_id="direct-LF")
        out = sess.read_batch([1, 3, 5], max_seconds=15)

        assert out.disconnect_reason is None
        assert out.goaway_received is False
        assert {sid: out.receipts[sid].status for sid in (1, 3, 5)} == {
            1: 200,
            3: 500,
            5: 200,
        }
        assert all(out.receipts[sid].ended for sid in (1, 3, 5))
        bad_body = out.receipts[3].data.decode("utf-8")
        assert '"committed":false' in bad_body or '"committed": false' in bad_body

        # 同一连接上继续开第 4 条流（流号 7）并正常拿到回执
        sess.send_report(7, b"d" * 120, item_id="direct-d", batch_id="direct-LF")
        out2 = sess.read_batch([7], max_seconds=15)
        assert out2.receipts[7].status == 200
        assert out2.receipts[7].ended is True
        assert out2.disconnect_reason is None
    finally:
        sess.close()
        stack["old_fault"].reset()

    rows = stack["old_ledger"].query(batch_id="direct-LF")
    assert sorted((e["item_id"], e["stream_id"]) for e in rows) == [
        ("direct-a", 1),
        ("direct-c", 5),
        ("direct-d", 7),
    ]


def test_api_run_ledger_fail_endpoint(stack, monkeypatch):
    monkeypatch.setenv("OLD_H2_URL", stack["old_h2"])
    monkeypatch.setenv("NEW_H2_URL", stack["new_h2"])
    monkeypatch.setenv("OLD_ADMIN_URL", stack["old_admin"])
    monkeypatch.setenv("NEW_ADMIN_URL", stack["new_admin"])

    client = TestClient(app)
    resp = client.post(
        "/api/v1/relay/run",
        json={
            "batch_id": "api-LF",
            "budget_bytes": 0,
            "scenario": {"mode": "ledger_fail", "fail_index": 1},
            "items": [
                {"item_id": "api-a", "body": "a" * 200},
                {"item_id": "api-bad", "body": "b" * 200},
                {"item_id": "api-c", "body": "c" * 200},
            ],
        },
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    counts = data["status_counts"]
    assert counts["acknowledged"] == 2
    assert counts["ledger_submit_failed"] == 1
    assert counts["pending_verification"] == 0
    by_id = {it["item_id"]: it for it in data["items"]}
    assert by_id["api-bad"]["status"] == "ledger_submit_failed"
    assert by_id["api-bad"]["retryable"] is True
    assert len(data["retryable_failures"]) == 1

    # 复位后重交经同一 API 别名路径 /relay/run 也成功
    admin_post(stack["old_admin"], "/admin/fault/reset", {})
    r2 = client.post(
        "/relay/run",
        json={
            "batch_id": "api-LF",
            "budget_bytes": 0,
            "arm_old_gateway": False,
            "scenario": {"mode": "normal"},
            "items": [{"item_id": "api-bad", "body": "b" * 200}],
        },
    )
    assert r2.status_code == 200, r2.text
    assert r2.json()["items"][0]["status"] == "acknowledged"


def test_admin_arm_accepts_mode_aliases_and_rejects_unknown(stack):
    # 同义模式名 + fail_item_id/fail_index 别名都应归一到 ledger_fail
    out = admin_post(
        stack["old_admin"],
        "/admin/fault/arm",
        {"mode": "ledger_commit_failed", "fail_item_id": "alias-x", "fail_index": 2},
    )
    armed = out["armed"]
    assert armed["mode"] == "ledger_fail"
    assert armed["ledger_fail_item_id"] == "alias-x"
    assert armed["ledger_fail_stream_id"] == 5  # 2 * fail_index(2) + 1

    # 直接用 FaultState 归一化单测式覆盖其余别名
    assert stack["old_fault"].get()["mode"] == "ledger_fail"
    admin_post(stack["old_admin"], "/admin/fault/reset", {})

    # 未知模式 -> 管理端 400（admin_client 包装为 AdminAPIError）
    with pytest.raises(AdminAPIError) as ei:
        admin_post(stack["old_admin"], "/admin/fault/arm", {"mode": "not-a-mode"})
    assert "HTTP 400" in str(ei.value)
    admin_post(stack["old_admin"], "/admin/fault/reset", {})
