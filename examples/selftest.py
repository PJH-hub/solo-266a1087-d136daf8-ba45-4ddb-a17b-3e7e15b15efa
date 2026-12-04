#!/usr/bin/env python3
"""端到端自测：对已启动的联调栈（docker compose 或 scripts/run_local.sh）
执行关键功能断言，并核对网关入账记录。

只依赖 Python 标准库。退出码 0 = 全部通过。

用法：
  python3 examples/selftest.py
  python3 examples/selftest.py --api-base http://127.0.0.1:18080 \
      --old-admin http://127.0.0.1:18444 --new-admin http://127.0.0.1:18445
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  \033[32mPASS\033[0m  {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} {detail}")
        print(f"  \033[31mFAIL\033[0m  {name}  {detail}")


def http(method: str, url: str, payload: dict | None = None, timeout: float = 30.0):
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"detail": body}


def wait_healthy(base: str, path: str, timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            status, _ = http("GET", f"{base}{path}", timeout=3)
            if status == 200:
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    return False


def ledger(admin: str, batch_id: str) -> list[dict]:
    q = urllib.parse.urlencode({"batch_id": batch_id, "limit": 500})
    _, body = http("GET", f"{admin}/admin/ledger?{q}")
    return body.get("entries", [])


def item_map(result: dict) -> dict[str, dict]:
    return {it["item_id"]: it for it in result["items"]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api-base", default="http://localhost:18080")
    ap.add_argument("--old-admin", default="http://localhost:18444")
    ap.add_argument("--new-admin", default="http://localhost:18445")
    args = ap.parse_args()

    print(f"等待服务就绪: {args.api_base}")
    if not wait_healthy(args.api_base, "/healthz"):
        print(f"[FATAL] relay-api 不可用: {args.api_base}/healthz", file=sys.stderr)
        return 2
    if not wait_healthy(args.old_admin, "/healthz"):
        print(f"[FATAL] old gateway admin 不可用: {args.old_admin}", file=sys.stderr)
        return 2
    if not wait_healthy(args.new_admin, "/healthz"):
        print(f"[FATAL] new gateway admin 不可用: {args.new_admin}", file=sys.stderr)
        return 2
    print("服务全部就绪，开始断言。\n")

    # ------------------------------------------------------------------ #
    # A. hold_goaway + 预算 1200：3 待核对 / 1 补送 / 1 预算 deferred
    # ------------------------------------------------------------------ #
    print("[A] hold_goaway：扣回执 + GOAWAY(last=5)，预算 1200")
    batch_a = f"selftest-A-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST",
        f"{args.api_base}/api/v1/relay/demo",
        {
            "batch_id": batch_a,
            "budget_bytes": 1200,
            "scenario": "hold_goaway",
            "goaway_last_index": 2,
        },
    )
    check("A HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        oc = r["old_connection"]
        check("A 收到 GOAWAY", oc["goaway_received"] is True, str(oc))
        check("A GOAWAY last_stream_id == 5", oc["goaway_last_stream_id"] == 5,
              str(oc["goaway_last_stream_id"]))
        check("A 旧连接断开原因为 goaway/eof", oc["disconnect_reason"] in ("goaway", "eof"),
              str(oc["disconnect_reason"]))
        check("A build-001 流1 -> pending",
              m["build-001"]["original_stream_id"] == 1
              and m["build-001"]["status"] == "pending_verification"
              and m["build-001"]["classification_reason"]
              == "unconfirmed_stream_at_or_below_goaway_last",
              json.dumps(m["build-001"], ensure_ascii=False))
        check("A build-002 流3 -> pending",
              m["build-002"]["original_stream_id"] == 3
              and m["build-002"]["status"] == "pending_verification")
        check("A build-003 流5(==L) -> pending（边界）",
              m["build-003"]["original_stream_id"] == 5
              and m["build-003"]["status"] == "pending_verification",
              json.dumps(m["build-003"], ensure_ascii=False))
        check("A build-004 流7(>L,900B) -> resent",
              m["build-004"]["original_stream_id"] == 7
              and m["build-004"]["body_bytes"] == 900
              and m["build-004"]["status"] == "resent"
              and m["build-004"]["resend"]["stream_id"] == 1
              and m["build-004"]["resend"]["receipt_http_status"] == 200,
              json.dumps(m["build-004"], ensure_ascii=False))
        check("A build-005 流9(>L,1800B) -> budget_deferred",
              m["build-005"]["original_stream_id"] == 9
              and m["build-005"]["status"] == "budget_deferred"
              and m["build-005"]["remaining_budget_at_check"] == 300,
              json.dumps(m["build-005"], ensure_ascii=False))
        check("A resend_body_bytes == 900", r["resend_body_bytes"] == 900,
              f"got {r['resend_body_bytes']}")
        check("A 预算剩余 300", r["budget"]["remaining_bytes"] == 300,
              str(r["budget"]))
        check("A 状态计数 0/3/0/1/1/0",
              r["status_counts"] == {
                  "acknowledged": 0, "pending_verification": 3,
                  "ledger_submit_failed": 0,
                  "resent": 1, "budget_deferred": 1, "resend_failed": 0},
              str(r["status_counts"]))
        check("A deferred_for_ci 仅 build-005",
              [d["item_id"] for d in r["deferred_for_ci"]] == ["build-005"])
        check("A pending_verification 3 项",
              sorted(p["item_id"] for p in r["pending_verification"])
              == ["build-001", "build-002", "build-003"])

        old_rows = ledger(args.old_admin, batch_a)
        new_rows = ledger(args.new_admin, batch_a)
        check("A 旧网关入账恰好 3 笔（流1/3/5，回执扣住）",
              len(old_rows) == 3 and sorted(e["stream_id"] for e in old_rows) == [1, 3, 5]
              and all(e["receipt_sent"] == 0 for e in old_rows),
              json.dumps([(e["id"], e["item_id"], e["stream_id"], e["receipt_sent"]) for e in old_rows]))
        check("A 新网关入账恰好 1 笔（build-004 补送）",
              len(new_rows) == 1 and new_rows[0]["item_id"] == "build-004"
              and new_rows[0]["stream_id"] == 1,
              json.dumps([(e["id"], e["item_id"], e["stream_id"]) for e in new_rows]))
        check("A 新账包含原流号标记 x-resend-of-stream=7",
              any("\"x_resend_of_stream\": \"7\"" in (e.get("detail") or "") for e in new_rows),
              str([e.get("detail") for e in new_rows]))

    # ------------------------------------------------------------------ #
    # B. hold_goaway + 预算 4096：两个候选都补送，字节合计 2700
    # ------------------------------------------------------------------ #
    print("[B] hold_goaway：预算充足，流 7/9 全部补送")
    batch_b = f"selftest-B-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/demo",
        {"batch_id": batch_b, "budget_bytes": 4096,
         "scenario": "hold_goaway", "goaway_last_index": 2},
    )
    check("B HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("B build-004 resent (新流1)",
              m["build-004"]["status"] == "resent" and m["build-004"]["resend"]["stream_id"] == 1)
        check("B build-005 resent (新流3)",
              m["build-005"]["status"] == "resent" and m["build-005"]["resend"]["stream_id"] == 3
              and m["build-005"]["resend"]["body_bytes"] == 1800,
              json.dumps(m["build-005"].get("resend"), ensure_ascii=False))
        check("B resend_body_bytes == 2700", r["resend_body_bytes"] == 2700,
              f"got {r['resend_body_bytes']}")
        check("B 计数 pending=3 resent=2",
              r["status_counts"]["pending_verification"] == 3
              and r["status_counts"]["resent"] == 2
              and r["status_counts"]["budget_deferred"] == 0,
              str(r["status_counts"]))
        old_rows = ledger(args.old_admin, batch_b)
        new_rows = ledger(args.new_admin, batch_b)
        check("B 旧账 3 笔 / 新账 2 笔", len(old_rows) == 3 and len(new_rows) == 2,
              f"old={len(old_rows)} new={len(new_rows)}")

    # ------------------------------------------------------------------ #
    # C. disconnect：无 GOAWAY，未确认全部待核对；旧账可查
    # ------------------------------------------------------------------ #
    print("[C] disconnect：旧网关直接断开（无 GOAWAY）")
    batch_c = f"selftest-C-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/demo",
        {"batch_id": batch_c, "budget_bytes": 4096,
         "scenario": "disconnect", "drop_after_index": 1},
    )
    check("C HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        oc = r["old_connection"]
        check("C 未收到 GOAWAY", oc["goaway_received"] is False
              and oc["goaway_last_stream_id"] is None, str(oc))
        check("C 断开原因 reset/eof/timeout",
              oc["disconnect_reason"] in ("reset", "eof", "timeout"),
              str(oc["disconnect_reason"]))
        check("C 5 项全部 pending_verification 且原因 no_goaway",
              all(it["status"] == "pending_verification"
                  and it["classification_reason"] == "no_goaway_received"
                  for it in r["items"]),
              json.dumps([(i["item_id"], i["status"], i["classification_reason"])
                          for i in r["items"]], ensure_ascii=False))
        check("C resend_body_bytes == 0", r["resend_body_bytes"] == 0)
        check("C deferred 为空", r["deferred_for_ci"] == [])
        old_rows = ledger(args.old_admin, batch_c)
        check("C 旧网关已入账 2 笔（流1/3，断开前受理）但均无回执",
              len(old_rows) == 2 and sorted(e["stream_id"] for e in old_rows) == [1, 3]
              and all(e["receipt_sent"] == 0 for e in old_rows),
              json.dumps([(e["id"], e["item_id"], e["stream_id"]) for e in old_rows]))
        new_rows = ledger(args.new_admin, batch_c)
        check("C 新网关无该批次账（未补送）", len(new_rows) == 0, f"new={len(new_rows)}")

    # ------------------------------------------------------------------ #
    # D. normal：自定义批次，全部回执；预算 0 也不影响（无候选）
    # ------------------------------------------------------------------ #
    print("[D] normal：旧网关正常收件，全部保留回执结果")
    batch_d = f"selftest-D-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {
            "batch_id": batch_d,
            "budget_bytes": 0,
            "scenario": {"mode": "normal"},
            "items": [
                {"item_id": "custom-a", "body": "A" * 500},
                {"item_id": "custom-b", "body": "B" * 1000},
            ],
        },
    )
    check("D HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("D 两项均 acknowledged 且有 ledger_id",
              m["custom-a"]["status"] == "acknowledged"
              and m["custom-a"]["receipt"]["http_status"] == 200
              and isinstance(m["custom-a"]["receipt"]["body"].get("ledger_id"), int)
              and m["custom-b"]["status"] == "acknowledged",
              json.dumps(r["items"], ensure_ascii=False)[:800])
        check("D resend_body_bytes == 0", r["resend_body_bytes"] == 0)
        old_rows = ledger(args.old_admin, batch_d)
        check("D 旧账 2 笔且回执已发",
              len(old_rows) == 2 and all(e["receipt_sent"] == 1 for e in old_rows),
              json.dumps([(e["item_id"], e["receipt_sent"]) for e in old_rows]))

    # ------------------------------------------------------------------ #
    # E. 32 KiB 首批上限：32769 拒绝(400)，32768 放行
    # ------------------------------------------------------------------ #
    print("[E] 32 KiB 批次上限边界")
    batch_e1 = f"selftest-E1-{uuid.uuid4().hex[:8]}"
    status, body = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {"batch_id": batch_e1, "budget_bytes": 0,
         "scenario": {"mode": "normal"},
         "items": [{"item_id": "too-big", "body": "x" * 32769}]},
    )
    check("E1 32769 字节被拒 HTTP 400", status == 400, f"status={status} body={body}")

    batch_e2 = f"selftest-E2-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {"batch_id": batch_e2, "budget_bytes": 0,
         "scenario": {"mode": "normal"},
         "items": [{"item_id": "exact-32k", "body": "y" * 32768}]},
        timeout=40,
    )
    check("E2 恰好 32768 字节放行并 acknowledged",
          status == 200 and r.get("items", [{}])[0].get("status") == "acknowledged",
          f"status={status} body={json.dumps(r, ensure_ascii=False)[:400]}")

    # ------------------------------------------------------------------ #
    # F. 自定义 GOAWAY 边界 + 跳过装不下项继续装后面的小项
    #    3 项各 1000B；goaway_last_index=0 -> L=1；候选流 3/5；预算 1500
    #    流3(1000) 装下；流5(1000) 剩 500 装不下 -> deferred
    # ------------------------------------------------------------------ #
    print("[F] 自定义边界：L=流1，预算贪心")
    batch_f = f"selftest-F-{uuid.uuid4().hex[:8]}"
    status, r = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {
            "batch_id": batch_f,
            "budget_bytes": 1500,
            "scenario": {"mode": "hold_goaway", "goaway_last_index": 0},
            "items": [
                {"item_id": "f0", "body": "0" * 1000},
                {"item_id": "f1", "body": "1" * 1000},
                {"item_id": "f2", "body": "2" * 1000},
            ],
        },
    )
    check("F HTTP 200", status == 200, f"status={status} body={r}")
    if status == 200:
        m = item_map(r)
        check("F f0 流1==L -> pending", m["f0"]["status"] == "pending_verification",
              json.dumps(m["f0"], ensure_ascii=False)[:500])
        check("F f1 流3> L -> resent (新流1, 1000B)",
              m["f1"]["status"] == "resent" and m["f1"]["resend"]["stream_id"] == 1
              and r["resend_body_bytes"] == 1000,
              json.dumps(m["f1"], ensure_ascii=False)[:500])
        check("F f2 流5 -> budget_deferred",
              m["f2"]["status"] == "budget_deferred"
              and m["f2"]["remaining_budget_at_check"] == 500,
              json.dumps(m["f2"], ensure_ascii=False)[:500])

    # ------------------------------------------------------------------ #
    # G. 账本统计接口可查
    # ------------------------------------------------------------------ #
    print("[G] 网关统计接口")
    st, old_stats = http("GET", f"{args.old_admin}/admin/ledger/stats")
    check("G old stats 200 且有入账", st == 200 and old_stats.get("total_entries", 0) > 0,
          str(old_stats)[:300])
    st, new_stats = http("GET", f"{args.new_admin}/admin/ledger/stats")
    check("G new stats 200 且有入账", st == 200 and new_stats.get("total_entries", 0) > 0,
          str(new_stats)[:300])

    # ------------------------------------------------------------------ #
    # H. ledger_fail：同批有成功也有入账失败；失败流收到明确未入账回执、
    #    连接不断、其他流照常回执；账本无携带；复位后同 batch 重交成功。
    # ------------------------------------------------------------------ #
    print("[H] ledger_fail：单项提交失败隔离 + 明确未入账回执 + 故障解除重交")
    batch_h = f"selftest-H-{uuid.uuid4().hex[:8]}"
    h_items = [
        {"item_id": "h-a", "body": "A" * 256},
        {"item_id": "h-bad", "body": "B" * 420},
        {"item_id": "h-c", "body": "C" * 640},
        {"item_id": "h-d", "body": "D" * 300},
    ]
    status, rh = http(
        "POST", f"{args.api_base}/api/v1/relay/run",
        {
            "batch_id": batch_h,
            "budget_bytes": 0,
            "arm_old_gateway": True,
            "scenario": {"mode": "ledger_fail", "fail_index": 1},
            "items": h_items,
        },
        timeout=60,
    )
    check("H1 首批 ledger_fail HTTP 200", status == 200,
          f"status={status} body={json.dumps(rh, ensure_ascii=False)[:400]}")
    if status == 200:
        mh = item_map(rh)
        check("H2 计数 3 acknowledged / 1 ledger_submit_failed / 0 pending",
              rh["status_counts"] == {
                  "acknowledged": 3, "pending_verification": 0,
                  "ledger_submit_failed": 1, "resent": 0,
                  "budget_deferred": 0, "resend_failed": 0},
              str(rh["status_counts"]))
        check("H3 成功项 h-a/h-c/h-d 均 200 且有 ledger_id（流 1/5/7）",
              all(mh[i]["status"] == "acknowledged"
                  and mh[i]["receipt"]["http_status"] == 200
                  and isinstance(mh[i]["receipt"]["body"].get("ledger_id"), int)
                  for i in ("h-a", "h-c", "h-d"))
              and [mh[i]["original_stream_id"] for i in ("h-a", "h-c", "h-d")] == [1, 5, 7],
              json.dumps({k: mh[k]["status"] for k in mh}, ensure_ascii=False))
        bad = mh["h-bad"]
        check("H4 失败项 h-bad(流3) -> ledger_submit_failed 且 retryable=true",
              bad["original_stream_id"] == 3
              and bad["status"] == "ledger_submit_failed"
              and bad["retryable"] is True
              and bad["classification_reason"]
              == "gateway_explicit_uncommitted_receipt",
              json.dumps(bad, ensure_ascii=False)[:500])
        rb = bad.get("receipt") or {}
        rbody = rb.get("body") or {}
        check("H5 失败流收到 HTTP 500 明确未入账回执(committed=false)",
              rb.get("http_status") == 500
              and rbody.get("committed") is False
              and rbody.get("ledger_status") == "commit_failed"
              and rbody.get("error_code") == "LEDGER_COMMIT_FAILED"
              and rbody.get("retryable") is True,
              json.dumps(rb, ensure_ascii=False)[:500])
        och = rh["old_connection"]
        check("H6 同一连接未断开（无 GOAWAY / disconnect_reason=null）",
              och["goaway_received"] is False
              and och["goaway_last_stream_id"] is None
              and och["disconnect_reason"] is None
              and och["receipted_stream_ids"] == [1, 5, 7],
              json.dumps(och, ensure_ascii=False))
        check("H7 retryable_failures 仅 h-bad；pending_verification 为空（两类可区分）",
              [f["item_id"] for f in rh["retryable_failures"]] == ["h-bad"]
              and rh["pending_verification"] == [],
              json.dumps({"rf": rh["retryable_failures"],
                          "pv": rh["pending_verification"]}, ensure_ascii=False))

        rows_h1 = ledger(args.old_admin, batch_h)
        check("H8 旧账首轮恰 3 笔已提交（h-a/h-c/h-d），失败项无残留",
              len(rows_h1) == 3
              and sorted(e["item_id"] for e in rows_h1) == ["h-a", "h-c", "h-d"]
              and all(e["receipt_sent"] == 1 for e in rows_h1),
              json.dumps([(e["id"], e["item_id"], e["stream_id"]) for e in rows_h1]))
        check("H9 后续成功写入未携带失败项（各行正文字节独立）",
              {e["item_id"]: e["body_bytes"] for e in rows_h1} ==
              {"h-a": 256, "h-c": 640, "h-d": 300},
              json.dumps([(e["item_id"], e["body_bytes"]) for e in rows_h1]))

        # 故障解除（管理端复位）
        rst, reset_body = http("POST", f"{args.old_admin}/admin/fault/reset", {})
        check("H10 旧网关故障复位 mode=normal",
              rst == 200 and reset_body.get("armed", {}).get("mode") == "normal",
              f"status={rst} body={reset_body}")

        # 相同 batch_id/item_id/正文重交失败项，不再武装故障
        st2, rh2 = http(
            "POST", f"{args.api_base}/api/v1/relay/run",
            {
                "batch_id": batch_h,
                "budget_bytes": 0,
                "arm_old_gateway": False,
                "scenario": {"mode": "normal"},
                "items": [{"item_id": "h-bad", "body": "B" * 420}],
            },
            timeout=60,
        )
        check("H11 故障解除后重交 h-bad HTTP 200 且 acknowledged",
              st2 == 200 and rh2.get("items", [{}])[0].get("status") == "acknowledged"
              and rh2["items"][0]["receipt"]["http_status"] == 200
              and isinstance(rh2["items"][0]["receipt"]["body"].get("ledger_id"), int),
              f"status={st2} body={json.dumps(rh2, ensure_ascii=False)[:400]}")

        rows_h2 = ledger(args.old_admin, batch_h)
        counts_h: dict[str, int] = {}
        for e in rows_h2:
            counts_h[e["item_id"]] = counts_h.get(e["item_id"], 0) + 1
        check("H12 重交后该批次 4 笔、每个 item 恰好一行（无重复/无携带）",
              len(rows_h2) == 4
              and all(counts_h.get(i) == 1 for i in ("h-a", "h-bad", "h-c", "h-d"))
              and all(e["receipt_sent"] == 1 for e in rows_h2),
              json.dumps([(e["id"], e["item_id"], e["stream_id"], e["receipt_sent"])
                          for e in rows_h2]))

    print("\n" + "=" * 70)
    print(f"自测结果: {PASS} 通过, {FAIL} 失败")
    if FAIL:
        print("失败项:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("全部关键功能断言通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
