#!/usr/bin/env python3
"""可运行示例：同批有成功也有失败，故障解除后重交（主接口 /api/v1/relay/run）。

演示的修复路径（对应本次缺陷）：

  旧网关在 normal/正常收件状态下，同一 HTTP/2 连接上一批 4 项构建上报中，
  第 2 项（fail_index=1）的 SQLite 入账提交在限时等待 + 重试后仍失败。
  修复后：
    * 失败只影响该流——网关给它回明确的 HTTP 500「未入账」回执
      （body: committed=false, ledger_status=commit_failed, retryable=true）；
    * 同连接其他 3 项照常收到 200 + ledger_id；连接不中断、无 GOAWAY；
    * 旧网关账本只有 3 笔已提交记录，失败项无残留，也没有被后续写入顺带入账。

随后：
    * 调用旧网关 /admin/fault/reset 解除注入故障；
    * 用【相同 batch_id / item_id / 正文】只重交失败项（arm_old_gateway=false）；
    * 重交收到 200 + 新 ledger_id；查账该批次共 4 笔、每个 item_id 恰好一行。

前置：
    docker compose up --build            # 推荐（端口 18080/18444）
    或 bash scripts/run_local.sh         # 无 Docker 时本机三进程（端口相同）

用法：
    python3 examples/ledger_fail_demo.py
    python3 examples/ledger_fail_demo.py --base http://localhost:18080 \
        --old-admin http://localhost:18444 --fail-index 1

仅使用 Python 标准库；退出码 0 表示全部关键断言通过。
"""

from __future__ import annotations

import argparse
import json
import sys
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


def http_json(method: str, url: str, payload: dict | None = None,
              timeout: float = 40.0) -> tuple[int, dict]:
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


def line(char: str = "-", n: int = 84) -> None:
    print(char * n)


def make_body(item_id: str, target_bytes: int, seq: int) -> str:
    obj = {
        "report_type": "ci_build_result",
        "item_id": item_id,
        "build_id": f"build-{item_id}",
        "sequence": seq,
        "status": "success",
        "branch": "main",
        "commit": "97bbec7",
        "duration_ms": 1200 + seq * 137,
        "tests": {"total": 120 + seq * 7, "passed": 120 + seq * 7,
                  "failed": 0, "skipped": 2},
        "message": "ledger-fail recovery demo batch",
        "padding": "",
    }
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    current = len(body.encode("utf-8"))
    if current > target_bytes:
        raise ValueError(f"base body {current} > target {target_bytes}")
    obj["padding"] = "x" * (target_bytes - current)
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def ledger_rows(old_admin: str, batch_id: str) -> list[dict]:
    q = urllib.parse.urlencode({"batch_id": batch_id, "limit": 500})
    status, body = http_json("GET", f"{old_admin}/admin/ledger?{q}")
    if status != 200:
        raise RuntimeError(f"ledger query failed: HTTP {status} {body}")
    return body.get("entries", [])


def main() -> int:
    ap = argparse.ArgumentParser(description="入账失败隔离 + 故障解除重交示例")
    ap.add_argument("--base", default="http://localhost:18080", help="relay-api 地址")
    ap.add_argument("--old-admin", default="http://localhost:18444", help="旧网关 admin 地址")
    ap.add_argument("--batch-id", default=None, help="批次号（默认随机）")
    ap.add_argument("--fail-index", type=int, default=1,
                    help="注入入账失败的 item 下标（0 基，默认 1 = 第 2 项）")
    args = ap.parse_args()

    batch_id = args.batch_id or f"ledger-fail-demo-{uuid.uuid4().hex[:8]}"
    sizes = [512, 768, 1024, 640]
    item_ids = [f"lf-{i + 1:03d}" for i in range(len(sizes))]
    bodies = [make_body(iid, size, i + 1) for i, (iid, size) in
              enumerate(zip(item_ids, sizes))]
    fail_index = args.fail_index
    if not (0 <= fail_index < len(item_ids)):
        print(f"[FATAL] --fail-index 必须在 0..{len(item_ids) - 1}", file=sys.stderr)
        return 2
    fail_id = item_ids[fail_index]
    fail_sid = 2 * fail_index + 1
    success_sids = [2 * i + 1 for i in range(len(item_ids)) if i != fail_index]

    print("=" * 84)
    print("阶段 1：同批 4 项走同一条 h2 连接，武装 ledger_fail（命中第 "
          f"{fail_index + 1} 项 {fail_id}, 原流号 {fail_sid}）")
    print(f"  relay API : {args.base}/api/v1/relay/run")
    print(f"  old admin : {args.old_admin}")
    print(f"  batch_id  : {batch_id}")
    print("=" * 84)

    payload = {
        "batch_id": batch_id,
        "budget_bytes": 0,
        "arm_old_gateway": True,
        "scenario": {"mode": "ledger_fail", "fail_index": fail_index},
        "items": [
            {"item_id": iid, "body": body, "content_type": "application/json"}
            for iid, body in zip(item_ids, bodies)
        ],
    }
    status, r1 = http_json("POST", f"{args.base}/api/v1/relay/run", payload, timeout=60)
    if status != 200:
        print(f"[FATAL] /api/v1/relay/run 失败: HTTP {status}\n{json.dumps(r1, ensure_ascii=False, indent=2)}")
        print("请确认已启动: docker compose up --build 或 bash scripts/run_local.sh",
              file=sys.stderr)
        return 2

    check("阶段1 HTTP 200 且 ok=true", r1.get("ok") is True, str(r1)[:300])
    counts = r1.get("status_counts", {})
    expected_counts = {
        "acknowledged": len(item_ids) - 1,
        "pending_verification": 0,
        "ledger_submit_failed": 1,
        "resent": 0,
        "budget_deferred": 0,
        "resend_failed": 0,
    }
    check("逐项状态计数 3 acknowledged / 1 ledger_submit_failed",
          counts == expected_counts, json.dumps(counts, ensure_ascii=False))

    m = {it["item_id"]: it for it in r1["items"]}
    print("\n首批逐项结果：")
    for it in r1["items"]:
        tag = ""
        if it["status"] == "acknowledged":
            lid = it["receipt"]["body"].get("ledger_id") if it.get("receipt") else "?"
            tag = f"HTTP {it['receipt']['http_status']} ledger_id={lid}"
        elif it["status"] == "ledger_submit_failed":
            b = it["receipt"]["body"] if it.get("receipt") else {}
            tag = (f"HTTP {it['receipt']['http_status']} committed={b.get('committed')} "
                   f"retryable={b.get('retryable')} code={b.get('error_code')}")
        print(f"  stream={it['original_stream_id']:>2} {it['item_id']:<10} "
              f"{it['body_bytes']:>4}B  [{it['status']}] {it['status_zh']}  {tag}")
        if it.get("error"):
            print(f"      error: {it['error']}")

    for i, iid in enumerate(item_ids):
        it = m[iid]
        if i == fail_index:
            check(f"失败项 {iid} 分类为 ledger_submit_failed 且 retryable=true",
                  it["status"] == "ledger_submit_failed" and it.get("retryable") is True,
                  json.dumps(it, ensure_ascii=False)[:400])
            rec = it.get("receipt") or {}
            body = rec.get("body") or {}
            check("失败项收到明确未入账回执 HTTP 500 + committed=false",
                  rec.get("http_status") == 500 and body.get("committed") is False
                  and body.get("ledger_status") == "commit_failed",
                  json.dumps(rec, ensure_ascii=False)[:400])
        else:
            check(f"同连接成功项 {iid} 仍为 acknowledged(200)",
                  it["status"] == "acknowledged"
                  and it["receipt"]["http_status"] == 200
                  and isinstance(it["receipt"]["body"].get("ledger_id"), int),
                  json.dumps(it, ensure_ascii=False)[:300])

    oc = r1.get("old_connection", {})
    check("同一连接未断开：无 GOAWAY、disconnect_reason=null",
          oc.get("goaway_received") is False
          and oc.get("goaway_last_stream_id") is None
          and oc.get("disconnect_reason") is None,
          json.dumps(oc, ensure_ascii=False))
    check("同连接其他流按各自结果回执：receipted_stream_ids == 成功流号",
          oc.get("receipted_stream_ids") == success_sids,
          str(oc.get("receipted_stream_ids")))
    rf = r1.get("retryable_failures", [])
    check("retryable_failures 清单仅含失败项且带原流号",
          [f["item_id"] for f in rf] == [fail_id]
          and rf[0]["original_stream_id"] == fail_sid,
          json.dumps(rf, ensure_ascii=False))
    check("首批没有混入 pending_verification（区分两类失败）",
          r1.get("pending_verification") == [],
          json.dumps(r1.get("pending_verification"), ensure_ascii=False))

    print("\n阶段 1 后查旧网关账本（只应出现已提交的 3 笔）：")
    rows1 = ledger_rows(args.old_admin, batch_id)
    print(f"  账本记录数 = {len(rows1)}")
    for e in rows1:
        print(f"    ledger#{e['id']} item={e['item_id']} stream={e['stream_id']} "
              f"bytes={e['body_bytes']} mode={e['scenario_mode']} receipt_sent={e['receipt_sent']}")
    check("账本恰有 3 笔已提交记录", len(rows1) == len(item_ids) - 1,
          f"count={len(rows1)}")
    check("失败项不在账本中（无残留、未被后续写入带入）",
          all(e["item_id"] != fail_id for e in rows1),
          json.dumps([(e["item_id"], e["stream_id"]) for e in rows1], ensure_ascii=False))
    check("后续成功写入的正文各自独立（字节数匹配）",
          {e["item_id"]: e["body_bytes"] for e in rows1} ==
          {iid: len(body.encode("utf-8")) for iid, body in zip(item_ids, bodies)
           if iid != fail_id},
          json.dumps([(e["item_id"], e["body_bytes"]) for e in rows1]))

    # ------------------------------------------------------------------ #
    # 阶段 2：解除故障 -> 相同 batch/item 重交失败项
    # ------------------------------------------------------------------ #
    print("\n" + "=" * 84)
    print("阶段 2：POST /admin/fault/reset 解除注入故障，然后用相同 "
          f"batch_id/item_id 重交 {fail_id}")
    print("=" * 84)
    st, reset = http_json("POST", f"{args.old_admin}/admin/fault/reset", {})
    check("故障复位 HTTP 200 且 mode=normal",
          st == 200 and reset.get("armed", {}).get("mode") == "normal",
          f"status={st} body={json.dumps(reset, ensure_ascii=False)[:200]}")

    retry_payload = {
        "batch_id": batch_id,
        "budget_bytes": 0,
        "arm_old_gateway": False,  # 故障已由上面的 reset 解除，不再武装
        "scenario": {"mode": "normal"},
        "items": [{"item_id": fail_id, "body": bodies[fail_index],
                   "content_type": "application/json"}],
    }
    st2, r2 = http_json("POST", f"{args.base}/api/v1/relay/run", retry_payload, timeout=60)
    check("重交请求 HTTP 200", st2 == 200, f"status={st2} body={json.dumps(r2, ensure_ascii=False)[:400]}")
    if st2 == 200 and r2.get("items"):
        it2 = r2["items"][0]
        print(f"  重交结果: [{it2['status']}] {it2['status_zh']} "
              f"HTTP {it2['receipt']['http_status']} "
              f"ledger_id={it2['receipt']['body'].get('ledger_id')}")
        check("重交项收到 200 回执并拿到 ledger_id",
              it2["status"] == "acknowledged"
              and it2["receipt"]["http_status"] == 200
              and isinstance(it2["receipt"]["body"].get("ledger_id"), int),
              json.dumps(it2, ensure_ascii=False)[:400])

    print("\n阶段 2 后再查旧网关账本（该批次应共 4 笔，每个 item 恰好一行）：")
    rows2 = ledger_rows(args.old_admin, batch_id)
    print(f"  账本记录数 = {len(rows2)}")
    for e in rows2:
        print(f"    ledger#{e['id']} item={e['item_id']} stream={e['stream_id']} "
              f"bytes={e['body_bytes']} mode={e['scenario_mode']} receipt_sent={e['receipt_sent']}")
    check("重交后账本共 4 笔", len(rows2) == len(item_ids), f"count={len(rows2)}")
    id_counts: dict[str, int] = {}
    for e in rows2:
        id_counts[e["item_id"]] = id_counts.get(e["item_id"], 0) + 1
    check("每个 item_id 恰好一行（失败项仅由重交写入一次，无重复/携带）",
          all(id_counts.get(iid) == 1 for iid in item_ids)
          and id_counts.get(fail_id) == 1,
          json.dumps(id_counts, ensure_ascii=False))
    check("全部记录回执已发（receipt_sent=1）",
          all(e["receipt_sent"] == 1 for e in rows2),
          json.dumps([(e["item_id"], e["receipt_sent"]) for e in rows2]))

    print("\n" + "=" * 84)
    print(f"示例结果：{PASS} 通过 / {FAIL} 失败")
    if FAIL:
        print("失败断言：")
        for f in FAILURES:
            print(f"  - {f}")
        print("=" * 84)
        return 1
    print("同批成功/失败隔离、明确未入账回执、查账无携带、故障解除后重交均验证通过 ✅")
    print(f"批次 {batch_id} 的完整对账可复查: "
          f"{args.old_admin}/admin/ledger?batch_id={urllib.parse.quote(batch_id)}")
    print("=" * 84)
    return 0


if __name__ == "__main__":
    sys.exit(main())
