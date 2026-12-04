# CI HTTP/2 构建结果换版断连：安全补送联调环境

CI 经 HTTP/2（h2c）向本地网关上报构建结果。网关换版断连后，需要依据
**回执**、**GOAWAY 的 last stream id** 与**调用方设定的正文字节预算**，
判断每一项能否安全补送，并把“装不下”的项单列给 CI 后续补交。

本仓库用 **FastAPI + h2** 实现整套联调 API 与带入账账本的本地网关，
提供 Docker Compose 一键启动和可直接运行的 API 示例 / 自测脚本。

---

## 1. 需求规则 → 实现映射

| 需求 | 实现 |
| --- | --- |
| CI 经 HTTP/2 上报，一批正文合计 ≤ 32 KiB，先走同一条连接 | 联调 API 对首批 `sum(len(body.encode()))` 做 `32768` 校验；整批在**一条** h2 连接上按顺序开流（客户端流号 `1,3,5,…`） |
| 网关每受理一项就入账一笔 | 网关 h2 服务每完整收到一条流（END_STREAM）即向 SQLite `ledger_entries` 写一笔，与是否回回执无关 |
| 旧网关可扣住回执再发 GOAWAY 并断开 | 故障模式 `hold_goaway`：入账但不发任何回执，处理到 `goaway_last_stream_id` 对应流后发 `GOAWAY(last_stream_id=…, NO_ERROR)` 并关闭 |
| 旧网关也可直接断开 | 故障模式 `disconnect`：入账到 `drop_after_stream_id` 对应流后，`SO_LINGER=0` 硬关闭（RST/EOF），**不发 GOAWAY** |
| 新连接正常收件 | `gateway-new` 为 normal 网关；补送只发往新网关的一条新连接 |
| 已收到回执的保留结果 | 收到 2xx 且流正常结束 → `acknowledged`，携带回执 HTTP 状态与网关 `ledger_id` |
| 未确认且流号 > GOAWAY 最后流号才可补送，其他标待核对 | 严格判定 `original_stream_id > goaway_last_stream_id` → 可补送候选；`≤`（含相等边界）→ `pending_verification`，原因 `unconfirmed_stream_at_or_below_goaway_last` |
| 没收到 GOAWAY 时未确认全列待核对 | `goaway_last_stream_id is None`（EOF/RST/超时/协议错误）→ 全部 `pending_verification`，原因 `no_goaway_received` |
| 按调用方正文字节预算走新连接补送；装不下的单列；能装下的继续送 | 候选按原流序做预算装箱（默认 `greedy_skip`）；选中项在**一条新连接**上补送；装不下的进 `deferred_for_ci`；返回 `resend_body_bytes` |
| 返回各项原流号和状态、实际补送正文字节数 | 响应 `items[].original_stream_id / status` 与顶层 `resend_body_bytes`（以新连接 2xx 回执确认的正文合计为准） |
| Docker Compose 启动 + 可运行 API 示例 | `docker-compose.yml`（3 服务）+ `examples/demo.py`、`examples/curl_demo.sh`、`examples/selftest.py` |
| **单项入账提交失败不得断开整条 h2 连接**（本次修复） | `h2_server._complete_stream` 对每流的 `ledger.record` 做隔离捕获：提交失败只给**该流**回 HTTP 500 未入账回执；连接事件循环另有兜底，单流/单事件异常不再杀死连接线程；同连接其他流仍按各自提交结果回 200/500 |
| **SQLite 短暂锁争用限时等待**（本次修复） | `ledger.Ledger` 连接设 `timeout` + `PRAGMA busy_timeout`（默认 5000ms），`_commit_write` 对 `SQLITE_BUSY/LOCKED` 有界重试（默认 3 次、递增退避） |
| **最终未提交必须有明确未入账回执**（本次修复） | 重试耗尽抛 `LedgerCommitError`；网关回 `500 {ok:false, committed:false, ledger_status:"commit_failed", error_code:"LEDGER_COMMIT_FAILED", retryable:true, attempts}`，响应头 `x-ledger-committed:0 / x-retryable:1` |
| **失败项不得随下一笔入账；查账只见已提交**（本次修复） | 每次写失败立即 `ROLLBACK`，失败 INSERT 不残留未决事务；每 item 独立 INSERT+COMMIT；账本表只含成功提交行，管理端查询天然只显示已提交记录 |
| **首批结果逐项区分可重试入账失败 vs 无回执待核对**（本次修复） | relay 新增状态 `ledger_submit_failed`（原因码 `gateway_explicit_uncommitted_receipt`）与顶层 `retryable_failures`；只有拿不到完整回执才走 `pending_verification` 判定 |
| **Compose + 可运行 `/api/v1/relay/run` 示例：同批成败混合、故障解除后重交**（本次新增） | 新故障模式 `ledger_fail`（`fail_index`/`fail_item_id` 选中目标项）；`examples/ledger_fail_demo.py` 标准库两步演示（首轮 3 成 1 败 → 查账 → `/admin/fault/reset` → 同 `batch_id/item_id` 重交 → 再查账 4 笔各一行）；`curl_demo.sh` 第 8/9 段；selftest H 组 12 项断言 |

### 单项状态码（稳定契约，CI 可按字符串判断）

| status | 含义 |
| --- | --- |
| `acknowledged` | 首连接已收到 2xx 回执，结果保留，不参与补送 |
| `pending_verification` | 待核对：无 GOAWAY，或流号 ≤ GOAWAY last；**没有收到任何回执**，**不会自动补送**（旧网关可能已入账） |
| `ledger_submit_failed` | **可重试的入账失败**：网关在该流上回了明确的未入账回执（HTTP 500 + `committed=false`/`ledger_status=commit_failed`/`retryable=true`），账本中确定无记录；故障解除后可用相同 `batch_id/item_id` 重交 |
| `resent` | 流号大于 GOAWAY last、预算装下，已在新连接补送并收到新回执 |
| `budget_deferred` | 可安全补送但超出调用方预算，单列 `deferred_for_ci` 供 CI 补交 |
| `resend_failed` | 已尝试新连接补送但未拿到回执/连接失败，需重试或核对 |

> `ledger_submit_failed` 与 `pending_verification` 是两类本质不同的结果：
> 前者有网关的**明确未入账回执**（提交已确定失败、可安全重试）；
> 后者是**无回执**（连接断开/超时/GOAWAY 边界，旧网关可能已入账，必须先查账核对）。
> 每个 item 还带布尔字段 `retryable`；顶层 `retryable_failures` 是前者的结构化清单。

---

## 2. 架构与端口

```
                         Docker Compose / 本地进程
┌──────────────────────────────┐
│  CI / 示例脚本 / 自测          │
│  examples/demo.py             │
│  examples/curl_demo.sh        │
│  examples/selftest.py         │
└───────────────┬──────────────┘
                │ HTTP/JSON
                ▼
┌──────────────────────────────┐        h2c (一条连接, 流 1/3/5/…)
│  relay-api  FastAPI :8080    │ ───────────────────────────────► ┌─────────────────────┐
│  /api/v1/relay/run           │                                   │ gateway-old (旧版)   │
│  h2 客户端：判定+预算+补送     │                                   │  h2  :8443 (宿主18443)│
└───────┬──────────────┬───────┘                                   │  admin:8444 (宿主18444)│
        │ admin HTTP   │ h2c 新连接（补送）                         │  SQLite ledger-old   │
        │ 武装故障/查账  ▼                                           │  故障注入 hold/disconnect│
        │        ┌──────────────────────────────────────────► ┌─────┴─────────────────────┐
        │        │                                             │ gateway-new (新版, normal) │
        └────────┴──────────────────────────────────────────► │  h2  :8443 (宿主18446)     │
                 admin 查询/代理 ◄─────────────────────────────│  admin:8444 (宿主18445)     │
                                                              │  SQLite ledger-new         │
                                                              └────────────────────────────┘
```

| 服务 | 容器内端口 | 宿主机端口 | 说明 |
| --- | --- | --- | --- |
| `relay-api` | 8080 | **18080** | 联调 API（FastAPI，Swagger：`http://localhost:18080/docs`） |
| `gateway-old` h2 | 8443 | **18443** | 旧网关 HTTP/2 h2c 上报口（curl 需 `--http2-prior-knowledge`） |
| `gateway-old` admin | 8444 | **18444** | 旧网关入账查询 + 故障注入（FastAPI） |
| `gateway-new` h2 | 8443 | **18446** | 新网关 h2c 补送目标 |
| `gateway-new` admin | 8444 | **18445** | 新网关入账查询 |

> 联调环境使用 **h2c 明文 HTTP/2（prior knowledge）**，不做 TLS，便于本地脚本与 curl 直连；生产链路应替换为 TLS/ALPN。

---

## 3. 目录结构

```
.
├── docker-compose.yml          # 三服务编排（old / new 网关 + relay-api）
├── gateway/                    # 本地网关（h2 原生 HTTP/2 服务 + FastAPI 管理端）
│   ├── Dockerfile
│   ├── requirements.txt
│   └── gateway_pkg/
│       ├── main.py             # 进程入口：同时启动 h2 端口与 FastAPI admin
│       ├── h2_server.py        # h2 帧级服务：逐笔入账、回执扣留、GOAWAY/硬断开、
│       │                       #   单流提交失败隔离 + 明确 500 未入账回执（不断连）
│       ├── admin.py            # /admin/ledger、/admin/fault/* 等 FastAPI 接口
│       ├── ledger.py           # SQLite 入账账本：busy_timeout 限时等待、
│       │                       #   有界重试、失败 ROLLBACK、原子逐笔提交
│       └── fault.py            # 故障状态（normal / hold_goaway / disconnect /
│                               #   ledger_fail 单项提交失败注入）
├── relay/                      # 联调 API（FastAPI + h2 客户端编排）
│   ├── Dockerfile
│   ├── requirements.txt
│   └── relay_pkg/
│       ├── main.py             # uvicorn 入口
│       ├── api.py              # 路由：/api/v1/relay/run、/demo、账本代理
│       ├── orchestrator.py     # 首连接→判定（含入账失败分类）→预算装箱→新连接补送→响应组装
│       ├── h2_session.py       # h2 客户端会话：流号/回执/GOAWAY/断连原因
│       ├── core.py             # 纯逻辑：流号、32KiB 校验、分类、预算装箱、未入账回执识别
│       ├── demo.py             # 确定性 5 项演示批次（正文 512/768/1024/900/1800）
│       ├── models.py           # Pydantic 请求模型
│       └── admin_client.py     # 管理端 HTTP 调用（标准库 urllib）
├── examples/
│   ├── demo.py                 # 可运行示例客户端（仅标准库，中文可读输出，支持 4 种场景）
│   ├── ledger_fail_demo.py     # ★ 本次新增：/api/v1/relay/run 两步演示
│   │                           #   同批有成功有失败 → 查账 → 复位 → 同 batch 重交
│   ├── curl_demo.sh            # 9 段 curl 示例（含 ledger_fail 与两步重交）
│   └── selftest.py             # 55 项端到端断言 + 账本核对（A–H 组）
├── tests/                      # pytest：39 项（纯逻辑 + 进程内真实 h2 全链路 + API
│                               #   + 账本锁/回滚韧性 + ledger_fail 路径）
└── scripts/
    ├── run_local.sh            # 无 Docker 时用本机 Python 起整套栈（端口同 Compose）
    └── stop_local.sh
```

---

## 4. Docker Compose 启动（推荐）

```bash
# 在仓库根目录
docker compose up --build
# 查看状态/日志
docker compose ps
docker compose logs -f relay-api gateway-old
```

三个服务均带 healthcheck；`relay-api` 等待两个网关健康后才启动。
启动后：

```bash
# 一键演示：hold_goaway（GOAWAY last stream=5）+ 预算 1200
python3 examples/demo.py

# ★ 本次修复路径演示：同批 4 项 3 成 1 败（明确未入账回执），
#   查账核对 -> 复位故障 -> 用相同 batch_id/item_id 重交 -> 再查账
python3 examples/ledger_fail_demo.py

# 或跑完整 curl 示例（四种场景 + 账本查询 + 手动故障注入 + 原生 h2c + 两步重交）
bash examples/curl_demo.sh

# 关键功能端到端自测（默认端口与 Compose 映射一致，A–H 共 55 项断言）
python3 examples/selftest.py
```

`examples/demo.py` 只使用 Python 标准库，系统 Python 即可运行；它会打印
每项的原流号、状态、补送流号/账本号，并分别查询新旧网关的入账记录。
`examples/ledger_fail_demo.py` 同样仅用标准库，自带 20 项关键断言，
退出码 0 表示“成败混合隔离 + 无携带 + 复位重交”全链路通过。

打开交互式文档：<http://localhost:18080/docs>。

### 停止与清理

```bash
docker compose down            # 停止容器（命名卷保留账本）
docker compose down -v         # 同时删除 ledger-old / ledger-new 数据卷
```

---

## 5. 联调 API 参考

### 5.1 `POST /api/v1/relay/run`（主接口，别名 `POST /relay/run`）

请求体：

```json
{
  "batch_id": "ci-build-20261204-001",
  "budget_bytes": 1200,
  "budget_policy": "greedy_skip",
  "arm_old_gateway": true,
  "scenario": {
    "mode": "hold_goaway",
    "goaway_last_index": 2
  },
  "items": [
    {"item_id": "build-001", "body": "{\"status\":\"success\", ...}", "content_type": "application/json"},
    {"item_id": "build-002", "body": "..."}
  ]
}
```

字段说明：

- `items[].body`：UTF-8 文本正文，字节数按 UTF-8 编码计算；`item_id` 批次内唯一。
- 首批所有正文合计 **≤ 32768 字节**，否则返回 `400`。
- `budget_bytes`：调用方设定的**补送正文字节预算**（只计正文，不含 HTTP/2 帧/头开销）。
- `budget_policy`：
  - `greedy_skip`（默认）：按原流号顺序逐项尝试，装下就送、扣减预算；装不下的单列并**继续**尝试后续更小的项（对应“能装下的继续送”）。
  - `strict_prefix`：首个装不下的项及其后所有候选一律列入待补交。
- `scenario.mode`：
  - `hold_goaway`：编排器先调用旧网关 `/admin/fault/arm`，`goaway_last_index`
    （0 基 item 下标，默认批次中部）换算为 `2*index+1` 的 GOAWAY last 流号；
  - `disconnect`：`drop_after_index`（默认 1，即受理前 2 项后硬断开）；
  - `normal`：旧网关正常收件（用于对照，全部应 `acknowledged`）；
  - `ledger_fail`（本次新增）：旧网关连接保持正常，仅让 `fail_index`
    （0 基 item 下标，默认 1 = 第 2 项）或 `fail_item_id` 指定的那一笔
    入账在限时重试后仍失败，网关对**该流**回 500 明确未入账回执；
    同批其他项照常 `acknowledged`，连接不断。
- `arm_old_gateway=false` 时不自动武装故障（故障可由人工通过 admin API 设置；
  故障解除后重交失败项时建议先 `POST /admin/fault/reset` 再以
  `arm_old_gateway=false` 发起相同 `batch_id/item_id` 的请求）。
- 响应除原有字段外，新增 `items[].retryable` 与顶层 `retryable_failures`
  （可重试入账失败清单）；`status_counts` 新增键 `ledger_submit_failed`。
- `old_h2_url/new_h2_url/old_admin_url/new_admin_url` 可逐请求覆盖默认地址；
  容器内默认走 Compose 服务名，本地脚本默认走 `127.0.0.1` 映射端口（由环境变量注入）。

响应（节选，字段完整）：

```json
{
  "ok": true,
  "batch_id": "demo-hold_goaway-decb14a8",
  "scenario": "hold_goaway",
  "limits": {"initial_batch_max_bytes": 32768, "initial_batch_bytes": 5004},
  "budget": {
    "budget_bytes": 1200,
    "budget_policy": "greedy_skip",
    "candidate_bytes": 2700,
    "selected_count": 1,
    "deferred_count": 1,
    "packed_used_bytes": 900,
    "remaining_bytes": 300
  },
  "resend_body_bytes": 900,
  "resend_attempted_body_bytes": 900,
  "old_connection": {
    "target": "http://gateway-old:8443",
    "goaway_received": true,
    "goaway_last_stream_id": 5,
    "goaway_error_code": 0,
    "disconnect_reason": "goaway",
    "receipted_stream_ids": [],
    "unconfirmed_stream_ids": [1, 3, 5, 7, 9]
  },
  "new_connection": {
    "target": "http://gateway-new:8443",
    "opened": true,
    "receipted_stream_ids": [1],
    "disconnect_reason": null
  },
  "items": [
    {
      "item_id": "build-001", "index": 0, "body_bytes": 512,
      "original_stream_id": 1,
      "status": "pending_verification",
      "status_zh": "待核对",
      "classification_reason": "unconfirmed_stream_at_or_below_goaway_last",
      "receipt": null, "resend": null, "defer_reason": null, "error": null
    },
    {
      "item_id": "build-004", "index": 3, "body_bytes": 900,
      "original_stream_id": 7,
      "status": "resent",
      "classification_reason": "stream_above_goaway_last_stream_id",
      "receipt": null,
      "resend": {
        "stream_id": 1,
        "body_bytes": 900,
        "receipt_http_status": 200,
        "receipt": {"ok": true, "ledger_id": 9, "generation": "new", "item_id": "build-004"}
      }
    },
    {
      "item_id": "build-005", "index": 4, "body_bytes": 1800,
      "original_stream_id": 9,
      "status": "budget_deferred",
      "defer_reason": "body_exceeds_remaining_budget",
      "remaining_budget_at_check": 300
    }
  ],
  "status_counts": {
    "acknowledged": 0, "pending_verification": 3,
    "resent": 1, "budget_deferred": 1, "resend_failed": 0
  },
  "pending_verification": [
    {"item_id": "build-001", "original_stream_id": 1, "body_bytes": 512,
     "reason": "unconfirmed_stream_at_or_below_goaway_last"}
  ],
  "deferred_for_ci": [
    {"item_id": "build-005", "original_stream_id": 9, "body_bytes": 1800,
     "reason": "body_exceeds_remaining_budget",
     "remaining_budget_at_check": 300}
  ],
  "next_actions": ["存在待核对项：不要自动补送；请用 GET .../admin/ledger?batch_id=... 对账 ..."]
}
```

> `resend_body_bytes` 只统计在新连接上**拿到 2xx 回执**的补送正文；
> `resend_attempted_body_bytes` 是实际发出的候选正文合计（健康新网关下二者相等）。

### 5.2 一键演示 `POST|GET /api/v1/relay/demo`

内置 5 项确定性批次（正文 512/768/1024/900/1800 字节，合计 5004 B）：

```bash
# POST
curl -X POST http://localhost:18080/api/v1/relay/demo \
  -H 'Content-Type: application/json' \
  -d '{"budget_bytes":1200,"scenario":"hold_goaway","goaway_last_index":2}'

# GET（浏览器可直接打开）
curl "http://localhost:18080/api/v1/relay/demo?budget_bytes=4096&scenario=hold_goaway&goaway_last_index=2"

# 本次新增：ledger_fail（默认 fail_index=1 -> build-002/流3 收到 500 未入账回执，
# 其余 4 项 acknowledged，连接不断）
curl -X POST http://localhost:18080/api/v1/relay/demo \
  -H 'Content-Type: application/json' \
  -d '{"budget_bytes":0,"scenario":"ledger_fail","fail_index":1}'
curl "http://localhost:18080/api/v1/relay/demo?budget_bytes=0&scenario=ledger_fail&fail_index=1"
```

> `ledger_fail` 只演示“首批逐项区分”；完整的“复位故障 → 同 batch 重交 →
> 查账核对”两步闭环请运行 `python3 examples/ledger_fail_demo.py`
> （或 `bash examples/curl_demo.sh` 第 8/9 段）。

### 5.3 入账查询与故障管理（网关 admin，FastAPI）

```bash
# 按批次查旧网关账本（每受理一项一笔；含 body_sha256、正文、回执是否发出、故障模式）
curl "http://localhost:18444/admin/ledger?batch_id=demo-xxxx&limit=200"
curl "http://localhost:18444/admin/ledger/stats"

# 手动故障注入 / 查看 / 复位
curl -X POST http://localhost:18444/admin/fault/arm -H 'Content-Type: application/json' \
  -d '{"mode":"hold_goaway","goaway_last_stream_id":5}'
curl http://localhost:18444/admin/fault
curl -X POST http://localhost:18444/admin/fault/reset

# 也可经 relay-api 代理查询（只需暴露 18080 时）
curl "http://localhost:18080/api/v1/ledger?gateway=old&batch_id=..."
curl "http://localhost:18080/api/v1/gateways/new/health"
```

账本字段 `receipt_sent=0` 直观呈现“旧网关已入账但扣住回执”；
`detail.x_resend_of_stream` 记录补送项对应的原始流号。待核对项是否其实已被
旧网关受理，可直接用批次号查账核对——这正是“待核对”而不是“自动补送”的原因
（避免对可能已入账的项重复上报）。

---

## 6. 演示批次的预期结果（已在本环境实测）

内置 5 项在 `hold_goaway, goaway_last_index=2`（GOAWAY last stream = 5）下：

| item | 原流号 | 正文 B | 旧网关是否入账 | 预算 1200 | 预算 4096 |
| --- | --- | --- | --- | --- | --- |
| build-001 | 1 | 512 | 是（回执扣住） | `pending_verification` | `pending_verification` |
| build-002 | 3 | 768 | 是（回执扣住） | `pending_verification` | `pending_verification` |
| build-003 | 5 | 1024 | 是（流号 == L，边界） | `pending_verification` | `pending_verification` |
| build-004 | 7 | 900 | 否（流 > L，协议上未处理） | `resent`（新流 1，`resend_body_bytes+=900`） | `resent`（新流 1） |
| build-005 | 9 | 1800 | 否 | `budget_deferred`（检查点剩余 300） | `resent`（新流 3，+1800） |
| **合计实际补送正文** | | | | **`resend_body_bytes=900`** | **`resend_body_bytes=2700`** |

- `disconnect, drop_after_index=1`：旧网关在流 1/3 入账 2 笔后 RST 断开，
  客户端无 GOAWAY（`disconnect_reason=reset`）→ **5 项全部 `pending_verification`**，
  `resend_body_bytes=0`；旧账本可查到那 2 笔。
- `normal`：5 项全部 `acknowledged`，旧账本 5 笔且 `receipt_sent=1`，补送 0。
- 边界：单条正文恰好 32768 字节可正常分片（h2 单 DATA 帧 ≤16384）并回执；
  32769 字节被 API 以 400 拒绝。

### 6.1 `ledger_fail`：同批成败混合与故障解除后重交（本次修复，已实测）

内置 5 项在 `ledger_fail, fail_index=1`（命中 `build-002`，原流号 3）下，
首轮 `/api/v1/relay/demo` 的实测结果：

| item | 原流号 | 旧网关提交 | 该流回执 | API 状态 | 旧账本 |
| --- | --- | --- | --- | --- | --- |
| build-001 | 1 | 成功 | HTTP 200 + ledger_id | `acknowledged` | 1 笔，`receipt_sent=1` |
| build-002 | 3 | **限时重试 3 次仍失败，已 ROLLBACK** | **HTTP 500 `committed:false, retryable:true`** | `ledger_submit_failed`（`retryable=true`） | **0 笔（无残留）** |
| build-003 | 5 | 成功 | HTTP 200 + ledger_id | `acknowledged` | 1 笔 |
| build-004 | 7 | 成功 | HTTP 200 + ledger_id | `acknowledged` | 1 笔 |
| build-005 | 9 | 成功 | HTTP 200 + ledger_id | `acknowledged` | 1 笔 |

- `old_connection.disconnect_reason=null`、`goaway_received=false`、
  `receipted_stream_ids=[1,5,7,9]`：**一条连接服务完整个批次**，失败流被隔离。
- `status_counts = {acknowledged:4, pending_verification:0,
  ledger_submit_failed:1, resent:0, budget_deferred:0, resend_failed:0}`；
  `retryable_failures=[build-002]`，`pending_verification=[]`——两类失败逐项可分。
- 随后 `POST http://localhost:18444/admin/fault/reset` 解除注入，再用
  **相同 `batch_id`/`item_id`/正文** 调 `/api/v1/relay/run`
  （`arm_old_gateway=false`，单 item）重交 `build-002` → `acknowledged`
  （新 ledger_id）；该批次旧账本最终 **5 笔、每个 item_id 恰好一行**
  （自定义 4 项示例为 4 笔），证明失败项既无幽灵行也未被后续写入携带。
- 真实 SQLite 锁争用由 `tests/test_ledger_resilience.py` 覆盖：外部连接
  持写锁 ~0.4s 时账本在 `busy_timeout` 内等待并提交成功；持锁超过等待预算时
  抛 `LedgerCommitError` 且回滚干净，锁释放后下一笔写入正常、不含失败项。

---

## 7. 无 Docker 的本地运行方式

```bash
# 1) 安装依赖（Python 3.11+；Docker 镜像内为 3.12）
python3 -m pip install -r gateway/requirements.txt -r relay/requirements.txt
# Debian 受 PEP 668 限制时可建 venv，或 pip install --target=<dir> 后用 PYTHONPATH 注入

# 2) 启动三进程（端口与 Compose 映射完全一致，数据在 .localdata/）
bash scripts/run_local.sh

# 3) 自测 / 示例
python3 examples/selftest.py
python3 examples/demo.py --budget 4096
bash examples/curl_demo.sh

# 4) 停止
bash scripts/stop_local.sh
```

---

## 8. 自测与验证结果

本次修复在交付沙箱内实际执行了以下验证（沙箱是容器环境但**没有 docker CLI /
Docker 守护进程 / `/var/run/docker.sock`**，因此 Compose 本身未在沙箱内运行；
改用与容器完全相同的模块入口、相同端口与锁定依赖版本（h2 4.1.0 /
fastapi 0.115.6 / pydantic 2.10.4 / uvicorn 0.34.0，Python 3.11），
通过 `bash scripts/run_local.sh` 直接拉起三进程验证）：

1. **`python3 -m pytest tests/`：39 passed**（基线 25 项全部保持通过，
   新增 14 项）
   - `test_core_logic.py`：原有流号/32KiB/GOAWAY 矩阵/预算装箱/武装换算
     全部保留；新增 `ledger_fail` 武装参数（按 index/item_id、越界）与
     `detect_uncommitted_failure` 识别矩阵（结构化 500、标记变体、2xx、
     未结束、普通 500、无回执）。
   - `test_ledger_resilience.py`（新，4 项）：注入提交失败抛
     `LedgerCommitError(attempts=3, retryable=True)` 且账本/外部连接均无残留；
     失败后下一笔只含自己（**无携带**）；`busy_timeout` PRAGMA 生效；
     外部连接持写锁 ~0.4s 时限时等待后成功；持续持锁超过预算时有界失败、
     回滚干净，解锁后下一笔正常。
   - `test_ledger_fail_path.py`（新，4 项）：进程内真实 h2 + admin + 编排器
     全链路——4 项/3 项混合批次中目标项 `ledger_submit_failed`（500 +
     committed=false）、其余 `acknowledged`，连接 `disconnect_reason=None`、
     `receipted_stream_ids` 正确，旧账恰为成功项且正文独立；复位后相同
     `batch_id/item_id` 重交成功、最终每 item 一行；帧级直连验证同连接
     `200/500/200` 后还能开第 4 条流；TestClient 验证 `/api/v1/relay/run`
     与别名 `/relay/run` 的新契约。
   - `test_orchestrator_e2e.py` / `test_api.py`：原 7+1 项场景全部通过
     （仅把 `status_counts` 精确断言补上 `ledger_submit_failed: 0` 键）。
2. **`python3 examples/selftest.py`（对 `run_local.sh` 拉起的独立进程栈，
   默认端口即 Compose 宿主映射端口）：55 通过 / 0 失败**。A–G 原有 43 项
   断言保持（hold/disconnect/normal/32KiB/边界/统计与账本逐笔核对）；
   新增 H 组 12 项覆盖 ledger_fail 首批逐项分类、500 未入账回执字段、
   连接存活与成功流号、`retryable_failures`/`pending_verification` 互斥、
   首轮账本 3 笔无携带、复位、同 batch 重交、最终 4 笔各一行。
3. **`python3 examples/ledger_fail_demo.py`：20 通过 / 0 失败，退出码 0**；
   完整演示“首轮 4 项 3 成 1 败 → 旧账 3 笔 → reset → 同 batch 重交 →
   旧账 4 笔每个 item 恰好一行”。
4. **`bash examples/curl_demo.sh`：退出码 0**；原 0–7 段输出符合预期
   （hold 预算分裂 `resend_body_bytes=900`、预算充足 `=2700`、disconnect
   全待核对、normal 全回执、原生 `curl --http2-prior-knowledge` 直连拿到
   200 与 `ledger_id`，新回执含 `committed:true`）；新增第 8 段断言
   ledger_fail 计数 `{acknowledged:4, ledger_submit_failed:1}` 且连接未断、
   第 9 段运行两步重交示例 20/20。
5. **修复前后对照（`/tmp/repro_bug.py` 一次性复现脚本，未入库）**：
   修复前——commit 锁失败的 `bad-item` 残留在未决事务，下一笔
   `good-item` 的 commit 把它一起写入（`CARRY-OVER PRESENT: True`）；
   注入式 record 异常使服务连接线程退出，客户端 RST，流 3/5 无回执。
   修复后——失败项 3 次有界尝试后报 `LedgerCommitError` 并回滚
   （`CARRY-OVER PRESENT: False`，账本仅 `good-item`）；同连接三条流
   回执为 `200/500/200`，`disconnect_reason=None`，账本仅两笔成功项。
6. `python3 -m compileall gateway relay examples tests` 全部通过；
   `docker-compose.yml` 经 PyYAML 解析，三服务/构建上下文/端口/健康检查/
   依赖顺序/命名卷结构正确；变更未引入任何新的第三方依赖（仅用标准库
   `sqlite3`/`threading`/`json` 等）。

---

## 9. 已实现 / 已验证 / 未完成与限制

### 已实现

- 帧级 h2 网关（h2 4.1.0）：逐笔 SQLite 入账、normal 回执、
  `hold_goaway`（扣回执 + 精确 last stream GOAWAY + 关闭）、
  `disconnect`（无 GOAWAY 硬断开）。
- **单项入账失败隔离（本次修复）**：每流提交独立 try/捕获；提交失败经
  busy_timeout + 有界重试 + ROLLBACK 后仍失败时，仅给该流回 500
  结构化未入账回执；连接事件循环兜底隔离任何单流异常，同连接其他流不受影响。
- **账本原子性与锁等待（本次修复）**：每 item 独立事务、失败必回滚，
  杜绝失败项随下一笔提交入账；`LedgerCommitError` 带 attempts/retryable；
  管理端查询只返回已提交行；stats 暴露 busy_timeout/重试配置。
- **ledger_fail 故障模式（本次新增）**：admin arm 支持 `mode=ledger_fail`
  与 `ledger_fail_item_id`/`ledger_fail_stream_id`（兼容 `fail_item_id`/
  `fail_stream_id`/`fail_index` 别名），确定性复现“正常收件下单项提交失败”。
- 网关 FastAPI 管理端：故障武装/复位、账本多条件查询、统计、健康检查。
- FastAPI 联调 API：`/api/v1/relay/run` 完整编排（含
  `ledger_submit_failed` 分类与 `retryable_failures` 清单）、
  `/api/v1/relay/demo`（POST+GET，四种场景）、账本/网关健康代理、CORS、OpenAPI 文档。
- h2 客户端：单连接整批多流、流号追踪、响应体收集、GOAWAY(`ConnectionTerminated`)
  解析、EOF/RST/超时区分、DATA 帧按 16384 分片、新连接补送。
- 严格按题面的分类规则与两种预算装箱策略；结构化响应含原流号、状态、
  补送字节数、可重试失败/待核对/待补交清单与下一步建议。
- Dockerfile ×2 + `docker-compose.yml`（健康检查、命名卷、端口映射、依赖顺序）。
- 可运行示例（stdlib 客户端、**两步重交示例 `ledger_fail_demo.py`**、
  9 段 curl 脚本、55 项 selftest）、39 项 pytest（含账本韧性与新路径 e2e）、
  本地无 Docker 运行脚本、本 README。

### 已验证（在本沙箱）

- 上述第 8 节全部自动化与实际运行验证；既有协议行为（GOAWAY last 边界、
  无 GOAWAY 全待核对、预算分裂与跳过、新连接补送、账本逐笔一致、
  32KiB 边界与分片、curl 互操作）无回归；新修复路径有修复前后对照、
  真实 SQLite 锁争用测试与全链路断言佐证。

### 未完成 / 限制（如实说明）

- **未在本沙箱实际 `docker compose up --build`**：该沙箱无 `docker`
  CLI 与守护进程（也无 `/var/run/docker.sock`）。Compose 与 Dockerfile
  已通过 YAML/编译/结构校验，且相同入口（`python -m gateway_pkg.main` /
  `python -m relay_pkg.main`）与锁定依赖版本已在 Python 3.11 上以
  独立三进程（端口与 Compose 映射完全一致）完整验证，selftest 55/55、
  新示例 20/20、curl 脚本退出 0；请在有 Docker 的环境执行
  `docker compose up --build` 后运行 `python3 examples/selftest.py`
  与 `python3 examples/ledger_fail_demo.py` 做最终确认。
- 重交流程由示例/CI 驱动两步调用（复位 + 同 batch 重交），**未在
  `/api/v1/relay/run` 内做服务端自动重试循环**：run 是同步单次请求，
  且故障武装在请求开始时完成，同一次 run 内立即重试仍会命中未解除的故障；
  响应已给出 `retryable_failures` 与明确 `next_actions` 作为自动化输入。
- 仅提供 **h2c 明文**联调，未实现 TLS/ALPN、鉴权、多租户与限流。
- 编排为**同步单次请求**：run 执行期间的状态在响应中返回，不做服务端任务队列；
  账本持久化在卷中，但进行中的 run 不持久化（可用相同 `batch_id` 重新发起，
  账本按 `item_id`/批次可对账）。
- **待核对项的自动对账/补偿闭环未自动化**：系统只保证不盲目补送并提供账本
  查询与 `next_actions`；CI 需结合旧网关账本核对后决定补交（`budget_deferred`
  清单已是为 CI 补交准备的结构化输入）。`ledger_submit_failed` 因有
  `committed=false` 明确回执，可直接按原 item 重交，无需先对账。
- 预算策略默认 `greedy_skip`（对题面“能装下的继续送”的直接实现）；
  若 CI 希望“预算到哪算哪、后续一律不送”，可传 `"budget_policy":"strict_prefix"`。
