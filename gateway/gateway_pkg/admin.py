"""网关管理/查询 API（FastAPI，HTTP/1.1）。

- GET  /healthz             健康检查 + 当前故障配置
- GET  /admin/fault         查看当前故障注入配置
- POST /admin/fault/arm     设置故障模式（联调编排 API 在跑批前调用）
- POST /admin/fault/reset    恢复 normal
- GET  /admin/ledger        按 batch_id / item_id 查询入账记录
- GET  /admin/ledger/stats  入账统计
"""

from __future__ import annotations

from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from .fault import MODES, FaultState, normalize_mode
from .ledger import Ledger


class ArmRequest(BaseModel):
    # 用 str 接收，端点内 normalize_mode 兼容 ledger_commit_failed 等别名；
    # 未知模式返回 400 而不是 422/500。
    mode: str = "normal"
    goaway_last_stream_id: Optional[int] = Field(default=None, ge=0)
    drop_after_stream_id: Optional[int] = Field(default=None, ge=0)
    # ledger_fail 目标选择（规范字段名）
    ledger_fail_item_id: Optional[str] = Field(default=None, max_length=128)
    ledger_fail_stream_id: Optional[int] = Field(default=None, ge=0)
    ledger_fail_reason: Optional[str] = Field(default=None, max_length=200)
    # 兼容别名 / 便捷下标：fail_index 为批次内 0 基 item 下标，
    # 本系统客户端流号恒为 2*index+1，故换算为流号选择器。
    fail_item_id: Optional[str] = Field(default=None, max_length=128)
    fail_stream_id: Optional[int] = Field(default=None, ge=0)
    fail_index: Optional[int] = Field(default=None, ge=0)


def create_admin_app(ledger: Ledger, fault: FaultState, generation: str) -> FastAPI:
    app = FastAPI(
        title=f"ci-h2-gateway-admin-{generation}",
        version="1.0.0",
        description="本地 HTTP/2 网关的入账查询与故障注入接口",
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, Any]:
        return {
            "ok": True,
            "service": "ci-h2-gateway-admin",
            "generation": generation,
            "fault": fault.get(),
        }

    @app.get("/admin/fault", tags=["fault"])
    def get_fault() -> dict[str, Any]:
        return {"generation": generation, "fault": fault.get()}

    @app.post("/admin/fault/arm", tags=["fault"])
    def arm_fault(req: ArmRequest) -> dict[str, Any]:
        mode = normalize_mode(req.mode)
        if mode not in MODES:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"unknown fault mode: {req.mode!r}; "
                    f"supported canonical modes: {', '.join(MODES)}"
                ),
            )
        item_id = req.ledger_fail_item_id or req.fail_item_id
        stream_id = req.ledger_fail_stream_id or req.fail_stream_id
        if stream_id is None and req.fail_index is not None:
            # 与 relay/core.client_stream_id 同一约定：客户端流号 = 2*index+1。
            stream_id = 2 * req.fail_index + 1
        cfg = fault.arm(
            mode=mode,
            goaway_last_stream_id=req.goaway_last_stream_id,
            drop_after_stream_id=req.drop_after_stream_id,
            ledger_fail_item_id=item_id,
            ledger_fail_stream_id=stream_id,
            ledger_fail_reason=req.ledger_fail_reason,
        )
        return {"ok": True, "generation": generation, "armed": cfg}

    @app.post("/admin/fault/reset", tags=["fault"])
    def reset_fault() -> dict[str, Any]:
        cfg = fault.reset()
        return {"ok": True, "generation": generation, "armed": cfg}

    @app.get("/admin/ledger", tags=["ledger"])
    def query_ledger(
        batch_id: Optional[str] = Query(default=None),
        item_id: Optional[str] = Query(default=None),
        limit: int = Query(default=200, ge=1, le=2000),
    ) -> dict[str, Any]:
        entries = ledger.query(batch_id=batch_id, item_id=item_id, limit=limit)
        return {
            "generation": generation,
            "count": len(entries),
            "filters": {"batch_id": batch_id, "item_id": item_id},
            "entries": entries,
        }

    @app.get("/admin/ledger/stats", tags=["ledger"])
    def ledger_stats() -> dict[str, Any]:
        return ledger.stats()

    return app
