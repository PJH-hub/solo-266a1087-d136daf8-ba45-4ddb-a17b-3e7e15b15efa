"""网关故障注入状态（由 FastAPI 管理接口设置，h2 连接线程读取）。

四种模式：
- normal        正常受理并立即回回执；
- hold_goaway   受理入账但扣住所有回执，处理到 goaway_last_stream_id 对应
                流后发 GOAWAY(last_stream_id=...) 并断开；
- disconnect    受理入账到 drop_after_stream_id 对应流后直接硬断开，不发 GOAWAY；
- ledger_fail   连接保持正常，仅对命中目标（item_id / stream_id）的那一笔
                入账注入“提交失败”：账本限时重试仍失败后，h2 层给**该流**
                回 HTTP 500 的明确未入账回执；同连接其他流照常 200。
                目标字段都为 None 时，批次内每一笔都注入失败。
"""

from __future__ import annotations

import threading
from dataclasses import asdict, dataclass
from typing import Any, Literal

Mode = Literal["normal", "hold_goaway", "disconnect", "ledger_fail"]

MODES: tuple[str, ...] = ("normal", "hold_goaway", "disconnect", "ledger_fail")

# 对外（admin API / 示例 / 潜在调用方）可能使用的同义模式名，统一归一到
# 四个规范模式；尤其“单项入账提交失败”这一新路径的常见命名都映射到
# ledger_fail，避免调用方因字符串差异收到 422/500。
MODE_ALIASES: dict[str, str] = {
    "normal": "normal",
    "ok": "normal",
    "hold_goaway": "hold_goaway",
    "hold-goaway": "hold_goaway",
    "hold": "hold_goaway",
    "goaway": "hold_goaway",
    "disconnect": "disconnect",
    "hard_disconnect": "disconnect",
    "drop": "disconnect",
    "ledger_fail": "ledger_fail",
    "ledger_failed": "ledger_fail",
    "ledger_failure": "ledger_fail",
    "ledger_commit_fail": "ledger_fail",
    "ledger_commit_failed": "ledger_fail",
    "ledger_commit_error": "ledger_fail",
    "ledger_submit_failed": "ledger_fail",
    "commit_fail": "ledger_fail",
    "commit_failed": "ledger_fail",
    "commit_failure": "ledger_fail",
    "commit_error": "ledger_fail",
    "submit_fail": "ledger_fail",
    "submit_failed": "ledger_fail",
    "submit_failure": "ledger_fail",
    "ledger_error": "ledger_fail",
    "db_locked": "ledger_fail",
    "sqlite_locked": "ledger_fail",
}


def normalize_mode(mode: str) -> str:
    """把模式名（含常见别名/连字符）归一为规范名；未知值原样返回由调用方拒绝。"""
    if not isinstance(mode, str):
        return mode  # type: ignore[return-value]
    if mode in MODES:
        return mode
    key = mode.strip().lower().replace("-", "_")
    return MODE_ALIASES.get(key, mode)


@dataclass
class FaultConfig:
    mode: Mode = "normal"
    goaway_last_stream_id: int | None = None
    drop_after_stream_id: int | None = None
    # ledger_fail 专用：按上报头 x-item-id / 流号精确选中“提交失败”的项。
    ledger_fail_item_id: str | None = None
    ledger_fail_stream_id: int | None = None
    ledger_fail_reason: str = "injected_ledger_commit_failure"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def ledger_fail_matches(self, *, item_id: str | None, stream_id: int) -> bool:
        """当前配置下，给定流是否为入账提交失败的注入目标。"""
        if self.mode != "ledger_fail":
            return False
        if (
            self.ledger_fail_item_id is not None
            and self.ledger_fail_item_id != item_id
        ):
            return False
        if (
            self.ledger_fail_stream_id is not None
            and self.ledger_fail_stream_id != stream_id
        ):
            return False
        return True


class FaultState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cfg = FaultConfig()

    def get(self) -> dict[str, Any]:
        with self._lock:
            return self._cfg.to_dict()

    def matches_ledger_fail(self, *, item_id: str | None, stream_id: int) -> bool:
        with self._lock:
            return self._cfg.ledger_fail_matches(
                item_id=item_id, stream_id=stream_id
            )

    def arm(
        self,
        *,
        mode: str = "normal",
        goaway_last_stream_id: int | None = None,
        drop_after_stream_id: int | None = None,
        ledger_fail_item_id: str | None = None,
        ledger_fail_stream_id: int | None = None,
        ledger_fail_reason: str | None = None,
    ) -> dict[str, Any]:
        mode = normalize_mode(mode)
        if mode not in MODES:
            raise ValueError(f"unknown fault mode: {mode!r}")
        with self._lock:
            self._cfg = FaultConfig(
                mode=mode,  # type: ignore[arg-type]
                goaway_last_stream_id=goaway_last_stream_id,
                drop_after_stream_id=drop_after_stream_id,
                ledger_fail_item_id=ledger_fail_item_id,
                ledger_fail_stream_id=ledger_fail_stream_id,
                ledger_fail_reason=ledger_fail_reason or "injected_ledger_commit_failure",
            )
            return self._cfg.to_dict()

    def reset(self) -> dict[str, Any]:
        with self._lock:
            self._cfg = FaultConfig()
            return self._cfg.to_dict()
