"""重放申请领域服务：支持多段区间登记，核准动作接入分段重放编排。"""
from __future__ import annotations

from fastapi import HTTPException

from app.services.base import BaseModuleService
from app.services.replay_orchestrator import approve_replay
from app.store import store


class ReplayService(BaseModuleService):
    MODULE = "replay"
    ENTITY = "重放申请"
    OPERATION_TERM = "核准重放"
    ACTION_HOLD = None
    LIST_FIELDS = ["起始序号", "截止序号", "重放原因", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["起始序号", "截止序号", "重放原因"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"核准重放": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _create_entry(self, values: dict) -> tuple[dict | None, list[str]]:
        # 分段申请：每段自带起止序号，先从各段派生整单覆盖范围，
        # 这样只提交「分段 + 重放原因」也能通过通用必填契约。
        segments = values.get("分段")
        if segments:
            normalized = []
            try:
                for segment in segments:
                    start = int(segment["起始序号"])
                    end = int(segment["截止序号"])
                    if start > end:
                        raise ValueError
                    normalized.append({"起始序号": start, "截止序号": end})
            except (KeyError, TypeError, ValueError) as exc:
                raise HTTPException(
                    422, "分段必须包含不大于截止序号的整数「起始序号/截止序号」"
                ) from exc
            values = dict(values)
            values["分段"] = normalized
            values["起始序号"] = min(s["起始序号"] for s in normalized)
            values["截止序号"] = max(s["截止序号"] for s in normalized)
        entry, missing = super()._create_entry(values)
        if entry is not None:
            entry.setdefault("分段", segments or [])
            entry.setdefault("回执编号", [])
            entry.setdefault("办理明细", [])
            entry.setdefault("已签发序号", [])
            entry.setdefault("待续办序号", [])
        return entry, missing

    def run_action(self, entry_id: int, action: str, operator: str | None = None):
        if action == "核准重放":
            # 编排过程自行管理两个模块的事务，这里只做无事务读取确认申请存在。
            entry = self.get_entry(entry_id)
            if entry is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            result = approve_replay(entry, operator or entry.get("负责人") or "")
            return result, "重放申请已核准并签发分段重放回执"
        return super().run_action(entry_id, action)
