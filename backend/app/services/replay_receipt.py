"""分段重放回执领域服务：一段区间一份回执，记录逐项结论与实际队列编号。

回执由分段重放编排自动创建和流转，值班岗通过通用资源接口查询核对，
不需要手工登记，因此不开放手工动作。
"""
from __future__ import annotations

from app.services.base import BaseModuleService


class ReplayReceiptService(BaseModuleService):
    MODULE = "replay_receipt"
    ENTITY = "分段重放回执"
    OPERATION_TERM = "签发回执"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "重放申请编号",
        "起始序号",
        "截止序号",
        "值班岗位",
        "创建时刻",
        "更新时刻",
    ]
    REQUIRED_FIELDS: list[str] = []
    STATUS_ORDER = ["办理中", "待签发"]
    ACTION_RULES: dict[str, str] = {}
    NEGATIVE_ACTIONS: list[str] = []

    def create_entry(self, values):  # pragma: no cover - 回执只允许编排服务生成
        return None, ["分段重放回执由核准重放自动签发，不能手工登记"]
