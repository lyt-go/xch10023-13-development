"""分段重放编排：批量核准、分段回执、逐项分类、入队回写与中断续办。

设计约定
--------
- 重放申请可携带多段区间（``分段``），未携带时退化为单一的起止序号区间。
- 每个区间核准后生成一份「分段重放回执」（replay_receipt 模块），
  同一申请重试时复用同一份回执，已签发段不重复入队。
- 重放投递的业务编号按序号确定（``REPLAY-S{序号}``），投递队列对业务编号有
  唯一约束，加上本模块的进程内核准锁，保证交叠申请的同一序号只会被签发一次。
- 原投递仍在执行（租约未到期）时只保留办理中证据，绝不假报重放成功；
  空段（原投递不存在）和不可办理（未签收/无完成回执）逐项给出说明。
- 入队接口中断属于部分成功：已完成的段随回执落盘，申请保持「待确认」，
  值班人用同一份申请重试即可续办，已发序号不会新增队列记录。
"""
from __future__ import annotations

import threading
import time
from typing import Any

from fastapi import HTTPException

from app.dispatch_feature import (
    Delivery,
    DispatchInterrupt,
    delivery_state,
    enqueue,
    find_delivery,
)
from app.store import store

MODULE = "replay"
RECEIPT_MODULE = "replay_receipt"

ORIGINAL_PREFIX = "ORD-{serial}"
REPLAY_PREFIX = "REPLAY-S{serial}"
REPLAY_MESSAGE = "分段重放序号{serial}"

# 单项结论（中文展示）。
ITEM_ISSUED = "已签发"        # 本次核准实际创建了重放投递
ITEM_OVERLAP = "重叠已重放"   # 交叠序号已由另一份申请/岗位签发，本岗只能等待或核对
ITEM_PENDING = "办理中"       # 原投递仍在执行，保留租约证据，不得假报成功
ITEM_BLOCKED = "不可办理"     # 原投递未签收、没有完成回执，暂不可重放
ITEM_EMPTY = "空段"           # 区间内不存在该序号的原投递
ITEM_INTERRUPTED = "中断"     # 入队接口中断，序号尚未入队，可重试

# 回执状态。
RECEIPT_IN_PROGRESS = "办理中"
RECEIPT_READY = "待签发"

_approval_lock = threading.RLock()


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


def parse_segments(entry: dict[str, Any]) -> list[tuple[int, int]]:
    """把申请的「分段」或单一起止序号解析成有序、去重后的整数区间。"""
    segments = entry.get("分段") or []
    parsed: list[tuple[int, int]] = []
    if segments:
        for segment in segments:
            start = int(segment["起始序号"])
            end = int(segment["截止序号"])
            if start > end:
                raise ValueError("分段的起始序号不能大于截止序号")
            parsed.append((start, end))
    else:
        start = int(entry["起始序号"])
        end = int(entry["截止序号"])
        if start > end:
            raise ValueError("起始序号不能大于截止序号")
        parsed.append((start, end))
    return list(dict.fromkeys(parsed))


def _load_receipts() -> list[dict[str, Any]]:
    return store.rows(RECEIPT_MODULE)


def _next_receipt_id(receipts: list[dict[str, Any]]) -> int:
    return max((int(row.get("id", 0)) for row in receipts), default=0) + 1


def _get_or_create_receipt(
    receipts: list[dict[str, Any]],
    *,
    replay_id: int,
    start: int,
    end: int,
    operator: str,
) -> dict[str, Any]:
    """按（申请、区间）复用回执，重试不会另起一份。"""
    for receipt in receipts:
        if (
            receipt.get("重放申请编号") == replay_id
            and int(receipt.get("起始序号")) == start
            and int(receipt.get("截止序号")) == end
        ):
            if operator and not receipt.get("值班岗位"):
                receipt["值班岗位"] = operator
            return receipt
    receipt = {
        "id": _next_receipt_id(receipts),
        "重放申请编号": replay_id,
        "起始序号": start,
        "截止序号": end,
        "值班岗位": operator,
        "status": RECEIPT_IN_PROGRESS,
        "pending": True,
        "abnormal": False,
        "items": [],
        "中断记录": [],
        "创建时刻": _now(),
        "更新时刻": _now(),
    }
    receipts.append(receipt)
    return receipt


def _item_index(receipt: dict[str, Any]) -> dict[int, dict[str, Any]]:
    return {int(item["序号"]): item for item in receipt.get("items", [])}


def _persist_receipts(touched: list[dict[str, Any]]) -> None:
    """把本次涉及的回执按 id 写回模块；已存在则整体替换，不存在则追加，杜绝同 id 重复。"""
    with store.edit(RECEIPT_MODULE):
        live_receipts = store.rows(RECEIPT_MODULE)
        for touched_receipt in touched:
            for index, live in enumerate(live_receipts):
                if live.get("id") == touched_receipt.get("id"):
                    live_receipts[index] = touched_receipt
                    break
            else:
                live_receipts.append(touched_receipt)


def _reload_receipts() -> list[dict[str, Any]]:
    """落盘后重新读取，让内存对象与数据库保持同一批记录，供同次请求后续回写使用。"""
    return _load_receipts()


def _refresh_receipt(receipt: dict[str, Any]) -> None:
    """根据逐项结论刷新回执整体状态；中断记录作为审计历史全程保留。"""
    items = receipt.get("items", [])
    in_progress = any(
        item["结论"] in (ITEM_PENDING, ITEM_BLOCKED, ITEM_EMPTY, ITEM_INTERRUPTED)
        for item in items
    )
    receipt["status"] = RECEIPT_IN_PROGRESS if in_progress else RECEIPT_READY
    receipt["pending"] = in_progress
    receipt["abnormal"] = any(
        item["结论"]
        in (ITEM_PENDING, ITEM_BLOCKED, ITEM_EMPTY, ITEM_OVERLAP, ITEM_INTERRUPTED)
        for item in items
    )
    receipt["更新时刻"] = _now()


def _backfill_entry(
    entry: dict[str, Any],
    receipts: list[dict[str, Any]],
    *,
    replay_id: int,
    operator: str,
    interrupted: bool,
) -> None:
    """把实际队列编号与逐段结论回写到重放申请。"""
    mine = [r for r in receipts if r.get("重放申请编号") == replay_id]
    item_by_serial: dict[int, dict[str, Any]] = {}
    for receipt in mine:
        for item in receipt.get("items", []):
            item_by_serial[int(item["序号"])] = item

    records: list[dict[str, Any]] = []
    for serial in sorted(item_by_serial):
        item = item_by_serial[serial]
        records.append(
            {
                "序号": serial,
                "结论": item["结论"],
                "实际队列编号": item.get("实际队列编号"),
                "重放引用": item.get("重放引用"),
                "说明": item.get("说明"),
            }
        )
    entry["办理明细"] = records
    entry["回执编号"] = sorted(receipt["id"] for receipt in mine)
    entry["已签发序号"] = sorted(
        serial for serial, item in item_by_serial.items() if item["结论"] == ITEM_ISSUED
    )
    entry["待续办序号"] = sorted(
        serial
        for serial, item in item_by_serial.items()
        if item["结论"] in (ITEM_PENDING, ITEM_BLOCKED, ITEM_EMPTY, ITEM_INTERRUPTED)
    )
    entry["abnormal"] = bool(
        entry["待续办序号"]
        or any(item["结论"] == ITEM_OVERLAP for item in item_by_serial.values())
    )
    entry["pending"] = bool(entry["待续办序号"]) or interrupted
    if entry["pending"]:
        entry["status"] = "待确认"
    else:
        entry["status"] = "已确认"
    entry["最后办理岗位"] = operator
    entry["最后办理时刻"] = _now()


def approve_replay(entry: dict[str, Any], operator: str) -> dict[str, Any]:
    """核准一份重放申请并签发分段回执；支持中断后用同一申请重试。"""
    operator = (operator or "").strip()
    if not operator:
        raise HTTPException(422, "核准重放必须携带值班岗位，便于交叠核对责任")
    if entry.get("status") == "已撤回":
        raise HTTPException(409, "重放申请已撤回，不能再核准")
    try:
        segments = parse_segments(entry)
    except (TypeError, ValueError) as exc:
        raise HTTPException(422, f"重放区间无效：{exc}") from exc

    replay_id = int(entry["id"])
    interrupted_ref = ""
    interrupted_serial = None

    with _approval_lock:
        # 所有跨模块读取都在写事务外完成，避免长事务和锁竞争。
        receipts = _load_receipts()
        # 序号 -> 已签发该序号的回执/岗位，作为交叠项唯一执行者的判定依据。
        ownership: dict[int, dict[str, Any]] = {}
        for receipt in receipts:
            for item in receipt.get("items", []):
                if item.get("实际队列编号") is not None:
                    ownership.setdefault(
                        int(item["序号"]),
                        {
                            "执行者": receipt.get("值班岗位"),
                            "回执编号": receipt.get("id"),
                            "实际队列编号": item.get("实际队列编号"),
                            "重放引用": item.get("重放引用"),
                        },
                    )

        touched: list[dict[str, Any]] = []
        for start, end in segments:
            receipt = _get_or_create_receipt(
                receipts, replay_id=replay_id, start=start, end=end, operator=operator
            )
            if receipt not in touched:
                touched.append(receipt)
            items = _item_index(receipt)

            for serial in range(start, end + 1):
                existing = items.get(serial)
                # 已落地的终态结论（含本申请此前已签发的段）保持不变，保证重试幂等。
                if existing and existing.get("实际队列编号") is not None:
                    continue
                item = existing or {"序号": serial}
                original_ref = ORIGINAL_PREFIX.format(serial=serial)
                replay_ref = REPLAY_PREFIX.format(serial=serial)
                original = find_delivery(original_ref)

                if original is None:
                    item.update(
                        {
                            "结论": ITEM_EMPTY,
                            "实际队列编号": None,
                            "重放引用": None,
                            "原投递编号": None,
                            "原投递状态": None,
                            "说明": f"序号{serial}不存在原投递（{original_ref} 未登记），属于空段，未创建重放投递",
                        }
                    )
                else:
                    state = delivery_state(original)
                    if state == "执行中":
                        evidence = (
                            f"原投递 {original_ref} 仍在执行，执行者 {original.get('worker') or '未知'}，"
                            f"租约到期时间戳 {original.get('expires')}"
                        )
                        history = list(item.get("办理中证据") or [])
                        stamp = _now()
                        if not any(record.get("时刻") == stamp for record in history):
                            history.append(
                                {
                                    "时刻": stamp,
                                    "原投递编号": original["id"],
                                    "原投递引用": original_ref,
                                    "执行者": original.get("worker"),
                                    "租约到期": original.get("expires"),
                                }
                            )
                        item.update(
                            {
                                "结论": ITEM_PENDING,
                                "实际队列编号": None,
                                "重放引用": None,
                                "原投递编号": original["id"],
                                "原投递状态": state,
                                "办理中证据": history,
                                "说明": evidence + "；保留办理中证据，不签发重放投递，待原投递签收后续办",
                            }
                        )
                    elif state == "待领取":
                        item.update(
                            {
                                "结论": ITEM_BLOCKED,
                                "实际队列编号": None,
                                "重放引用": None,
                                "原投递编号": original["id"],
                                "原投递状态": state,
                                "说明": (
                                    f"原投递 {original_ref} 尚未签收（无完成回执），不可办理重放，"
                                    "待原投递完成后再续办"
                                ),
                            }
                        )
                    else:
                        # 原投递已完成，具备重放资格；先看交叠项是否已有执行者。
                        owner = ownership.get(serial)
                        if owner is not None:
                            item.update(
                                {
                                    "结论": ITEM_OVERLAP,
                                    "实际队列编号": owner["实际队列编号"],
                                    "重放引用": owner.get("重放引用"),
                                    "原投递编号": original["id"],
                                    "原投递状态": state,
                                    "执行者": owner.get("执行者"),
                                    "执行回执编号": owner.get("回执编号"),
                                    "说明": (
                                        f"序号{serial}已由岗位「{owner.get('执行者')}」在回执 "
                                        f"{owner.get('回执编号')} 签发，队列编号 {owner['实际队列编号']}；"
                                        "交叠项只能有一个执行者，本岗无需重复签发，可凭此核对等待或补批"
                                    ),
                                }
                            )
                        else:
                            try:
                                queued = enqueue(
                                    Delivery(
                                        reference=replay_ref,
                                        message=REPLAY_MESSAGE.format(serial=serial),
                                    )
                                )
                            except DispatchInterrupt as exc:
                                # 中断发生在插入之前，序号没有入队；记录后立即落盘已办段。
                                item.update(
                                    {
                                        "结论": ITEM_INTERRUPTED,
                                        "实际队列编号": None,
                                        "重放引用": replay_ref,
                                        "原投递编号": original["id"],
                                        "原投递状态": state,
                                        "说明": f"入队接口中断：{exc}；该序号尚未入队，可重试原申请续办",
                                    }
                                )
                                interrupted_ref = replay_ref
                                interrupted_serial = serial
                            else:
                                item.update(
                                    {
                                        "结论": ITEM_ISSUED,
                                        "实际队列编号": queued["id"],
                                        "重放引用": replay_ref,
                                        "原投递编号": original["id"],
                                        "原投递状态": state,
                                        "本次新建": bool(queued.get("created")),
                                        "说明": (
                                            f"已创建重放投递 {replay_ref}，实际队列编号 {queued['id']}"
                                            if queued.get("created")
                                            else f"重放投递 {replay_ref} 已在队列中（编号 {queued['id']}），未重复入队"
                                        ),
                                    }
                                )
                                ownership[serial] = {
                                    "执行者": operator,
                                    "回执编号": receipt["id"],
                                    "实际队列编号": queued["id"],
                                    "重放引用": replay_ref,
                                }

                if existing:
                    existing.update(item)
                else:
                    receipt["items"].append(item)

            receipt["items"].sort(key=lambda each: int(each["序号"]))
            _refresh_receipt(receipt)

            # 中断：先把已完成的段和中断点持久化，再对外报错，保证部分成功不丢失。
            if interrupted_serial is not None:
                receipt["中断记录"].append(
                    {
                        "时刻": _now(),
                        "序号": interrupted_serial,
                        "重放引用": interrupted_ref,
                        "岗位": operator,
                        "原因": "入队接口中断",
                    }
                )
                receipt["中断记录"] = receipt["中断记录"][-10:]
                _persist_receipts(touched)
                # 重新读取，确保后续回写申请时引用的是落盘后的同批记录。
                receipts = _reload_receipts()
                with store.edit(MODULE):
                    live_entry = store.find(MODULE, replay_id)
                    if live_entry is not None:
                        _backfill_entry(
                            live_entry,
                            receipts,
                            replay_id=replay_id,
                            operator=operator,
                            interrupted=True,
                        )
                raise HTTPException(
                    status_code=503,
                    detail={
                        "message": "重放受理在入队接口处中断，已发段已落盘，可重试原申请续办",
                        "中断序号": interrupted_serial,
                        "重放引用": interrupted_ref,
                        "回执编号": [r["id"] for r in touched],
                        "待续办序号": live_entry.get("待续办序号"),
                    },
                )

        # 正常完成：一次性持久化本申请涉及的全部回执。
        _persist_receipts(touched)

        with store.edit(MODULE):
            live_entry = store.find(MODULE, replay_id)
            if live_entry is None:
                raise HTTPException(404, f"重放申请 {replay_id} 不存在或已归档")
            _backfill_entry(
                live_entry,
                _reload_receipts(),
                replay_id=replay_id,
                operator=operator,
                interrupted=False,
            )
            return dict(live_entry)
