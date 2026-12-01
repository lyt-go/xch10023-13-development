"""分段重放端到端契约：两岗交叠核准、分段回执、中断续办与逐项说明。"""

import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import dispatch_feature
from app.main import app


class ReplayScenarioTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        workbench = Path(self.temp) / "workbench.sqlite3"
        dispatch = Path(self.temp) / "dispatch.sqlite3"
        self.enterContext(
            patch.dict(os.environ, {"WORKBENCH_DB": str(workbench), "DISPATCH_DB": str(dispatch)})
        )
        # 模块级中断钩子是进程内状态，每个用例从空集合开始。
        dispatch_feature._pending_faults.clear()
        self.client = TestClient(app)

    # ----- 辅助函数 -----
    def create_original(self, serial: int):
        return self.client.post(
            "/api/dispatch/jobs",
            json={"reference": f"ORD-{serial}", "message": f"原投递序号{serial}"},
        ).json()

    def claim(self, serial: int, worker: str):
        lease = self.client.post("/api/dispatch/claim", json={"worker": worker}).json()
        self.assertEqual(lease["id"], self.original_id(serial))
        return lease

    def original_id(self, serial: int) -> int:
        return dispatch_feature.find_delivery(f"ORD-{serial}")["id"]

    def ack(self, job_id: int, token: str):
        return self.client.post(f"/api/dispatch/jobs/{job_id}/ack", json={"token": token})

    def create_replay(self, start: int, end: int, operator: str, reason: str = "批量重放"):
        response = self.client.post(
            "/api/intake/replay",
            json={
                "起始序号": str(start),
                "截止序号": str(end),
                "重放原因": reason,
                "负责人": operator,
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()["entry"]

    def submit(self, entry_id: int):
        response = self.client.post(
            f"/api/replay/{entry_id}/actions", json={"action": "提交确认"}
        )
        self.assertEqual(response.status_code, 200, response.text)

    def approve(self, entry_id: int, operator: str):
        return self.client.post(
            f"/api/replay/{entry_id}/actions",
            json={"action": "核准重放", "值班岗位": operator},
        )

    def receipts(self, replay_id: int):
        response = self.client.get(
            "/api/replay_receipt", params={"重放申请编号": replay_id}
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        return body["items"]

    def store_rows(self, module: str):
        from app.store import store

        return store.rows(module)

    def item(self, receipt: dict, serial: int) -> dict:
        return next(i for i in receipt["items"] if int(i["序号"]) == serial)

    def replay_queue_rows(self):
        jobs = self.client.get("/api/dispatch/jobs").json()
        return sorted(
            (job for job in jobs if job["reference"].startswith("REPLAY-S")),
            key=lambda job: job["reference"],
        )

    # ----- 主剧本 -----
    def test_overlapping_applications_with_interrupt_and_recovery(self):
        # 原投递布局：101/102/103/107 已签收；104 执行中（回执迟到）；
        # 105 不存在（空段）；106 待领取（不可办理）。
        # 逐条建领：claim 取最旧可领取项，必须保证领取时队列里只有这一条待领取。
        for serial, worker in [
            (101, "node-a"), (102, "node-b"), (103, "node-c"), (107, "node-d")
        ]:
            self.create_original(serial)
            lease = self.claim(serial, worker)
            self.ack(lease["id"], lease["token"])
        self.create_original(104)
        lease_104 = self.claim(104, "node-e")
        self.create_original(106)  # 106 保留待领取

        entry_a = self.create_replay(101, 104, "值班一岗")
        entry_b = self.create_replay(103, 107, "值班二岗")
        self.submit(entry_a["id"])
        self.submit(entry_b["id"])

        # 先签第一份申请的一部分：入队接口在序号 102 处中断一次。
        dispatch_feature.arm_interrupt("REPLAY-S102")
        interrupted = self.approve(entry_a["id"], "值班一岗")
        self.assertEqual(interrupted.status_code, 503)
        detail = interrupted.json()["detail"]
        self.assertEqual(detail["中断序号"], 102)
        self.assertEqual(detail["重放引用"], "REPLAY-S102")

        # 中断后：101 已先入队，102 中断未落库，103 继续入队。
        rows = self.replay_queue_rows()
        self.assertEqual([row["reference"] for row in rows], ["REPLAY-S101", "REPLAY-S103"])

        receipts_a = self.receipts(entry_a["id"])
        self.assertEqual(len(receipts_a), 1)
        receipt_a = receipts_a[0]
        # 落盘记录按 id 唯一，中断续办不得产生同 id 重复回执。
        raw_receipts = self.store_rows("replay_receipt")
        self.assertEqual(
            [row["id"] for row in raw_receipts],
            sorted(row["id"] for row in raw_receipts),
        )
        self.assertEqual(len({row["id"] for row in raw_receipts}), len(raw_receipts))
        self.assertEqual(receipt_a["status"], "办理中")
        self.assertEqual(self.item(receipt_a, 103)["结论"], "已签发")
        self.assertEqual(
            self.item(receipt_a, 103)["实际队列编号"],
            next(r["id"] for r in rows if r["reference"] == "REPLAY-S103"),
        )
        self.assertEqual(self.item(receipt_a, 101)["结论"], "已签发")
        self.assertEqual(self.item(receipt_a, 102)["结论"], "中断")
        self.assertIsNone(self.item(receipt_a, 102)["实际队列编号"])

        # 仍在执行的原投递 104：保留办理中证据，不假报重放成功。
        item_104 = self.item(receipt_a, 104)
        self.assertEqual(item_104["结论"], "办理中")
        self.assertIsNone(item_104["实际队列编号"])
        self.assertEqual(item_104["原投递编号"], self.original_id(104))
        self.assertEqual(item_104["原投递状态"], "执行中")
        evidence = item_104["办理中证据"]
        self.assertTrue(evidence)
        self.assertEqual(evidence[-1]["执行者"], "node-e")
        self.assertEqual(evidence[-1]["租约到期"], lease_104["expires"])

        # 第一份申请中断后仍是待确认，可重试。
        paused_a = self.client.get(f"/api/replay/{entry_a['id']}").json()
        self.assertEqual(paused_a["status"], "待确认")
        self.assertEqual(paused_a["已签发序号"], [101, 103])
        self.assertIn(102, paused_a["待续办序号"])
        self.assertIn(104, paused_a["待续办序号"])

        # 提交第二份申请并完成原序号 104 的迟到回执。
        self.ack(lease_104["id"], lease_104["token"])
        approved_b = self.approve(entry_b["id"], "值班二岗")
        self.assertEqual(approved_b.status_code, 200, approved_b.text)
        entry_b_after = approved_b.json()["entry"]

        receipts_b = self.receipts(entry_b["id"])
        self.assertEqual(len(receipts_b), 1)
        receipt_b = receipts_b[0]
        # 103 已被一岗签发：交叠项只有一个执行者，二岗拿到重叠说明和同一队列编号。
        overlap_103 = self.item(receipt_b, 103)
        self.assertEqual(overlap_103["结论"], "重叠已重放")
        self.assertEqual(overlap_103["执行者"], "值班一岗")
        self.assertEqual(overlap_103["执行回执编号"], receipt_a["id"])
        self.assertEqual(
            overlap_103["实际队列编号"],
            next(r["id"] for r in rows if r["reference"] == "REPLAY-S103"),
        )
        # 104 此时原投递已签收，二岗实际签发。
        issued_104 = self.item(receipt_b, 104)
        self.assertEqual(issued_104["结论"], "已签发")
        # 空段与不可办理逐项说明。
        self.assertEqual(self.item(receipt_b, 105)["结论"], "空段")
        self.assertIn("不存在原投递", self.item(receipt_b, 105)["说明"])
        blocked_106 = self.item(receipt_b, 106)
        self.assertEqual(blocked_106["结论"], "不可办理")
        self.assertEqual(blocked_106["原投递状态"], "待领取")
        self.assertIn("尚未签收", blocked_106["说明"])
        self.assertEqual(self.item(receipt_b, 107)["结论"], "已签发")

        # 二岗申请仍有待续办项（空段 105、不可办理 106），回执保持办理中。
        self.assertEqual(receipt_b["status"], "办理中")
        self.assertEqual(entry_b_after["status"], "待确认")
        self.assertEqual(entry_b_after["已签发序号"], [104, 107])
        self.assertEqual(entry_b_after["待续办序号"], [105, 106])

        rows = self.replay_queue_rows()
        self.assertEqual(
            [row["reference"] for row in rows],
            ["REPLAY-S101", "REPLAY-S103", "REPLAY-S104", "REPLAY-S107"],
        )
        queue_id = {row["reference"]: row["id"] for row in rows}

        # 恢复后重试第一份申请：102 补签，104 发现二岗已签（重叠），已发的 103 不重复入队。
        retried_a = self.approve(entry_a["id"], "值班一岗")
        self.assertEqual(retried_a.status_code, 200, retried_a.text)
        entry_a_after = retried_a.json()["entry"]
        receipt_a = self.receipts(entry_a["id"])[0]
        self.assertEqual(self.item(receipt_a, 101)["结论"], "已签发")
        self.assertEqual(self.item(receipt_a, 102)["结论"], "已签发")
        self.assertEqual(self.item(receipt_a, 103)["结论"], "已签发")
        overlap_104_a = self.item(receipt_a, 104)
        self.assertEqual(overlap_104_a["结论"], "重叠已重放")
        self.assertEqual(overlap_104_a["执行者"], "值班二岗")
        self.assertEqual(overlap_104_a["实际队列编号"], queue_id["REPLAY-S104"])
        # 办理中证据随历史保留，没有假报过成功。
        self.assertTrue(overlap_104_a.get("办理中证据"))
        self.assertEqual(receipt_a["status"], "待签发")
        self.assertEqual(entry_a_after["status"], "已确认")
        self.assertEqual(entry_a_after["待续办序号"], [])

        # 再重试第二份申请：全部终态，不新增任何队列记录。
        retried_b = self.approve(entry_b["id"], "值班二岗")
        self.assertEqual(retried_b.status_code, 200, retried_b.text)

        rows_final = self.replay_queue_rows()
        self.assertEqual(
            [row["reference"] for row in rows_final],
            ["REPLAY-S101", "REPLAY-S102", "REPLAY-S103", "REPLAY-S104", "REPLAY-S107"],
        )
        self.assertEqual(len(rows_final), 5)

        # 两份回执各自查看实际投递编号；同一序号在两份申请里指向同一队列编号。
        receipt_a = self.receipts(entry_a["id"])[0]
        receipt_b = self.receipts(entry_b["id"])[0]
        # 全程只有两份回执（每申请一段），重试既不新增也不重复。
        all_receipt_rows = self.store_rows("replay_receipt")
        self.assertEqual(len(all_receipt_rows), 2)
        self.assertEqual(len({row["id"] for row in all_receipt_rows}), 2)
        self.assertEqual(
            self.item(receipt_a, 103)["实际队列编号"],
            self.item(receipt_b, 103)["实际队列编号"],
        )
        self.assertEqual(
            self.item(receipt_a, 104)["实际队列编号"],
            self.item(receipt_b, 104)["实际队列编号"],
        )
        for serial in (101, 102, 103, 104, 107):
            job = dispatch_feature.find_delivery(f"REPLAY-S{serial}")
            self.assertIsNotNone(job)
            # 回写编号与投递队列真实主键一致。
            owners = [
                item
                for receipt in (receipt_a, receipt_b)
                for item in receipt["items"]
                if int(item["序号"]) == serial and item.get("实际队列编号") is not None
            ]
            self.assertTrue(owners)
            for item in owners:
                self.assertEqual(item["实际队列编号"], job["id"])

        # 原始投递一条不少，重放引用与原投递分离。
        all_jobs = self.client.get("/api/dispatch/jobs").json()
        originals = sorted(
            job["id"] for job in all_jobs if job["reference"].startswith("ORD-")
        )
        self.assertEqual(len(originals), 6)

    def test_multi_segment_application_creates_one_receipt_per_segment(self):
        for serial in (201, 202, 210):
            lease = self.claim_after_create(serial, "node")
            self.ack(lease["id"], lease["token"])
        response = self.client.post(
            "/api/intake/replay",
            json={
                "起始序号": "201",
                "截止序号": "210",
                "重放原因": "多段重放",
                "负责人": "值班一岗",
                "分段": [
                    {"起始序号": 201, "截止序号": 202},
                    {"起始序号": 210, "截止序号": 210},
                ],
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        entry = response.json()["entry"]
        self.assertEqual(entry["分段"], [
            {"起始序号": 201, "截止序号": 202},
            {"起始序号": 210, "截止序号": 210},
        ])
        approved = self.approve(entry["id"], "值班一岗")
        self.assertEqual(approved.status_code, 200, approved.text)
        receipts = self.receipts(entry["id"])
        self.assertEqual(len(receipts), 2)
        spans = sorted((r["起始序号"], r["截止序号"]) for r in receipts)
        self.assertEqual(spans, [(201, 202), (210, 210)])
        self.assertEqual(
            [row["reference"] for row in self.replay_queue_rows()],
            ["REPLAY-S201", "REPLAY-S202", "REPLAY-S210"],
        )
        # 再次核准不重复入队、不重复建回执。
        again = self.approve(entry["id"], "值班一岗")
        self.assertEqual(again.status_code, 200)
        self.assertEqual(len(self.receipts(entry["id"])), 2)
        self.assertEqual(len(self.replay_queue_rows()), 3)

    def claim_after_create(self, serial: int, worker: str):
        self.create_original(serial)
        return self.claim(serial, worker)

    def test_concurrent_approvals_issue_each_serial_once(self):
        for serial in range(301, 305):
            lease = self.claim_after_create(serial, "node")
            self.ack(lease["id"], lease["token"])
        first = self.create_replay(301, 304, "值班一岗")
        second = self.create_replay(301, 304, "值班二岗")
        errors: list[Exception] = []

        def run(entry_id: int, operator: str):
            try:
                response = self.approve(entry_id, operator)
                if response.status_code != 200:
                    errors.append(RuntimeError(response.text))
            except Exception as exc:  # pragma: no cover - 并发失败时暴露原因
                errors.append(exc)

        threads = [
            threading.Thread(target=run, args=(first["id"], "值班一岗")),
            threading.Thread(target=run, args=(second["id"], "值班二岗")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])

        rows = self.replay_queue_rows()
        self.assertEqual(
            [row["reference"] for row in rows],
            ["REPLAY-S301", "REPLAY-S302", "REPLAY-S303", "REPLAY-S304"],
        )
        all_receipts = self.client.get("/api/replay_receipt").json()["items"]
        issued = [
            item
            for receipt in all_receipts
            for item in receipt["items"]
            if item["结论"] == "已签发"
        ]
        overlaps = [
            item
            for receipt in all_receipts
            for item in receipt["items"]
            if item["结论"] == "重叠已重放"
        ]
        serials_issued = sorted(int(item["序号"]) for item in issued)
        self.assertEqual(serials_issued, [301, 302, 303, 304])
        self.assertEqual(len(overlaps), 4)
        # 交叠双方回写的实际队列编号完全一致。
        for serial in (301, 302, 303, 304):
            linked = [
                item["实际队列编号"]
                for receipt in all_receipts
                for item in receipt["items"]
                if int(item["序号"]) == serial
            ]
            self.assertEqual(len(set(linked)), 1)

    def test_segment_only_intake_derives_covering_range(self):
        # 只给分段、不给顶层起止序号：服务从各段派生整单覆盖范围。
        response = self.client.post(
            "/api/intake/replay",
            json={
                "重放原因": "纯分段",
                "负责人": "值班一岗",
                "分段": [
                    {"起始序号": 11, "截止序号": 12},
                    {"起始序号": 20, "截止序号": 25},
                ],
            },
        )
        self.assertEqual(response.status_code, 201, response.text)
        entry = response.json()["entry"]
        self.assertEqual(entry["起始序号"], 11)
        self.assertEqual(entry["截止序号"], 25)
        self.assertEqual(len(entry["分段"]), 2)

        # 既没有顶层区间也没有分段时被契约拒绝。
        rejected = self.client.post(
            "/api/intake/replay", json={"重放原因": "缺区间"}
        )
        self.assertEqual(rejected.status_code, 422)

    def test_validation_and_withdrawn_guard(self):
        bad = self.client.post(
            "/api/intake/replay",
            json={
                "起始序号": "1",
                "截止序号": "9",
                "重放原因": "坏分段",
                "分段": [{"起始序号": 9, "截止序号": 1}],
            },
        )
        self.assertEqual(bad.status_code, 422)

        entry = self.create_replay(401, 402, "值班一岗")
        withdraw = self.client.post(
            f"/api/replay/{entry['id']}/actions", json={"action": "撤回记录"}
        )
        self.assertEqual(withdraw.status_code, 200)
        refused = self.approve(entry["id"], "值班一岗")
        self.assertEqual(refused.status_code, 409)

        response = self.client.post(
            "/api/intake/replay",
            json={
                "起始序号": "403",
                "截止序号": "403",
                "重放原因": "缺少值班岗位",
            },
        )
        self.assertEqual(response.status_code, 201)
        missing_operator = response.json()["entry"]
        no_operator = self.client.post(
            f"/api/replay/{missing_operator['id']}/actions",
            json={"action": "核准重放"},
        )
        self.assertEqual(no_operator.status_code, 422)


if __name__ == "__main__":
    unittest.main()
