"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    acknowledge,
    claim,
    enqueue,
    jobs,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                    "WORKBENCH_DB": str(Path(temp) / "workbench.sqlite3"),
                },
            )
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                if key == "replay":
                    # 重放的起止序号或分段至少要给一组有效区间。
                    values["起始序号"] = "1"
                    values["截止序号"] = "2"
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()
