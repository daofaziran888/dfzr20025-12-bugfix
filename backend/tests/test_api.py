"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import tempfile
import time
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
    pending,
    verify_job,
    verify_jobs,
)
from app.intake_fields import PAYLOADS
from app.services import service_for
from app.store import store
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
                    "WORKBENCH_DB": str(Path(temp) / "workbench.db"),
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

    def test_backlog_beyond_recent_limit_includes_earliest(self):
        for index in range(105):
            enqueue(Delivery(reference=f"job-{index:03}", message="积压"))
        recent = jobs()
        self.assertEqual(100, len(recent))
        self.assertEqual("job-104", recent[0]["reference"])
        self.assertNotIn("job-000", {item["reference"] for item in recent})

        backlog = pending()
        self.assertEqual(105, backlog.total)
        self.assertEqual(105, len(backlog))
        self.assertEqual("job-000", backlog[0]["reference"])

        # The claim endpoint still hands out the earliest pending delivery.
        lease = claim(Lease(worker="receiver"))
        self.assertEqual(backlog[0]["id"], lease["id"])

    def test_expired_claim_is_claimable_but_keeps_previous_worker(self):
        for reference in ("A", "B", "C"):
            enqueue(Delivery(reference=reference, message="任务"))
        claim(Lease(worker="worker-a"))
        expired = claim(Lease(worker="old-worker", lease_seconds=0.01))
        time.sleep(0.02)

        backlog = {item["reference"]: item for item in pending()}
        self.assertNotIn("A", backlog)  # still held by worker-a
        self.assertTrue(backlog["B"]["claimable"])
        self.assertFalse(backlog["B"]["active"])
        self.assertEqual("old-worker", backlog["B"]["previous_worker"])
        self.assertIsNone(backlog["B"]["holder"])
        self.assertEqual("已到期", backlog["B"]["claim_status"])
        self.assertEqual("old-worker", jobs(state="pending")[0]["worker"])

        # Only the live holder can be asked for a receipt, never the stale one.
        expired_check = verify_job(expired["id"], token=expired["token"])
        self.assertEqual("仍能领", expired_check["status"])
        self.assertFalse(expired_check["token_valid"])

        # B can be handled in this round.
        replaced = claim(Lease(worker="worker-b"))
        self.assertEqual(expired["id"], replaced["id"])
        acknowledge(replaced["id"], Receipt(token=replaced["token"]))
        self.assertEqual("已办", verify_job(expired["id"])["status"])

    def test_pages_do_not_repeat_reviewed_tasks(self):
        for index in range(8):
            enqueue(Delivery(reference=f"page-{index:02}", message="积压"))
        first = pending(limit=3)
        seen = [item["reference"] for item in first]
        self.assertEqual(["page-00", "page-01", "page-02"], seen)
        self.assertTrue(first.next_cursor)

        # A new delivery and a completed receipt arrive between pages.
        enqueue(Delivery(reference="late", message="新投递"))
        lease = claim(Lease(worker="receiver"))
        acknowledge(lease["id"], Receipt(token=lease["token"]))

        pages = [first]
        cursor = first.next_cursor
        while cursor:
            page = pending(cursor=cursor, limit=3)
            pages.append(page)
            cursor = page.next_cursor
            self.assertLess(len(pages), 10)
        flat = [item["reference"] for page in pages for item in page]
        self.assertEqual(len(flat), len(set(flat)))
        self.assertNotIn("page-00", flat[1:])
        self.assertNotIn("late", flat)

        # The new delivery is picked up by the next round.
        self.assertIn("late", {item["reference"] for item in pending()})

    def test_default_recent_view_stays_newest_first(self):
        for index in range(120):
            enqueue(Delivery(reference=f"recent-{index:03}", message="消息"))
        recent = jobs()
        ids = [item["id"] for item in recent]
        self.assertEqual(sorted(ids, reverse=True), ids)
        self.assertEqual(120, ids[0])

    def test_dispatch_registration_records_verification(self):
        service = service_for("dispatch")
        registration = dict(
            id=99,
            status="待确认",
            pending=True,
            abnormal=False,
            任务编号="DISP-SAFE-900001",
        )
        with store.edit("dispatch"):
            store.rows("dispatch").append(registration)
        enqueue(Delivery(reference="DISP-SAFE-900001", message="任务"))
        lease = claim(Lease(worker="receiver", lease_seconds=0.01))
        time.sleep(0.02)

        entry, message = service.run_action(
            99, "核对待领", token=lease["token"], receipt="check-1", actor="调度员"
        )
        self.assertEqual("仍能领", entry["实际处置"])
        self.assertEqual("待接收", entry["回执状态"])
        self.assertIn("仍能领", message)

        replacement = claim(Lease(worker="receiver-2"))
        acknowledge(replacement["id"], Receipt(token=replacement["token"]))
        entry, _ = service.run_action(
            99, "核对待领", receipt="check-2", actor="调度员"
        )
        self.assertEqual("已办", entry["实际处置"])
        self.assertEqual("已完成", entry["回执状态"])

        stored = next(row for row in store.rows("dispatch") if row["id"] == 99)
        self.assertEqual("已办", stored["实际处置"])
        self.assertEqual("check-2", stored["核对回执"])
        self.assertEqual("调度员", stored["复查人"])

    def test_verification_targets_missing_reference_without_duplicate(self):
        result = verify_jobs(references=["missing-reference"], receipt="check-3")
        self.assertEqual(1, result["summary"]["missing"])
        self.assertEqual("不存在", result["items"][0]["status"])
        self.assertEqual([], jobs())

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()
