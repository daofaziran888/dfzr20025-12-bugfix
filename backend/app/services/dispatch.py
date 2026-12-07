"""派发日志领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class DispatchService(BaseModuleService):
    MODULE = "dispatch"
    ENTITY = "派发记录"
    OPERATION_TERM = "提交确认"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "派发时间", "接收端", "任务类型", "任务编号", "租约到期", "回执状态",
        "记录员", "实际处置", "核对回执", "复查时间", "复查人",
    ]
    REQUIRED_FIELDS = ["派发时间", "接收端", "任务类型"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {
        "提交确认": "待确认",
        "提交派发记录": "已确认",
        "撤回记录": "已撤回",
        # Re-check a registration against the live queue and record the outcome.
        "核对待领": "待确认",
        "核对签收": "已确认",
    }
    NEGATIVE_ACTIONS = ["撤回记录"]

    @contextmanager
    def registration_edit(self):
        """Open the dispatch registration transaction.

        Callers that already hold the store transaction (the verification
        action) must not try to open a second one.
        """

        if store.active.get() is not None:
            yield store.rows(self.MODULE)
            return
        with store.edit(self.MODULE):
            yield store.rows(self.MODULE)

    def rows(self) -> list[dict[str, Any]]:
        return store.rows(self.MODULE)

    def _create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        entry, errors = super()._create_entry(values)
        if entry is not None:
            entry.setdefault("实际处置", "")
            entry.setdefault("核对回执", "")
            entry.setdefault("复查时间", "")
            entry.setdefault("复查人", "")
        return entry, errors

    def run_action(self, entry_id: int, action: str, **kwargs) -> tuple[dict[str, Any] | None, str]:
        if store.active.get() is not None:
            # Already inside the registration transaction (HTTP action path):
            # the queue opens its own connection, so verify first and then
            # update the record in place before the caller commits.
            return self._run_action(entry_id, action, **kwargs)
        if action in ("核对待领", "核对签收"):
            entry, message = self._run_action(entry_id, action, **kwargs)
            if entry is not None:
                with store.edit(self.MODULE):
                    rows = store.rows(self.MODULE)
                    stored = next(
                        (row for row in rows if int(row.get("id", -1)) == int(entry_id)), None
                    )
                    if stored is not None:
                        stored.update(entry)
            return entry, message
        return super().run_action(entry_id, action, **kwargs)

    def _run_action(
        self, entry_id: int, action: str, *,
        token: str | None = None, receipt: str | None = None,
        actor: str | None = None,
    ) -> tuple[dict[str, Any] | None, str]:
        if action not in ("核对待领", "核对签收"):
            return super()._run_action(entry_id, action)

        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        reference = str(entry.get("任务编号") or "")
        if not reference:
            return None, "缺少任务编号，无法核对待领状态"

        from app.dispatch_feature import verify_reference

        # The queue has its own transaction, so do not hold a nested store
        # write while verifying; the registration is updated below.
        item = verify_reference(
            reference,
            token=token,
            receipt=receipt,
            actor=actor,
            record=True,
            mirror=False,
        )
        status = item["status"]
        if status == "不存在":
            return None, f"编号 {reference} 在投递队列中不存在，无需重新投递"

        entry["实际处置"] = status
        entry["核对回执"] = receipt or token or ""
        entry["复查时间"] = item.get("recorded_at") or ""
        entry["复查人"] = actor or "调度员"
        if action == "核对签收":
            if status == "仍能领":
                return None, f"编号 {reference} 仍可领取，尚未办理，不能签收"
            entry["回执状态"] = "已完成" if status == "已办" else "执行中"
            entry["status"] = "已确认"
            entry["pending"] = False
        else:
            entry["回执状态"] = {
                "已办": "已完成",
                "执行中": "执行中",
                "仍能领": "待接收",
            }.get(status, entry.get("回执状态"))
            entry["status"] = "待确认" if status != "已办" else "已确认"
            entry["pending"] = status != "已办"
        return entry, f"{self.ENTITY}已核对：{status}"
