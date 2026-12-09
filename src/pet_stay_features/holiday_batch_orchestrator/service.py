"""Service facade orchestrating holiday burst batch planning, processing, and audit logging."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from pet_stay_features.core.kennel_wal import KennelWalStore, stable_json_digest
from pet_stay_features.holiday_batch_orchestrator.batch_planner import (
    HolidayBatchPolicy,
    StoreBurstCounter,
    derive_plan_id,
    plan_holiday_batches,
)
from pet_stay_features.holiday_batch_orchestrator.contracts import (
    HolidayBatchPlan,
    HolidayBatchReport,
    RollbackReceipt,
)
from pet_stay_features.holiday_batch_orchestrator.defect_guard import parse_holiday_stream
from pet_stay_features.holiday_batch_orchestrator.rollback_guard import RollbackGuardService
from pet_stay_features.holiday_batch_orchestrator.stream_processor import BoundedMemoryStreamProcessor
from pet_stay_features.pet_feature_ledger.service import PetFeatureLedgerService


class HolidayBatchOrchestratorService:
    """Coordinates the full holiday burst path while preserving single-host batch invariance."""

    def __init__(
        self,
        wal: KennelWalStore,
        ledger_service: PetFeatureLedgerService,
        policy: HolidayBatchPolicy | None = None,
        burst_counter: StoreBurstCounter | None = None,
    ) -> None:
        self.wal = wal
        self.ledger = ledger_service
        self.policy = policy or HolidayBatchPolicy()
        self.burst_counter = burst_counter or StoreBurstCounter(self.policy.large_host_burst_threshold)
        self.rollback_guard = RollbackGuardService(wal)
        self.processor = BoundedMemoryStreamProcessor(
            ledger_service, self.rollback_guard, self.policy, self.burst_counter
        )

    def plan_only(
        self,
        raw_slices: Sequence[Mapping[str, Any]],
        watermark_utc: str,
    ) -> HolidayBatchPlan:
        """Defensively parse and plan micro-batches without mutating streaming burst state."""
        items = parse_holiday_stream(raw_slices)
        plan_id = derive_plan_id(raw_slices, watermark_utc)
        # An isolated counter makes the preview deterministic and keeps the long-lived streaming
        # counter untouched, so the run below classifies burst windows from a clean slate too.
        preview_counter = StoreBurstCounter(self.policy.large_host_burst_threshold)
        return plan_holiday_batches(items, self.policy, preview_counter, plan_id)

    def assemble_holiday_batch(
        self,
        raw_slices: Sequence[Mapping[str, Any]],
        watermark_utc: str,
        target_view_id: str | None = None,
        record_wal: bool = True,
        record_decisions: bool = True,
    ) -> HolidayBatchReport:
        """Run the full defensive, planned, memory-bounded, rollback-guarded holiday pipeline."""
        # Plan preview (deterministic split) drives the audit ledger; execution replays the same
        # OnlineBatchPlanner logic via the streaming processor, so split and run cannot diverge.
        plan = self.plan_only(raw_slices, watermark_utc)
        if record_decisions:
            self._record_plan_decisions(plan)
        report = self.processor.stream(
            raw_slices=raw_slices,
            plan=plan,
            watermark_utc=watermark_utc,
            target_view_id=target_view_id,
            record_wal=record_wal,
        )
        if record_wal:
            self.rollback_guard.reconcile_no_rolled_back_ledger_rows()
        return report

    def rollback_view(self, view_id: str, reason: str) -> RollbackReceipt:
        """Withdraw a feature view version so in-flight and future packets cannot publish."""
        return self.rollback_guard.rollback_view(view_id, reason)

    def list_batch_decisions(self, plan_id: str | None = None) -> list[dict[str, Any]]:
        """Return recorded merge/no-merge decisions with their justification reasons."""
        return self.wal.list_batch_decisions(plan_id)

    def _record_plan_decisions(self, plan: HolidayBatchPlan) -> None:
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        for group in plan.groups:
            decision_id = stable_json_digest(
                {
                    "plan_id": plan.plan_id,
                    "group_id": group.group_id,
                    "indices": list(group.indices),
                }
            )
            self.wal.append_batch_decision(
                {
                    "decision_id": decision_id,
                    "plan_id": plan.plan_id,
                    "group_id": group.group_id,
                    "host_ids_json": json.dumps(list(group.host_ids), ensure_ascii=False, sort_keys=True),
                    "merge_decision": group.merge_decision,
                    "decision_reason": group.decision_reason,
                    "recorded_at": now_iso,
                }
            )
