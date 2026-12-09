"""Data contracts for holiday burst batch planning, rollback guarding, and stream processing."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class SafeParsedItem:
    """Result of defensively parsing one raw holiday upload row.

    A corrupted missing-measurement placeholder never aborts the whole batch:
    the row is quarantined as a parse defect while valid stores still flow through.
    """

    index: int
    host_id: str
    raw_payload: dict[str, Any]
    parse_ok: bool
    is_pad: bool
    defect_reason: str | None
    total_cages: int
    stay_count: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BatchPlanGroup:
    """One planned micro-batch: either a merged cross-store group or a dedicated single-store batch."""

    group_id: str
    indices: tuple[int, ...]
    host_ids: tuple[str, ...]
    merge_decision: str  # CROSS_STORE_MERGED | DEDICATED_LARGE_HOST | DEDICATED_SINGLE
    decision_reason: str
    dominant_host_id: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "indices": list(self.indices),
            "host_ids": list(self.host_ids),
            "merge_decision": self.merge_decision,
            "decision_reason": self.decision_reason,
            "dominant_host_id": self.dominant_host_id,
        }


@dataclass(frozen=True)
class HolidayBatchPlan:
    """Deterministic split of one holiday upload into independently processable micro-batches."""

    plan_id: str
    groups: tuple[BatchPlanGroup, ...]
    valid_item_count: int
    defect_item_count: int
    padded_skipped: int
    merged_group_count: int
    dedicated_group_count: int
    policy_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "groups": [g.to_dict() for g in self.groups],
            "valid_item_count": self.valid_item_count,
            "defect_item_count": self.defect_item_count,
            "padded_skipped": self.padded_skipped,
            "merged_group_count": self.merged_group_count,
            "dedicated_group_count": self.dedicated_group_count,
            "policy_digest": self.policy_digest,
        }


@dataclass(frozen=True)
class DefectiveItem:
    """A raw row that could not be parsed into a valid feature input."""

    index: int
    host_id: str
    defect_reason: str
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BatchFeatureGroup:
    """Outcome of processing one planned micro-batch, including per-packet invariance evidence."""

    group_id: str
    merge_decision: str
    decision_reason: str
    packet_ledger_ids: tuple[str, ...]
    host_ids: tuple[str, ...]
    feature_digests: tuple[str, ...]
    served_count: int
    suppressed_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "merge_decision": self.merge_decision,
            "decision_reason": self.decision_reason,
            "packet_ledger_ids": list(self.packet_ledger_ids),
            "host_ids": list(self.host_ids),
            "feature_digests": list(self.feature_digests),
            "served_count": self.served_count,
            "suppressed_count": self.suppressed_count,
        }


@dataclass(frozen=True)
class HolidayBatchReport:
    """Full holiday burst report: packets, defects, plan, rollback suppression, and resource stats."""

    plan: HolidayBatchPlan
    packets: tuple[Any, ...]
    groups: tuple[BatchFeatureGroup, ...]
    defects: tuple[DefectiveItem, ...]
    suppressed_rollback_count: int
    published_count: int
    cache_hits: int
    quarantined_count: int
    cold_start_count: int
    peak_memory_bytes: int
    processed_in_order: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan": self.plan.to_dict(),
            "packets": [p.to_dict() for p in self.packets],
            "groups": [g.to_dict() for g in self.groups],
            "defects": [d.to_dict() for d in self.defects],
            "suppressed_rollback_count": self.suppressed_rollback_count,
            "published_count": self.published_count,
            "cache_hits": self.cache_hits,
            "quarantined_count": self.quarantined_count,
            "cold_start_count": self.cold_start_count,
            "peak_memory_bytes": self.peak_memory_bytes,
            "processed_in_order": self.processed_in_order,
        }


@dataclass(frozen=True)
class RollbackReceipt:
    """Audit receipt marking a feature view version as rolled back and publish-blocked."""

    view_id: str
    namespace: str
    version_num: int
    reason: str
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
