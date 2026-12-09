"""Deterministic holiday micro-batch planning with merge/no-merge justification.

Cross-store merging amortizes per-batch overhead and shortens holiday latency, but a sudden
burst from a large store must not occupy a shared micro-batch and starve newly onboarded
stores (head-of-line blocking). The planner makes the merge decision itself and records the
machine-readable reason for every group so the choice is auditable in the WAL ledger.

Invariance: whether a store is treated as large depends only on store-local state — its cage
footprint (structural size) and its own recent burst window — never on which other stores
happen to share the upload. Re-splitting one batch therefore yields the same per-store merge
verdict, and because feature math always runs through the single-host pipeline, identical
per-store features and cold-start admission decisions.

The same :class:`OnlineBatchPlanner` backs both the one-shot :func:`plan_holiday_batches`
(used for plan previews) and the streaming processor, so planning and execution can never
diverge on how a batch is split.
"""

from __future__ import annotations

import hashlib
from collections import OrderedDict
from typing import Iterator, Sequence

from pet_stay_features.core.kennel_wal import stable_json_digest
from pet_stay_features.holiday_batch_orchestrator.contracts import (
    BatchPlanGroup,
    HolidayBatchPlan,
    SafeParsedItem,
)

MERGE_CROSS_STORE = "CROSS_STORE_MERGED"
MERGE_DEDICATED_LARGE = "DEDICATED_LARGE_HOST"
MERGE_DEDICATED_SINGLE = "DEDICATED_SINGLE"


class HolidayBatchPolicy:
    """Thresholds governing micro-batch sizing and large-store isolation."""

    def __init__(
        self,
        target_batch_size: int = 32,
        large_host_burst_threshold: int = 8,
        max_merge_group_size: int = 32,
        cold_start_min_stays: int = 8,
        large_host_cage_threshold: int = 40,
    ) -> None:
        self.target_batch_size = max(1, int(target_batch_size))
        self.large_host_burst_threshold = max(1, int(large_host_burst_threshold))
        self.max_merge_group_size = max(1, int(max_merge_group_size))
        self.cold_start_min_stays = max(0, int(cold_start_min_stays))
        self.large_host_cage_threshold = max(1, int(large_host_cage_threshold))

    def policy_digest(self) -> str:
        return stable_json_digest(
            {
                "target_batch_size": self.target_batch_size,
                "large_host_burst_threshold": self.large_host_burst_threshold,
                "max_merge_group_size": self.max_merge_group_size,
                "cold_start_min_stays": self.cold_start_min_stays,
                "large_host_cage_threshold": self.large_host_cage_threshold,
            }
        )


class StoreBurstCounter:
    """Per-store rolling burst window used to classify a repeating store independently of split.

    Only the last ``window_size`` accepted item indices per store are retained, so memory stays
    bounded regardless of total holiday volume. A store is "bursting" once its recent item count
    reaches the policy threshold; classification is recomputed per item from store-local state.
    """

    def __init__(self, burst_threshold: int, window_size: int | None = None) -> None:
        self.burst_threshold = max(1, int(burst_threshold))
        self.window_size = max(self.burst_threshold, int(window_size or burst_threshold * 2))
        self._windows: OrderedDict[str, list[int]] = OrderedDict()

    def is_large_burst(self, host_id: str, total_cages: int, item_index: int) -> bool:
        window = self._windows.setdefault(host_id, [])
        window.append(item_index)
        if len(window) > self.window_size:
            del window[: len(window) - self.window_size]
        return len(window) >= self.burst_threshold

    def known_hosts(self) -> tuple[str, ...]:
        return tuple(self._windows.keys())


class OnlineBatchPlanner:
    """Incrementally emits closed micro-batch groups while holding only the open group(s)."""

    def __init__(self, policy: HolidayBatchPolicy, burst_counter: StoreBurstCounter) -> None:
        self.policy = policy
        self.burst_counter = burst_counter
        self.cap = min(policy.target_batch_size, policy.max_merge_group_size)
        self._merged_indices: list[int] = []
        self._merged_hosts: list[str] = []
        self._dedicated_indices: list[int] = []
        self._dedicated_host: str | None = None
        self._dedicated_reason: str | None = None
        self._group_seq = 0
        self._merge_seq = 0
        self.valid_item_count = 0
        self.defect_item_count = 0
        self.padded_skipped = 0

    def observe(self, item: SafeParsedItem) -> list[BatchPlanGroup]:
        """Feed one parsed item and return any micro-batch groups that just closed."""
        if item.is_pad:
            self.padded_skipped += 1
            return []
        if not item.parse_ok:
            self.defect_item_count += 1
            return []
        self.valid_item_count += 1

        burst_flag = self.burst_counter.is_large_burst(item.host_id, item.total_cages, item.index)
        structurally_large = item.total_cages >= self.policy.large_host_cage_threshold
        closed: list[BatchPlanGroup] = []

        if structurally_large or burst_flag:
            reason = (
                f"host {item.host_id} structurally large (total_cages={item.total_cages} "
                f">= threshold {self.policy.large_host_cage_threshold})"
                if structurally_large
                else f"host {item.host_id} reached burst threshold {self.policy.large_host_burst_threshold}"
            )
            if self._dedicated_host is not None and self._dedicated_host != item.host_id:
                closed.append(self._flush_dedicated())
            if self._merged_indices:
                closed.append(self._flush_merged())
            self._dedicated_host = item.host_id
            self._dedicated_reason = reason
            self._dedicated_indices.append(item.index)
            return closed

        if self._dedicated_indices:
            closed.append(self._flush_dedicated())
        self._merged_indices.append(item.index)
        self._merged_hosts.append(item.host_id)
        if len(self._merged_indices) >= self.cap:
            closed.append(self._flush_merged())
        return closed

    def finish(self) -> list[BatchPlanGroup]:
        """Flush any open buffers and return the final closed groups."""
        closed: list[BatchPlanGroup] = []
        if self._dedicated_indices:
            closed.append(self._flush_dedicated())
        if self._merged_indices:
            closed.append(self._flush_merged())
        return closed

    def _next_group_id(self, prefix: str) -> str:
        self._group_seq += 1
        return f"{prefix}-{self._group_seq:04d}"

    def _flush_merged(self) -> BatchPlanGroup:
        indices = tuple(self._merged_indices)
        hosts = tuple(dict.fromkeys(self._merged_hosts))
        self._merge_seq += 1
        group = BatchPlanGroup(
            group_id=self._next_group_id("grp"),
            indices=indices,
            host_ids=hosts,
            merge_decision=MERGE_CROSS_STORE,
            decision_reason=(
                f"{len(indices)} ordinary store rows packed under target_batch_size="
                f"{self.policy.target_batch_size}; no bursting/structurally-large host present"
            ),
            dominant_host_id=None,
        )
        self._merged_indices = []
        self._merged_hosts = []
        return self._label_single(group)

    def _flush_dedicated(self) -> BatchPlanGroup:
        host = self._dedicated_host or ""
        reason = self._dedicated_reason or f"host {host} isolated to protect new stores"
        indices = tuple(self._dedicated_indices)
        group = BatchPlanGroup(
            group_id=self._next_group_id("grp"),
            indices=indices,
            host_ids=(host,),
            merge_decision=MERGE_DEDICATED_LARGE,
            decision_reason=reason,
            dominant_host_id=host,
        )
        self._dedicated_indices = []
        self._dedicated_host = None
        self._dedicated_reason = None
        return group

    @staticmethod
    def _label_single(group: BatchPlanGroup) -> BatchPlanGroup:
        if group.merge_decision == MERGE_CROSS_STORE and len(group.host_ids) == 1:
            return BatchPlanGroup(
                group_id=group.group_id,
                indices=group.indices,
                host_ids=group.host_ids,
                merge_decision=MERGE_DEDICATED_SINGLE,
                decision_reason="only one eligible ordinary store in this upload; nothing to merge",
                dominant_host_id=group.host_ids[0],
            )
        return group


def plan_holiday_batches(
    items: Sequence[SafeParsedItem],
    policy: HolidayBatchPolicy,
    burst_counter: StoreBurstCounter,
    plan_id: str,
) -> HolidayBatchPlan:
    """Deterministically split parsed holiday items into planned micro-batches with reasons."""
    planner = OnlineBatchPlanner(policy, burst_counter)
    groups: list[BatchPlanGroup] = []
    for item in items:
        groups.extend(planner.observe(item))
    groups.extend(planner.finish())
    return HolidayBatchPlan(
        plan_id=plan_id,
        groups=tuple(groups),
        valid_item_count=planner.valid_item_count,
        defect_item_count=planner.defect_item_count,
        padded_skipped=planner.padded_skipped,
        merged_group_count=sum(1 for g in groups if g.merge_decision == MERGE_CROSS_STORE),
        dedicated_group_count=sum(1 for g in groups if g.merge_decision != MERGE_CROSS_STORE),
        policy_digest=policy.policy_digest(),
    )


def iter_planned_groups(
    items: Iterator[SafeParsedItem],
    policy: HolidayBatchPolicy,
    burst_counter: StoreBurstCounter,
) -> Iterator[BatchPlanGroup]:
    """Stream closed groups from a streaming item iterator (bounded live working set)."""
    planner = OnlineBatchPlanner(policy, burst_counter)
    for item in items:
        yield from planner.observe(item)
    yield from planner.finish()


def derive_plan_id(raw_slices: Sequence[object], watermark_utc: str) -> str:
    """Deterministic plan id from upload content so identical inputs yield identical plans."""
    digest = hashlib.sha256(
        stable_json_digest({"watermark_utc": watermark_utc, "rows": list(raw_slices)}).encode("utf-8")
    ).hexdigest()
    return f"plan-{digest[:16]}"
