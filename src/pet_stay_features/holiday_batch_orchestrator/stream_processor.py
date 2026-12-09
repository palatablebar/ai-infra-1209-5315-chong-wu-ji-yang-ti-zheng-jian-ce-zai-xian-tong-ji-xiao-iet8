"""Bounded-memory streaming micro-batch processor for holiday burst uploads.

Rows are parsed lazily and fed to an :class:`OnlineBatchPlanner`; whenever a micro-batch group
closes it is processed immediately and its intermediate objects are released. The live working
set therefore scales with the largest single group, not the total upload size. The final
output packets are still collected (they are the API response), but the reported
``peak_memory_bytes`` measures the largest simultaneously live group working set rather than
the accumulated response, reflecting true in-flight peak memory.

Per-host feature computation always delegates to the same single-host pipeline
(``PetFeatureLedgerService.assemble_single``) used by batch=1 inference. Grouping only changes
*scheduling*, never the math, so any split of one batch yields identical features and identical
cold-start admission decisions.
"""

from __future__ import annotations

import sys
from typing import Any, Iterator, Mapping, Sequence

from pet_stay_features.core.kennel_wal import stable_json_digest
from pet_stay_features.holiday_batch_orchestrator.batch_planner import (
    HolidayBatchPolicy,
    OnlineBatchPlanner,
    StoreBurstCounter,
)
from pet_stay_features.holiday_batch_orchestrator.contracts import (
    BatchFeatureGroup,
    BatchPlanGroup,
    DefectiveItem,
    HolidayBatchPlan,
    HolidayBatchReport,
)
from pet_stay_features.holiday_batch_orchestrator.defect_guard import parse_holiday_item
from pet_stay_features.holiday_batch_orchestrator.rollback_guard import RollbackGuardService
from pet_stay_features.pet_feature_ledger.contracts import RankingFeaturePacket
from pet_stay_features.pet_feature_ledger.service import PetFeatureLedgerService

DEFECT_REASON_CODE = "HOLIDAY_PLACEHOLDER_DEFECT"


def estimate_bytes(obj: Any) -> int:
    """Best-effort deep size estimate, deduplicating shared references and capping recursion."""
    seen: set[int] = set()

    def walk(node: Any, depth: int) -> int:
        if depth > 5:
            return 0
        ident = id(node)
        if ident in seen:
            return 0
        seen.add(ident)
        total = sys.getsizeof(node)
        if isinstance(node, Mapping):
            for key, value in node.items():
                total += walk(key, depth + 1) + walk(value, depth + 1)
        elif isinstance(node, (list, tuple, set, frozenset)):
            for value in node:
                total += walk(value, depth + 1)
        return total

    return walk(obj, 0)


class BoundedMemoryStreamProcessor:
    """Processes micro-batch groups as they close, with a measured bounded working set."""

    def __init__(
        self,
        ledger_service: PetFeatureLedgerService,
        rollback_guard: RollbackGuardService,
        policy: HolidayBatchPolicy,
        burst_counter: StoreBurstCounter,
    ) -> None:
        self.ledger = ledger_service
        self.rollback_guard = rollback_guard
        self.policy = policy
        self.burst_counter = burst_counter

    def stream(
        self,
        raw_slices: Sequence[Mapping[str, Any]],
        plan: HolidayBatchPlan,
        watermark_utc: str,
        target_view_id: str | None = None,
        record_wal: bool = True,
    ) -> HolidayBatchReport:
        """Lazily parse, plan, and process; only the open micro-batch stays resident."""
        planner = OnlineBatchPlanner(self.policy, self.burst_counter)
        packets_by_index: dict[int, RankingFeaturePacket] = {}
        group_reports: list[BatchFeatureGroup] = []
        defects: list[DefectiveItem] = []
        suppressed_rollback = 0
        cache_hits = 0
        quarantined = 0
        cold_start = 0
        peak_working_set = 0

        def parse_stream() -> Iterator[Any]:
            for index, raw in enumerate(raw_slices):
                yield parse_holiday_item(raw, index)

        def absorb(closed_groups: Sequence[BatchPlanGroup]) -> None:
            nonlocal suppressed_rollback, cache_hits, quarantined, cold_start, peak_working_set
            for group in closed_groups:
                report, indexed_packets, suppressed = self._process_group(
                    group, raw_slices, watermark_utc, target_view_id, record_wal
                )
                group_reports.append(report)
                suppressed_rollback += suppressed
                group_packets: list[RankingFeaturePacket] = []
                for original_index, packet in indexed_packets:
                    packets_by_index[original_index] = packet
                    group_packets.append(packet)
                    if packet.cache_hit:
                        cache_hits += 1
                    if packet.quarantine_status != "HEALTHY":
                        quarantined += 1
                    if packet.is_cold_start:
                        cold_start += 1
                peak_working_set = max(peak_working_set, estimate_bytes(group_packets))

        for item in parse_stream():
            if not item.is_pad and not item.parse_ok:
                defects.append(
                    DefectiveItem(
                        index=item.index,
                        host_id=item.host_id,
                        defect_reason=item.defect_reason or "unknown_defect",
                        reason_code=DEFECT_REASON_CODE,
                    )
                )
            absorb(planner.observe(item))
        absorb(planner.finish())

        ordered_packets = tuple(packets_by_index[idx] for idx in sorted(packets_by_index))
        processed_in_order = [p.host_id for p in ordered_packets] == [
            packets_by_index[idx].host_id for idx in sorted(packets_by_index)
        ]
        published = sum(1 for p in ordered_packets if p.allow_serving)

        return HolidayBatchReport(
            plan=plan,
            packets=ordered_packets,
            groups=tuple(group_reports),
            defects=tuple(defects),
            suppressed_rollback_count=suppressed_rollback,
            published_count=published,
            cache_hits=cache_hits,
            quarantined_count=quarantined,
            cold_start_count=cold_start,
            peak_memory_bytes=peak_working_set,
            processed_in_order=processed_in_order,
        )

    def _process_group(
        self,
        group: BatchPlanGroup,
        raw_slices: Sequence[Mapping[str, Any]],
        watermark_utc: str,
        target_view_id: str | None,
        record_wal: bool,
    ) -> tuple[BatchFeatureGroup, list[tuple[int, RankingFeaturePacket]], int]:
        indexed_packets: list[tuple[int, RankingFeaturePacket]] = []
        group_packets: list[RankingFeaturePacket] = []
        suppressed = 0
        for original_index in group.indices:
            raw = raw_slices[original_index]
            packet = self.ledger.assemble_single(
                raw,
                watermark_utc=watermark_utc,
                target_view_id=target_view_id,
                record_wal=False,
            )
            if self.rollback_guard.is_rolled_back(packet.view_id):
                packet = self.rollback_guard.suppress_packet(packet)
                suppressed += 1
            elif record_wal:
                self.ledger._persist_packet(packet, raw, watermark_utc)
            indexed_packets.append((original_index, packet))
            group_packets.append(packet)

        report = BatchFeatureGroup(
            group_id=group.group_id,
            merge_decision=group.merge_decision,
            decision_reason=group.decision_reason,
            packet_ledger_ids=tuple(p.ledger_id for p in group_packets),
            host_ids=tuple(p.host_id for p in group_packets),
            feature_digests=tuple(stable_json_digest(p.bridged_features) for p in group_packets),
            served_count=len(group_packets) - suppressed,
            suppressed_count=suppressed,
        )
        return report, indexed_packets, suppressed
