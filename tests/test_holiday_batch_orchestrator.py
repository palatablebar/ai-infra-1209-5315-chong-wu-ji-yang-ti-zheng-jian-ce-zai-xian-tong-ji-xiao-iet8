"""Unit tests for holiday_batch_orchestrator.

Covers the six holiday-burst requirements:
 1. batch features and cold-start admission identical to per-item (batch=1) inference;
 2. corrupted missing-measurement placeholders are isolated while valid stores still get packets;
 3. deterministic re-splitting keeps features and cold-start verdicts consistent;
 4. concurrent rollback suppresses withdrawn-view packets (no publish, no ledger);
 5. system decides cross-store merge vs dedicated large-store isolation and records the reason;
 6. bounded live working set and original-order output under holiday volume.
"""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from pet_stay_features.cli import PetStayEngine
from pet_stay_features.core.kennel_wal import PetStayError
from pet_stay_features.holiday_batch_orchestrator import (
    HolidayBatchOrchestratorService,
    HolidayBatchPolicy,
    StoreBurstCounter,
)
from pet_stay_features.holiday_batch_orchestrator.batch_planner import (
    MERGE_CROSS_STORE,
    MERGE_DEDICATED_LARGE,
    MERGE_DEDICATED_SINGLE,
    OnlineBatchPlanner,
    plan_holiday_batches,
)
from pet_stay_features.holiday_batch_orchestrator.defect_guard import parse_holiday_item, parse_holiday_stream
from pet_stay_features.holiday_batch_orchestrator.rollback_guard import ROLLBACK_SUPPRESSION_CODE
from pet_stay_features.kennel_slice_reader import KennelSlice

WM = "2026-12-05T10:00:00Z"


def make_slice(host_id: str, *, total_cages: int = 8, stay_count: int = 20, **overrides: object) -> KennelSlice:
    base = dict(
        host_id=host_id,
        city_code="SH",
        cage_tier="STD_M",
        breed_group="CORGI",
        vacant_cages=3,
        total_cages=total_cages,
        response_sec=40.0,
        temp_c=23.0,
        humidity_pct=50.0,
        stay_count=stay_count,
        booked_count=max(1, stay_count // 2),
        ping_ts="2026-12-05T09:58:00Z",
    )
    base.update(overrides)
    return KennelSlice(**base)  # type: ignore[arg-type]


class TestDefectGuard(unittest.TestCase):
    """Requirement 2: corrupted placeholders isolated, never crash the whole batch."""

    def test_valid_row_parses_ok(self) -> None:
        item = parse_holiday_item(make_slice("h-ok").to_dict(), 0)
        self.assertTrue(item.parse_ok)
        self.assertFalse(item.is_pad)

    def test_corrupted_nan_and_missing_token_flagged(self) -> None:
        nan_row = make_slice("h-nan").to_dict()
        nan_row["temp_c"] = float("nan")
        item = parse_holiday_item(nan_row, 1)
        self.assertFalse(item.parse_ok)
        self.assertIn("non_finite_value", item.defect_reason or "")

        token_row = make_slice("h-token").to_dict()
        token_row["vacant_cages"] = "__MISSING__"
        item2 = parse_holiday_item(token_row, 2)
        self.assertFalse(item2.parse_ok)
        self.assertIn("missing_placeholder", item2.defect_reason or "")

    def test_inf_negative_and_fractional_counts_rejected(self) -> None:
        inf_row = make_slice("h-inf").to_dict()
        inf_row["response_sec"] = float("inf")
        self.assertIn("non_finite", parse_holiday_item(inf_row, 0).defect_reason or "")

        neg_row = make_slice("h-neg").to_dict()
        neg_row["total_cages"] = -2
        self.assertIn("negative_integer", parse_holiday_item(neg_row, 0).defect_reason or "")

        frac_row = make_slice("h-frac").to_dict()
        frac_row["stay_count"] = 3.5
        self.assertIn("fractional_integer", parse_holiday_item(frac_row, 0).defect_reason or "")

    def test_pad_and_blank_host_routed_as_padding_not_defect(self) -> None:
        pad = make_slice("").to_dict()
        pad["is_pad"] = True
        item = parse_holiday_item(pad, 0)
        self.assertTrue(item.is_pad)
        self.assertFalse(item.parse_ok)
        self.assertIsNone(item.defect_reason)

    def test_stream_keeps_order_and_isolates_one_bad_row(self) -> None:
        rows = [make_slice("h-a").to_dict(), make_slice("h-b").to_dict()]
        bad = make_slice("h-bad").to_dict()
        bad["humidity_pct"] = "not-a-number"
        rows.insert(1, bad)
        items = parse_holiday_stream(rows)
        self.assertEqual([i.index for i in items], [0, 1, 2])
        self.assertTrue(items[0].parse_ok and items[2].parse_ok)
        self.assertFalse(items[1].parse_ok)


class TestBatchPlanner(unittest.TestCase):
    """Requirement 5: merge decision is system-made, reason recorded, large stores isolated."""

    def _policy(self) -> HolidayBatchPolicy:
        return HolidayBatchPolicy(
            target_batch_size=4,
            large_host_burst_threshold=8,
            max_merge_group_size=4,
            large_host_cage_threshold=40,
        )

    def test_structurally_large_host_isolated_from_first_item(self) -> None:
        items = parse_holiday_stream(
            [
                make_slice("new-1", total_cages=6).to_dict(),
                make_slice("mega", total_cages=120).to_dict(),
                make_slice("new-2", total_cages=6).to_dict(),
            ]
        )
        plan = plan_holiday_batches(items, self._policy(), StoreBurstCounter(8), "plan-1")
        decisions = {g.merge_decision: g for g in plan.groups}
        self.assertIn(MERGE_DEDICATED_LARGE, decisions)
        self.assertEqual(decisions[MERGE_DEDICATED_LARGE].host_ids, ("mega",))
        merged_hosts = {h for g in plan.groups if g.merge_decision == MERGE_CROSS_STORE for h in g.host_ids}
        self.assertNotIn("mega", merged_hosts)
        for group in plan.groups:
            self.assertTrue(group.decision_reason)

    def test_repeating_small_store_burst_isolated_after_threshold(self) -> None:
        rows = [make_slice(f"burst", total_cages=10).to_dict() for _ in range(9)]
        items = parse_holiday_stream(rows)
        plan = plan_holiday_batches(items, self._policy(), StoreBurstCounter(burst_threshold=5), "plan-2")
        dedicated = [g for g in plan.groups if g.merge_decision == MERGE_DEDICATED_LARGE]
        self.assertTrue(dedicated)
        self.assertTrue(all(g.host_ids == ("burst",) for g in dedicated))

    def test_lone_ordinary_store_labeled_dedicated_single(self) -> None:
        items = parse_holiday_stream([make_slice("solo", total_cages=6).to_dict()])
        plan = plan_holiday_batches(items, self._policy(), StoreBurstCounter(8), "plan-3")
        self.assertEqual(plan.groups[0].merge_decision, MERGE_DEDICATED_SINGLE)

    def test_online_and_oneshot_planner_produce_identical_groups(self) -> None:
        rows = [
            make_slice("new-1", total_cages=6).to_dict(),
            make_slice("mega", total_cages=120).to_dict(),
            make_slice("new-2", total_cages=6).to_dict(),
            make_slice("new-3", total_cages=6).to_dict(),
        ]
        items = parse_holiday_stream(rows)
        policy = self._policy()
        oneshot = plan_holiday_batches(items, policy, StoreBurstCounter(8), "plan-x")

        online = OnlineBatchPlanner(policy, StoreBurstCounter(8))
        streamed: list = []
        for item in items:
            streamed.extend(online.observe(item))
        streamed.extend(online.finish())
        self.assertEqual([g.to_dict() for g in oneshot.groups], [g.to_dict() for g in streamed])

    def test_plan_preview_and_execution_split_identically_for_burst_store(self) -> None:
        # Small cage footprint so isolation is driven purely by the burst window, not structure.
        policy = HolidayBatchPolicy(
            target_batch_size=4,
            large_host_burst_threshold=5,
            max_merge_group_size=4,
            large_host_cage_threshold=10_000,
        )
        tmp = tempfile.TemporaryDirectory()
        try:
            engine = PetStayEngine(Path(tmp.name) / "split.sqlite3")
            engine.holiday.policy = policy
            engine.holiday.burst_counter = StoreBurstCounter(policy.large_host_burst_threshold)
            engine.holiday.processor = engine.holiday.processor.__class__(
                engine.ledger, engine.holiday.rollback_guard, policy, engine.holiday.burst_counter
            )
            rows = [make_slice("burst", total_cages=6).to_dict() for _ in range(7)]
            rows += [make_slice(f"new-{i}", total_cages=6).to_dict() for i in range(3)]
            plan = engine.holiday.plan_only(rows, WM)
            report = engine.holiday.assemble_holiday_batch(rows, WM, record_wal=False)
            planned = [(g.group_id, g.merge_decision, g.indices) for g in plan.groups]
            executed = [(g.group_id, g.merge_decision, tuple(report.plan.groups[i].indices))
                        for i, g in enumerate(report.groups)]
            self.assertEqual(planned, executed)
        finally:
            tmp.cleanup()


class TestBatchInvariance(unittest.TestCase):
    """Requirements 1 & 3: features and cold-start admission match batch=1 under any split."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = PetStayEngine(Path(self.tmp.name) / "inv.sqlite3")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _hosts(self) -> list[dict]:
        return [
            make_slice("h-a", stay_count=2).to_dict(),  # cold start
            make_slice("h-b", stay_count=50).to_dict(),
            make_slice("h-c", stay_count=1).to_dict(),  # cold start
            make_slice("h-d", stay_count=40).to_dict(),
        ]

    def test_holiday_packets_identical_to_single_assembly(self) -> None:
        hosts = self._hosts()
        single = {
            h["host_id"]: self.engine.ledger.assemble_single(h, watermark_utc=WM, record_wal=False)
            for h in hosts
        }
        report = self.engine.holiday.assemble_holiday_batch(hosts, watermark_utc=WM, record_wal=False)
        by_host = {p.host_id: p for p in report.packets}
        self.assertEqual(len(by_host), len(hosts))
        for host_id, pkt in single.items():
            holiday_pkt = by_host[host_id]
            self.assertEqual(holiday_pkt.bridged_features, pkt.bridged_features)
            self.assertEqual(holiday_pkt.ranking_score_hint, pkt.ranking_score_hint)
            self.assertEqual(holiday_pkt.is_cold_start, pkt.is_cold_start)
            self.assertEqual(holiday_pkt.allow_serving, pkt.allow_serving)

    def test_resplitting_same_data_keeps_features_and_cold_start_consistent(self) -> None:
        hosts = self._hosts()
        full = self.engine.holiday.assemble_holiday_batch(hosts, WM, record_wal=False)

        # Same data delivered as two independent sub-uploads with a fresh burst counter.
        split_engine = PetStayEngine(Path(self.tmp.name) / "inv2.sqlite3")
        left = split_engine.holiday.assemble_holiday_batch(hosts[:2], WM, record_wal=False)
        right = split_engine.holiday.assemble_holiday_batch(hosts[2:], WM, record_wal=False)
        rejoined = {p.host_id: p for p in (left.packets + right.packets)}
        full_map = {p.host_id: p for p in full.packets}
        self.assertEqual(set(rejoined), set(full_map))
        for host_id, pkt in full_map.items():
            self.assertEqual(rejoined[host_id].bridged_features, pkt.bridged_features)
            self.assertEqual(rejoined[host_id].is_cold_start, pkt.is_cold_start)
            self.assertEqual(rejoined[host_id].ranking_score_hint, pkt.ranking_score_hint)

    def test_padded_rows_excluded_but_features_unchanged(self) -> None:
        target = make_slice("h-target", stay_count=12).to_dict()
        pad = make_slice("", stay_count=0).to_dict()
        pad["is_pad"] = True
        pad["temp_c"] = 99.0
        report = self.engine.holiday.assemble_holiday_batch([target, pad, target], WM, record_wal=False)
        self.assertEqual(report.plan.padded_skipped, 1)
        self.assertEqual(len(report.packets), 2)
        single = self.engine.ledger.assemble_single(target, WM, record_wal=False)
        for pkt in report.packets:
            self.assertEqual(pkt.bridged_features, single.bridged_features)


class TestDefectDoesNotBlockValidStores(unittest.TestCase):
    """Requirement 2 end-to-end: valid stores still receive packets when a neighbor is corrupt."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = PetStayEngine(Path(self.tmp.name) / "defect.sqlite3")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_corrupt_row_quarantined_while_valid_packets_emitted(self) -> None:
        good_a = make_slice("good-a", stay_count=30).to_dict()
        corrupt = make_slice("corrupt", stay_count=10).to_dict()
        corrupt["vacant_cages"] = "__MISSING__"
        corrupt["temp_c"] = float("nan")
        good_b = make_slice("good-b", stay_count=40).to_dict()

        report = self.engine.holiday.assemble_holiday_batch([good_a, corrupt, good_b], WM)
        self.assertEqual(report.plan.defect_item_count, 1)
        self.assertEqual(len(report.defects), 1)
        self.assertEqual(report.defects[0].reason_code, "HOLIDAY_PLACEHOLDER_DEFECT")
        emitted_hosts = {p.host_id for p in report.packets}
        self.assertEqual(emitted_hosts, {"good-a", "good-b"})
        self.assertTrue(all(p.allow_serving for p in report.packets))


class TestRollbackGuard(unittest.TestCase):
    """Requirement 4: withdrawn view packets are suppressed and never published or ledgered."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = PetStayEngine(Path(self.tmp.name) / "rb.sqlite3")
        self.view = self.engine.bridge.get_active_view()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_rolled_back_packets_suppressed_and_not_ledgered(self) -> None:
        hosts = [make_slice("h-1").to_dict(), make_slice("h-2").to_dict()]
        receipt = self.engine.holiday.rollback_view(self.view.view_id, "emergency rollback")
        report = self.engine.holiday.assemble_holiday_batch(
            hosts, WM, target_view_id=self.view.view_id
        )
        self.assertEqual(report.suppressed_rollback_count, 2)
        self.assertEqual(report.published_count, 0)
        for pkt in report.packets:
            self.assertFalse(pkt.allow_serving)
            self.assertEqual(pkt.ranking_score_hint, 0.0)
            self.assertTrue(pkt.ood_rejected)
            self.assertIn(ROLLBACK_SUPPRESSION_CODE, pkt.diagnostics)
        self.assertEqual(
            self.engine.wal.count_ledger_for_view_after(self.view.view_id, receipt.recorded_at),
            0,
        )

    def test_rollback_landing_mid_batch_only_blocks_withdrawn_view(self) -> None:
        # Valid view packets before rollback are ledgered normally.
        pre = self.engine.holiday.assemble_holiday_batch([make_slice("pre").to_dict()], WM)
        self.assertEqual(pre.published_count, 1)
        self.engine.holiday.rollback_view(self.view.view_id, "rollback after pre-batch")
        post = self.engine.holiday.assemble_holiday_batch(
            [make_slice("post").to_dict()], WM, target_view_id=self.view.view_id
        )
        self.assertEqual(post.suppressed_rollback_count, 1)
        self.assertEqual(post.published_count, 0)
        # Reconciliation invariant holds: no ledger row after the rollback timestamp.
        self.engine.holiday.rollback_guard.reconcile_no_rolled_back_ledger_rows()

    def test_rollback_unknown_view_raises(self) -> None:
        with self.assertRaises(PetStayError) as ctx:
            self.engine.holiday.rollback_view("fv-does-not-exist", "nope")
        self.assertEqual(ctx.exception.code, "VIEW_NOT_FOUND")


class TestResourceAndOrdering(unittest.TestCase):
    """Requirement 6: bounded live working set and preserved original order."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = PetStayEngine(Path(self.tmp.name) / "res.sqlite3")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_output_preserves_input_order(self) -> None:
        hosts = [make_slice(f"host-{i:03d}", stay_count=15).to_dict() for i in range(12)]
        report = self.engine.holiday.assemble_holiday_batch(hosts, WM, record_wal=False)
        self.assertTrue(report.processed_in_order)
        self.assertEqual([p.host_id for p in report.packets], [h["host_id"] for h in hosts])

    def test_working_set_bounded_by_group_not_total_upload(self) -> None:
        small_policy = HolidayBatchPolicy(
            target_batch_size=4,
            large_host_burst_threshold=8,
            max_merge_group_size=4,
            large_host_cage_threshold=10_000,
        )
        orchestrator = HolidayBatchOrchestratorService(
            wal=self.engine.wal,
            ledger_service=self.engine.ledger,
            policy=small_policy,
            burst_counter=StoreBurstCounter(8),
        )
        hosts = [make_slice(f"h-{i:03d}", total_cages=6, stay_count=12).to_dict() for i in range(40)]
        report = orchestrator.assemble_holiday_batch(hosts, WM, record_wal=False)
        # 40 inputs but the largest simultaneously live group holds at most cap=4 packets.
        self.assertGreater(len(report.packets), 4)
        largest_group = max(len(g.host_ids) for g in report.groups)
        self.assertLessEqual(largest_group, 4)
        self.assertGreater(report.peak_memory_bytes, 0)

    def test_peak_working_set_does_not_grow_with_upload_size(self) -> None:
        cap = 8
        policy = HolidayBatchPolicy(
            target_batch_size=cap,
            large_host_burst_threshold=99,
            max_merge_group_size=cap,
            large_host_cage_threshold=10_000,
        )
        measured: dict[int, int] = {}
        for n in (40, 160):
            orchestrator = HolidayBatchOrchestratorService(
                wal=self.engine.wal,
                ledger_service=self.engine.ledger,
                policy=policy,
                burst_counter=StoreBurstCounter(99),
            )
            hosts = [make_slice(f"h-{i:04d}", total_cages=6, stay_count=12).to_dict() for i in range(n)]
            report = orchestrator.assemble_holiday_batch(hosts, WM, record_wal=False, record_decisions=False)
            self.assertEqual(len(report.packets), n)
            self.assertLessEqual(max(len(g.host_ids) for g in report.groups), cap)
            measured[n] = report.peak_memory_bytes
        # Bounded live working set is invariant to a 4x increase in total upload volume.
        self.assertEqual(measured[40], measured[160])

    def test_merge_decisions_recorded_in_ledger_with_reasons(self) -> None:
        hosts = [
            make_slice("new-1", total_cages=6).to_dict(),
            make_slice("mega", total_cages=120).to_dict(),
        ]
        report = self.engine.holiday.assemble_holiday_batch(hosts, WM, record_wal=False)
        rows = self.engine.holiday.list_batch_decisions(report.plan.plan_id)
        self.assertEqual(len(rows), len(report.plan.groups))
        for row in rows:
            self.assertTrue(row["decision_reason"])
            self.assertIn(row["merge_decision"], {MERGE_CROSS_STORE, MERGE_DEDICATED_LARGE, MERGE_DEDICATED_SINGLE})


if __name__ == "__main__":
    unittest.main()
