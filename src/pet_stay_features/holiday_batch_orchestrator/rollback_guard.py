"""Rollback guard ensuring withdrawn feature-view versions never publish or hit the ledger.

During concurrent version promotion a rollback can land while a holiday batch is already in
flight. Every produced packet is checked against the rollback registry at publication time:
packets bound to a rolled-back view are suppressed (``allow_serving=False``, score zeroed) and
are never written to the immutable WAL ledger, while packets on still-valid views proceed.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pet_stay_features.core.kennel_wal import KennelWalStore, PetStayError
from pet_stay_features.holiday_batch_orchestrator.contracts import RollbackReceipt
from pet_stay_features.pet_feature_ledger.contracts import RankingFeaturePacket

ROLLBACK_SUPPRESSION_CODE = "VIEW_VERSION_ROLLED_BACK"


class RollbackGuardService:
    """Authoritative check for whether a feature view version is withdrawn from serving."""

    def __init__(self, wal: KennelWalStore) -> None:
        self.wal = wal

    def rollback_view(self, view_id: str, reason: str, namespace: str = "kennel_ranker") -> RollbackReceipt:
        """Mark a feature view version as rolled back and block any future publication of it."""
        row = self.wal.get_view(view_id)
        if row is None:
            raise PetStayError("VIEW_NOT_FOUND", f"Unknown feature view: {view_id}", {"view_id": view_id})
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        self.wal.register_view_rollback(
            view_id=view_id,
            namespace=str(row.get("namespace", namespace)),
            version_num=int(row["version_num"]),
            reason=reason,
            recorded_at=now_iso,
        )
        return RollbackReceipt(
            view_id=view_id,
            namespace=str(row.get("namespace", namespace)),
            version_num=int(row["version_num"]),
            reason=reason,
            recorded_at=now_iso,
        )

    def is_rolled_back(self, view_id: str) -> bool:
        """Return True when the view version is currently withdrawn."""
        return self.wal.is_view_rolled_back(view_id)

    def suppress_packet(self, packet: RankingFeaturePacket) -> RankingFeaturePacket:
        """Return a publish-blocked copy of a packet bound to a rolled-back view version."""
        diagnostics = tuple(d for d in packet.diagnostics if d != ROLLBACK_SUPPRESSION_CODE) + (
            ROLLBACK_SUPPRESSION_CODE,
        )
        return RankingFeaturePacket(
            ledger_id=packet.ledger_id,
            host_id=packet.host_id,
            view_id=packet.view_id,
            view_version=packet.view_version,
            schema_digest=packet.schema_digest,
            config_digest=packet.config_digest,
            snapshot_key=packet.snapshot_key,
            cache_hit=packet.cache_hit,
            quarantine_status=packet.quarantine_status,
            allow_serving=False,
            is_cold_start=packet.is_cold_start,
            ood_rejected=True,
            bridged_features=dict(packet.bridged_features),
            ranking_score_hint=0.0,
            diagnostics=diagnostics,
        )

    def reconcile_no_rolled_back_ledger_rows(self) -> None:
        """Invariant assertion: after a rollback timestamp, that view must never get a ledger row."""
        for rollback in self.wal.list_view_rollbacks():
            view_id = str(rollback["view_id"])
            since_iso = str(rollback["recorded_at"])
            count = self.wal.count_ledger_for_view_after(view_id, since_iso)
            if count > 0:
                raise PetStayError(
                    "ROLLBACK_LEDGER_VIOLATION",
                    f"Rolled-back view {view_id} has {count} ledger rows published after rollback",
                    {"view_id": view_id, "rolled_back_at": since_iso, "violating_row_count": count},
                )
