"""Defensive parsing of holiday upload rows with corrupted missing-measurement placeholders.

Naive batch pipelines call ``int(...)``/``float(...)`` directly on every row, so a single
corrupted placeholder (``NaN``, ``inf``, ``"__MISSING__"``, ``None``, malformed types) raises
and aborts the entire holiday burst, denying feature packets to every valid store. This module
isolates each defective row into a structured :class:`DefectiveItem` instead.
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from pet_stay_features.holiday_batch_orchestrator.contracts import SafeParsedItem

# Placeholder tokens upstream uses to mark a sensor reading that could not be collected.
MISSING_PLACEHOLDER_TOKENS = frozenset(
    {"", "nan", "none", "null", "na", "n/a", "__missing__", "missing", "undefined", "-"}
)

NUMERIC_FIELDS: tuple[str, ...] = (
    "vacant_cages",
    "total_cages",
    "response_sec",
    "temp_c",
    "humidity_pct",
    "stay_count",
    "booked_count",
)
INTEGER_FIELDS = frozenset({"vacant_cages", "total_cages", "stay_count", "booked_count"})


def _is_placeholder_token(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return False
    if isinstance(value, str):
        return value.strip().lower() in MISSING_PLACEHOLDER_TOKENS
    return False


def _coerce_finite_float(value: Any, field_name: str) -> float:
    """Coerce to a finite float, raising ValueError with a stable reason code on corruption."""
    if isinstance(value, bool):
        raise ValueError(f"{field_name}:boolean_not_numeric")
    if _is_placeholder_token(value):
        raise ValueError(f"{field_name}:missing_placeholder")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name}:non_numeric_value") from exc
    if not math.isfinite(result):
        raise ValueError(f"{field_name}:non_finite_value")
    return result


def _coerce_non_negative_int(value: Any, field_name: str) -> int:
    result = _coerce_finite_float(value, field_name)
    if not float(result).is_integer():
        raise ValueError(f"{field_name}:fractional_integer")
    if result < 0:
        raise ValueError(f"{field_name}:negative_integer")
    return int(result)


def parse_holiday_item(raw: Mapping[str, Any], index: int) -> SafeParsedItem:
    """Parse one raw upload row defensively, never raising for data corruption.

    Returns a :class:`SafeParsedItem` whose ``parse_ok`` flag routes the row to either the
    feature pipeline (valid store) or the defect ledger (corrupted placeholder), so one bad
    row cannot suppress feature packets for the rest of the batch.
    """
    host_id = str(raw.get("host_id", "") or "").strip()
    is_pad = bool(raw.get("is_pad", False))

    # Padded rows are a normal batch-invariance mechanism, not a data defect.
    if is_pad or not host_id:
        return SafeParsedItem(
            index=index,
            host_id=host_id,
            raw_payload=dict(raw),
            parse_ok=False,
            is_pad=True,
            defect_reason=None,
            total_cages=0,
            stay_count=0,
        )

    coerced: dict[str, Any] = dict(raw)
    try:
        for field_name in NUMERIC_FIELDS:
            if field_name in INTEGER_FIELDS:
                coerced[field_name] = _coerce_non_negative_int(raw.get(field_name), field_name)
            else:
                coerced[field_name] = _coerce_finite_float(raw.get(field_name), field_name)
    except ValueError as exc:
        return SafeParsedItem(
            index=index,
            host_id=host_id,
            raw_payload=dict(raw),
            parse_ok=False,
            is_pad=False,
            defect_reason=str(exc),
            total_cages=_safe_int(raw.get("total_cages")),
            stay_count=_safe_int(raw.get("stay_count")),
        )

    ping_ts = raw.get("ping_ts")
    if _is_placeholder_token(ping_ts):
        return SafeParsedItem(
            index=index,
            host_id=host_id,
            raw_payload=dict(raw),
            parse_ok=False,
            is_pad=False,
            defect_reason="ping_ts:missing_placeholder",
            total_cages=int(coerced["total_cages"]),
            stay_count=int(coerced["stay_count"]),
        )

    coerced["host_id"] = host_id
    coerced["city_code"] = str(raw.get("city_code", "UNKNOWN") or "UNKNOWN").strip().upper() or "UNKNOWN"
    coerced["cage_tier"] = str(raw.get("cage_tier", "STD_M") or "STD_M").strip().upper() or "STD_M"
    coerced["breed_group"] = str(raw.get("breed_group", "MIXED") or "MIXED").strip().upper() or "MIXED"
    coerced["ping_ts"] = str(ping_ts).strip()
    coerced["is_pad"] = False

    return SafeParsedItem(
        index=index,
        host_id=host_id,
        raw_payload=coerced,
        parse_ok=True,
        is_pad=False,
        defect_reason=None,
        total_cages=int(coerced["total_cages"]),
        stay_count=int(coerced["stay_count"]),
    )


def parse_holiday_stream(raw_slices: Sequence[Mapping[str, Any]]) -> list[SafeParsedItem]:
    """Lazily parse an entire holiday upload preserving original row order."""
    return [parse_holiday_item(raw, index) for index, raw in enumerate(raw_slices)]


def _safe_int(value: Any) -> int:
    try:
        result = _coerce_non_negative_int(value, "total_cages")
        return result
    except ValueError:
        return 0
