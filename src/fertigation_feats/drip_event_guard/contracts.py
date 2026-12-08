"""Typed data contracts for point-in-time drip telemetry guarding and feature DAG checks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

FUTURE_LABEL_FIELDS: tuple[str, ...] = (
    "harvest_yield_kg_m2",
    "brix_grade",
    "blossom_rot_rate",
    "post_harvest_grade",
    "fruit_weight_g",
)


@dataclass(frozen=True)
class DripEventRaw:
    """Incoming telemetry payload for a single drip sensor reading."""

    event_id: str
    event_ts: str
    ec_ms_cm: float | None = None
    ph: float | None = None
    substrate_temp_c: float | None = None
    moisture_kpa: float | None = None
    nitrate_meq_l: float | None = None
    phosphate_meq_l: float | None = None
    potassium_meq_l: float | None = None
    calcium_meq_l: float | None = None
    magnesium_meq_l: float | None = None
    osmotic_bin: str | None = None
    probe_logits: tuple[float, ...] = ()
    probe_online: bool = True
    extra_fields: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "DripEventRaw":
        known_keys = {
            "event_id",
            "event_ts",
            "ec_ms_cm",
            "ph",
            "substrate_temp_c",
            "moisture_kpa",
            "nitrate_meq_l",
            "phosphate_meq_l",
            "potassium_meq_l",
            "calcium_meq_l",
            "magnesium_meq_l",
            "osmotic_bin",
            "probe_logits",
            "probe_online",
        }
        logits_raw = payload.get("probe_logits") or []
        extra = {k: v for k, v in payload.items() if k not in known_keys}
        return cls(
            event_id=str(payload.get("event_id", "")),
            event_ts=str(payload.get("event_ts", "")),
            ec_ms_cm=_opt_float(payload.get("ec_ms_cm")),
            ph=_opt_float(payload.get("ph")),
            substrate_temp_c=_opt_float(payload.get("substrate_temp_c")),
            moisture_kpa=_opt_float(payload.get("moisture_kpa")),
            nitrate_meq_l=_opt_float(payload.get("nitrate_meq_l")),
            phosphate_meq_l=_opt_float(payload.get("phosphate_meq_l")),
            potassium_meq_l=_opt_float(payload.get("potassium_meq_l")),
            calcium_meq_l=_opt_float(payload.get("calcium_meq_l")),
            magnesium_meq_l=_opt_float(payload.get("magnesium_kpa" if False else "magnesium_meq_l")),
            osmotic_bin=payload.get("osmotic_bin"),
            probe_logits=tuple(float(x) for x in logits_raw),
            probe_online=bool(payload.get("probe_online", True)),
            extra_fields=extra,
        )


def _opt_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    return float(value)


@dataclass(frozen=True)
class GuardedDripEvent:
    """Point-in-time validated drip event stripped of any future outcome labels."""

    event_id: str
    event_ts_utc: str
    event_epoch_s: float
    ec_ms_cm: float | None
    ph: float | None
    substrate_temp_c: float | None
    moisture_kpa: float | None
    nitrate_meq_l: float | None
    phosphate_meq_l: float | None
    potassium_meq_l: float | None
    calcium_meq_l: float | None
    magnesium_meq_l: float | None
    osmotic_bin: str | None
    probe_logits: tuple[float, ...]
    probe_online: bool
    stripped_label_keys: tuple[str, ...]


@dataclass(frozen=True)
class DagValidationResult:
    """Result of iterative Tarjan SCC cycle verification and topological sorting."""

    acyclic: bool
    topo_order: tuple[str, ...]
    cycles: tuple[tuple[str, ...], ...]
    node_count: int


@dataclass(frozen=True)
class GuardAuditReport:
    """Per-bench leakage guard summary with deterministic truncated event IDs."""

    bench_id: str
    decision_ts_utc: str
    total_input_events: int
    accepted_events: tuple[GuardedDripEvent, ...]
    truncated_future_ids: tuple[str, ...]
    truncated_before_window_ids: tuple[str, ...]
    stripped_future_label_count: int
    status: str

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "bench_id": self.bench_id,
            "decision_ts_utc": self.decision_ts_utc,
            "total_input_events": self.total_input_events,
            "accepted_count": len(self.accepted_events),
            "truncated_future_count": len(self.truncated_future_ids),
            "truncated_future_ids": list(self.truncated_future_ids),
            "truncated_before_window_ids": list(self.truncated_before_window_ids),
            "stripped_future_label_count": self.stripped_future_label_count,
            "status": self.status,
        }
