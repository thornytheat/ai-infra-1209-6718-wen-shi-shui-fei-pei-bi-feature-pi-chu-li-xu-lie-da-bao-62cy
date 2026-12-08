"""Temperature-scaled softmax calibration, Helmholtz energy OOD check, and 3-tier fallback."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from fertigation_feats.probe_drop_mux.contracts import (
    CalibrationSummary,
    FallbackTier,
    MuxBatchSummary,
    ResolvedProbeReading,
)


def shifted_softmax(logits: tuple[float, ...], temperature: float = 1.0) -> tuple[float, ...]:
    """Compute numerically stable softmax(logits / T) using max-logit shift."""
    if not logits:
        return (0.5, 0.5)
    t = max(1e-6, float(temperature))
    scaled = [float(x) / t for x in logits]
    max_val = max(scaled)
    exps = [math.exp(v - max_val) for v in scaled]
    denom = sum(exps)
    if denom <= 0.0:
        return tuple(1.0 / len(logits) for _ in logits)
    return tuple(v / denom for v in exps)


def helmholtz_free_energy(logits: tuple[float, ...], temperature: float = 1.0) -> float:
    """Compute Helmholtz free energy E(x) = -T * logsumexp(logits / T)."""
    if not logits:
        return 0.0
    t = max(1e-6, float(temperature))
    scaled = [float(x) / t for x in logits]
    max_val = max(scaled)
    lse = max_val + math.log(sum(math.exp(v - max_val) for v in scaled))
    return round(-t * lse, 6)


def compute_ece(probs: list[float], labels: list[int], num_bins: int = 10) -> float:
    """Compute Expected Calibration Error across equal-width [0, 1] confidence bins."""
    n = min(len(probs), len(labels))
    if n == 0:
        return 0.0
    ece = 0.0
    for b in range(num_bins):
        low = b / num_bins
        high = (b + 1) / num_bins
        indices = [
            i
            for i in range(n)
            if (low <= probs[i] < high) or (b == num_bins - 1 and probs[i] == 1.0)
        ]
        if not indices:
            continue
        avg_conf = sum(probs[i] for i in indices) / len(indices)
        avg_acc = sum(labels[i] for i in indices) / len(indices)
        ece += (len(indices) / n) * abs(avg_acc - avg_conf)
    return round(ece, 6)


def evaluate_temperature_calibration(
    logits_list: list[tuple[float, float]],
    labels: list[int],
    temperature: float,
) -> CalibrationSummary:
    """Compare raw softmax ECE against temperature-scaled ECE."""
    raw_probs = [shifted_softmax(lg, temperature=1.0)[0] for lg in logits_list]
    cal_probs = [shifted_softmax(lg, temperature=temperature)[0] for lg in logits_list]
    return CalibrationSummary(
        uncalibrated_ece=compute_ece(raw_probs, labels),
        calibrated_ece=compute_ece(cal_probs, labels),
        temperature=float(temperature),
        sample_count=min(len(logits_list), len(labels)),
    )


def _physical_energy_penalty(event: dict[str, Any], bounds: dict[str, Any]) -> tuple[float, list[str]]:
    penalty = 0.0
    violations: list[str] = []
    for key in ("ec_ms_cm", "ph", "substrate_temp_c", "moisture_kpa"):
        val = event.get(key)
        if val is None or isinstance(val, bool) or not math.isfinite(float(val)):
            violations.append(f"missing_{key}")
            penalty += 2.0
            continue
        fval = float(val)
        low, high = bounds.get(key, (0.0, 100.0))
        low_f, high_f = float(low), float(high)
        span = max(0.1, high_f - low_f)
        if fval < low_f:
            violations.append(f"below_bound_{key}")
            penalty += 2.5 + 3.0 * ((low_f - fval) / span)
        elif fval > high_f:
            violations.append(f"above_bound_{key}")
            penalty += 2.5 + 3.0 * ((fval - high_f) / span)
    return round(penalty, 6), violations


def resolve_probe_with_fallback(
    event: dict[str, Any],
    zone_id: str,
    crop_stage: str,
    policy: dict[str, Any],
    zones_cfg: dict[str, Any],
    config_hash: str,
) -> ResolvedProbeReading:
    """Apply OOD energy check + temperature-calibrated confidence and 3-tier fallback."""
    cal_cfg = policy.get("calibration", {})
    temp = float(cal_cfg.get("temperature", 1.35))
    energy_threshold = float(cal_cfg.get("ood_energy_threshold", -1.15))
    min_prob = float(cal_cfg.get("min_reliability_prob", 0.42))
    bounds = policy.get("physical_bounds", {})

    raw_logits = tuple(float(x) for x in (event.get("probe_logits") or (1.5, -0.5)))
    probs = shifted_softmax(raw_logits, temperature=temp)
    cal_prob = round(probs[0], 6)
    h_energy = helmholtz_free_energy(raw_logits, temperature=temp)
    phys_penalty, phys_violations = _physical_energy_penalty(event, bounds)
    total_energy = round(h_energy + phys_penalty, 6)

    probe_online = bool(event.get("probe_online", True))
    ood_rejected = False
    reason = "LIVE_PROBE_ACCEPTED"

    if not probe_online:
        ood_rejected = False
        reason = "PROBE_OFFLINE_DROPOUT"
    elif phys_violations:
        ood_rejected = True
        reason = f"OOD_SENSOR_BURST_REJECTED:{','.join(phys_violations)}"
    elif total_energy > energy_threshold:
        ood_rejected = True
        reason = f"OOD_HELMHOLTZ_ENERGY_EXCEEDED:{total_energy:.4f}>{energy_threshold:.4f}"
    elif cal_prob < min_prob:
        ood_rejected = True
        reason = f"LOW_CALIBRATED_CONFIDENCE:{cal_prob:.4f}<{min_prob:.4f}"

    zones_map = zones_cfg.get("zones", {})
    stage_baselines = zones_cfg.get("crop_stage_baselines", {})
    zone_entry = zones_map.get(zone_id)
    stage_entry = stage_baselines.get(crop_stage) or stage_baselines.get("vegetative") or {}

    if probe_online and not ood_rejected:
        tier = FallbackTier.LIVE_PROBE
        source = event
    elif zone_entry and isinstance(zone_entry.get("historical_median"), dict):
        tier = FallbackTier.GREENHOUSE_ZONE_MEDIAN
        source = zone_entry["historical_median"]
    else:
        tier = FallbackTier.CROP_STAGE_BASELINE
        source = stage_entry

    def _pick(field: str, default: float) -> float:
        val = source.get(field)
        if val is None or isinstance(val, bool):
            fallback_val = stage_entry.get(field, default)
            return float(fallback_val)
        return float(val)

    return ResolvedProbeReading(
        event_id=str(event.get("event_id", "")),
        zone_id=zone_id,
        crop_stage=crop_stage,
        tier_used=tier,
        ec_ms_cm=_pick("ec_ms_cm", 1.9),
        ph=_pick("ph", 5.85),
        substrate_temp_c=_pick("substrate_temp_c", 21.0),
        moisture_kpa=_pick("moisture_kpa", 15.0),
        nitrate_meq_l=_pick("nitrate_meq_l", 10.0),
        phosphate_meq_l=_pick("phosphate_meq_l", 1.5),
        potassium_meq_l=_pick("potassium_meq_l", 5.5),
        calcium_meq_l=_pick("calcium_meq_l", 6.5),
        magnesium_meq_l=_pick("magnesium_meq_l", 2.4),
        calibrated_prob=cal_prob,
        helmholtz_energy=h_energy,
        total_energy=total_energy,
        ood_rejected=ood_rejected,
        rejection_reason=reason,
        config_hash=config_hash,
        cache_hit=False,
    )


def summarize_mux_batch(
    bench_id: str,
    resolved: list[ResolvedProbeReading],
) -> MuxBatchSummary:
    """Summarize 3-tier fallback counts safely even when all probes drop offline."""
    total = len(resolved)
    live_cnt = sum(1 for r in resolved if r.tier_used == FallbackTier.LIVE_PROBE)
    zone_cnt = sum(1 for r in resolved if r.tier_used == FallbackTier.GREENHOUSE_ZONE_MEDIAN)
    stage_cnt = sum(1 for r in resolved if r.tier_used == FallbackTier.CROP_STAGE_BASELINE)
    ood_cnt = sum(1 for r in resolved if r.ood_rejected)
    live_ratio = round(live_cnt / total, 6) if total > 0 else 0.0

    if total == 0:
        status = "EMPTY_PROBE_WINDOW"
    elif live_cnt == 0:
        status = "NO_LIVE_PROBES"
    elif live_cnt < total:
        status = "PARTIAL_FALLBACK_ACTIVE"
    else:
        status = "ALL_LIVE_PROBES_HEALTHY"

    return MuxBatchSummary(
        bench_id=bench_id,
        total_events=total,
        live_probe_count=live_cnt,
        zone_median_count=zone_cnt,
        stage_baseline_count=stage_cnt,
        ood_rejected_count=ood_cnt,
        live_probe_ratio=live_ratio,
        status=status,
        resolved_readings=tuple(resolved),
    )


def digest_probe_input(event: dict[str, Any], zone_id: str, crop_stage: str) -> str:
    canonical = json.dumps(
        {"event": event, "zone_id": zone_id, "crop_stage": crop_stage},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
