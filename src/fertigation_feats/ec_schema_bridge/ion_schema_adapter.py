"""Multi-generation schema bridge logic: v1 EC/pH -> v2 osmotic bins -> v3 NPK ratios."""

from __future__ import annotations

from decimal import Decimal, ROUND_DOWN
import hashlib
import json
from typing import Any

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.ec_schema_bridge.contracts import BridgedSchemaRecord, OsmoticBinRule

SUPPORTED_VERSIONS = ("v1", "v2", "v3")


def normalize_ion_shares_decimal(
    nitrate_meq: float,
    phosphate_meq: float,
    potassium_meq: float,
) -> dict[str, float]:
    """Allocate N:P:K ion shares to sum exactly to 1.0000 via largest-remainder."""
    raw_vals = [
        ("N", max(0.0, float(nitrate_meq))),
        ("P", max(0.0, float(phosphate_meq))),
        ("K", max(0.0, float(potassium_meq))),
    ]
    total = sum(v for _, v in raw_vals)
    if total <= 0.0:
        return {"N": 0.3334, "P": 0.3333, "K": 0.3333}

    scale = Decimal("10000")
    total_dec = Decimal(str(total))
    exact_units: list[tuple[str, int, Decimal]] = []
    for key, val in raw_vals:
        exact = (Decimal(str(val)) / total_dec) * scale
        floored = int(exact.to_integral_value(rounding=ROUND_DOWN))
        rem = exact - Decimal(floored)
        exact_units.append((key, floored, rem))

    deficit = 10000 - sum(u for _, u, _ in exact_units)
    ranked = sorted(exact_units, key=lambda item: (-item[2], item[0]))
    adjusted: dict[str, int] = {k: u for k, u, _ in exact_units}
    for idx in range(deficit):
        key = ranked[idx % len(ranked)][0]
        adjusted[key] += 1

    return {k: float(Decimal(adjusted[k]) / scale) for k, _, _ in exact_units}


def resolve_osmotic_bin(
    ec_ms_cm: float,
    crop_stage: str,
    bins_by_stage: dict[str, list[dict[str, Any]]],
) -> str:
    """Classify EC into crop-stage osmotic bin using half-open [low, high) intervals."""
    stage_bins = bins_by_stage.get(crop_stage) or bins_by_stage.get("vegetative") or []
    rules = [
        OsmoticBinRule(
            label=str(b["label"]),
            low_inclusive=float(b["low"]),
            high_exclusive=float(b["high"]),
        )
        for b in stage_bins
    ]
    for rule in rules:
        if rule.contains(ec_ms_cm):
            return rule.label
    if rules and ec_ms_cm >= rules[-1].high_exclusive:
        return rules[-1].label
    return "optimal"


def compute_osmotic_mpa(ec_ms_cm: float, substrate_temp_c: float, osmotic_scale: float = 0.36) -> float:
    """Estimate root-zone osmotic potential (MPa) with temperature correction."""
    temp_factor = 1.0 + 0.0034 * (substrate_temp_c - 20.0)
    return round(-0.036 * max(0.0, ec_ms_cm) * (osmotic_scale / 0.36) * max(0.5, temp_factor), 6)


def compute_antagonism_index(
    potassium_meq: float,
    calcium_meq: float,
    magnesium_meq: float,
) -> float:
    """Compute K / (Ca + Mg) milliequivalent antagonism ratio safely."""
    divalent = max(0.05, float(calcium_meq) + float(magnesium_meq))
    return round(max(0.0, float(potassium_meq)) / divalent, 6)


def bridge_record(
    payload: dict[str, Any],
    source_version: str,
    target_version: str,
    crop_stage: str,
    policy: dict[str, Any],
    stage_baseline: dict[str, Any],
    config_hash: str,
) -> BridgedSchemaRecord:
    """Adapt a telemetry event across v1, v2, and v3 contract generations."""
    if source_version not in SUPPORTED_VERSIONS:
        raise FertigationDomainError(
            "FGF_UNSUPPORTED_VERSION",
            f"Unsupported source schema version: {source_version}",
        )
    if target_version not in SUPPORTED_VERSIONS:
        raise FertigationDomainError(
            "FGF_UNSUPPORTED_VERSION",
            f"Unsupported target schema version: {target_version}",
        )

    event_id = str(payload.get("event_id", ""))
    ec = float(payload["ec_ms_cm"])
    ph = float(payload["ph"])
    temp_c = float(payload["substrate_temp_c"])
    moisture_kpa = float(payload["moisture_kpa"])

    migrated: list[str] = []
    defaulted: list[str] = []

    gen_v2 = policy.get("generations", {}).get("v2", {})
    gen_v3 = policy.get("generations", {}).get("v3", {})
    gen_v1 = policy.get("generations", {}).get("v1", {})
    bins_by_stage = (
        gen_v3.get("osmotic_bins_by_stage")
        or gen_v2.get("osmotic_bins_by_stage")
        or {}
    )
    ph_band = gen_v3.get("ph_target_band") or gen_v2.get("ph_target_band") or [5.5, 6.4]
    ph_mid = (float(ph_band[0]) + float(ph_band[1])) * 0.5
    ph_drift = round(ph - ph_mid, 6)

    raw_bin = payload.get("osmotic_bin")
    if target_version in ("v2", "v3"):
        computed_bin = resolve_osmotic_bin(ec, crop_stage, bins_by_stage)
        if raw_bin is None or source_version == "v1":
            osmotic_bin = computed_bin
            migrated.append("osmotic_bin")
        else:
            osmotic_bin = str(raw_bin)
    else:
        osmotic_bin = str(raw_bin) if raw_bin is not None else "raw_v1"

    osmotic_scale = float(gen_v1.get("osmotic_scale", 0.36))
    osmotic_mpa = compute_osmotic_mpa(ec, temp_c, osmotic_scale=osmotic_scale)

    if target_version == "v3":
        stage_targets = gen_v3.get("stage_npk_targets", {}).get(
            crop_stage, {"N": 0.40, "P": 0.20, "K": 0.40}
        )
        n_val = payload.get("nitrate_meq_l")
        p_val = payload.get("phosphate_meq_l")
        k_val = payload.get("potassium_meq_l")
        if n_val is None or p_val is None or k_val is None:
            defaulted.append("npk_shares")
            n_meq = float(stage_targets["N"]) * max(0.5, ec) * 8.0
            p_meq = float(stage_targets["P"]) * max(0.5, ec) * 8.0
            k_meq = float(stage_targets["K"]) * max(0.5, ec) * 8.0
        else:
            n_meq = float(n_val)
            p_meq = float(p_val)
            k_meq = float(k_val)
            if source_version != "v3":
                migrated.append("npk_shares")
        npk_shares = normalize_ion_shares_decimal(n_meq, p_meq, k_meq)

        ca_val = payload.get("calcium_meq_l")
        mg_val = payload.get("magnesium_meq_l")
        if ca_val is None or mg_val is None:
            defaulted.append("ca_mg_k_antagonism")
            ca_meq = float(stage_baseline.get("calcium_meq_l", 6.5))
            mg_meq = float(stage_baseline.get("magnesium_meq_l", 2.4))
        else:
            ca_meq = float(ca_val)
            mg_meq = float(mg_val)
            if source_version != "v3":
                migrated.append("ca_mg_k_antagonism")
        antagonism = compute_antagonism_index(k_meq, ca_meq, mg_meq)
        if source_version != "v3":
            migrated.append("osmotic_mpa")
    else:
        npk_shares = {}
        antagonism = 0.0

    return BridgedSchemaRecord(
        event_id=event_id,
        source_version=source_version,
        target_version=target_version,
        crop_stage=crop_stage,
        ec_ms_cm=round(ec, 6),
        ph=round(ph, 6),
        substrate_temp_c=round(temp_c, 6),
        moisture_kpa=round(moisture_kpa, 6),
        osmotic_bin=osmotic_bin,
        ph_drift_delta=ph_drift,
        osmotic_mpa=osmotic_mpa,
        npk_shares=npk_shares,
        ca_mg_k_antagonism=antagonism,
        migrated_fields=tuple(sorted(set(migrated))),
        defaulted_fields=tuple(sorted(set(defaulted))),
        config_hash=config_hash,
        cache_hit=False,
    )


def digest_bridge_input(payload: dict[str, Any], source_version: str, target_version: str, crop_stage: str) -> str:
    clean_payload = {k: v for k, v in payload.items() if k not in {"cache_hit"}}
    canonical = json.dumps(
        {
            "payload": clean_payload,
            "source_version": source_version,
            "target_version": target_version,
            "crop_stage": crop_stage,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
