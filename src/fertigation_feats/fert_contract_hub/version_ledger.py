"""Contract generation rules merger, upgrade/rollback validator, and hash propagator."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
)
from fertigation_feats.fert_contract_hub.contracts import (
    ContractStateView,
    ContractTransitionReceipt,
)

GEN_ORDER = {"v1": 1, "v2": 2, "v3": 3}


def build_merged_rules(
    base_policy: dict[str, Any],
    current_rules: dict[str, Any],
    target_schema_gen: str,
    rules_patch: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build deterministic canonical contract rules payload for config_hash computation."""
    if target_schema_gen not in GEN_ORDER:
        raise FertigationDomainError(
            "FGF_UNSUPPORTED_VERSION",
            f"Unsupported contract generation: {target_schema_gen}",
        )
    gen_cfg = deepcopy(base_policy.get("generations", {}).get(target_schema_gen, {}))
    calibration = deepcopy(current_rules.get("calibration") or base_policy.get("calibration", {}))
    bounds = deepcopy(current_rules.get("physical_bounds") or base_policy.get("physical_bounds", {}))
    welford_eps = float(current_rules.get("welford_eps") or base_policy.get("welford_eps", 1e-8))

    patch = dict(rules_patch or {})
    if "ood_energy_threshold" in patch:
        calibration["ood_energy_threshold"] = float(patch["ood_energy_threshold"])
    if "temperature" in patch:
        t_val = float(patch["temperature"])
        if t_val <= 0.0:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "calibration temperature must be > 0")
        calibration["temperature"] = t_val
    if "min_reliability_prob" in patch:
        calibration["min_reliability_prob"] = float(patch["min_reliability_prob"])
    if "ph_target_band" in patch and isinstance(patch["ph_target_band"], list):
        gen_cfg["ph_target_band"] = [float(x) for x in patch["ph_target_band"]]
    if "antagonism_k_ca_mg_warn" in patch:
        gen_cfg["antagonism_k_ca_mg_warn"] = float(patch["antagonism_k_ca_mg_warn"])
    if "osmotic_scale" in patch:
        gen_cfg["osmotic_scale"] = float(patch["osmotic_scale"])

    return {
        "schema_gen": target_schema_gen,
        "calibration": calibration,
        "physical_bounds": bounds,
        "generation_rules": gen_cfg,
        "welford_eps": welford_eps,
    }


def execute_contract_upgrade(
    store: FertWalStore,
    registry: ConfigCacheRegistry,
    base_policy: dict[str, Any],
    contract_id: str,
    expected_version: int,
    target_schema_gen: str,
    author: str,
    note: str,
    rules_patch: dict[str, Any] | None = None,
) -> ContractTransitionReceipt:
    """Upgrade contract version under BEGIN IMMEDIATE optimistic lock and invalidate caches."""
    if target_schema_gen not in GEN_ORDER:
        raise FertigationDomainError(
            "FGF_UNSUPPORTED_VERSION",
            f"Target schema generation must be one of {sorted(GEN_ORDER)}",
        )
    current = store.get_contract(contract_id)
    cur_gen = current["schema_gen"]
    if GEN_ORDER[target_schema_gen] < GEN_ORDER.get(cur_gen, 0):
        raise FertigationDomainError(
            "FGF_INVALID_VERSION_TRANSITION",
            f"Cannot upgrade backwards from {cur_gen} to {target_schema_gen}; use rollback instead",
            {"current_schema_gen": cur_gen, "target_schema_gen": target_schema_gen},
        )
    new_rules = build_merged_rules(
        base_policy=base_policy,
        current_rules=current["rules"],
        target_schema_gen=target_schema_gen,
        rules_patch=rules_patch,
    )
    prev_state, new_state = store.commit_contract_transition(
        contract_id=contract_id,
        expected_version=expected_version,
        target_schema_gen=target_schema_gen,
        new_rules=new_rules,
        action="upgrade",
        author=author,
        note=note,
    )
    invalidated = registry.propagate_hash(new_state["config_hash"])
    store.record_invalidation(
        old_hash=prev_state["config_hash"],
        new_hash=new_state["config_hash"],
        target_modules=invalidated,
        reason=f"upgrade:{prev_state['schema_gen']}->{new_state['schema_gen']}",
    )
    epoch = int(registry.current_state()["epoch"])
    return ContractTransitionReceipt(
        action="upgrade",
        contract_id=contract_id,
        previous_version=prev_state["version_num"],
        new_version=new_state["version_num"],
        previous_schema_gen=prev_state["schema_gen"],
        new_schema_gen=new_state["schema_gen"],
        old_config_hash=prev_state["config_hash"],
        new_config_hash=new_state["config_hash"],
        invalidated_modules=tuple(invalidated),
        cache_epoch=epoch,
        note=note,
    )


def execute_contract_rollback(
    store: FertWalStore,
    registry: ConfigCacheRegistry,
    base_policy: dict[str, Any],
    contract_id: str,
    expected_version: int,
    rollback_to_version: int | None,
    target_schema_gen: str | None,
    author: str,
    note: str,
) -> ContractTransitionReceipt:
    """Roll back contract to a historical version or earlier schema generation."""
    current = store.get_contract(contract_id)
    if rollback_to_version is not None:
        hist = store.get_history_version(contract_id, rollback_to_version)
        if hist is None:
            raise FertigationDomainError(
                "FGF_HISTORY_VERSION_NOT_FOUND",
                f"Historical version {rollback_to_version} not found for {contract_id}",
            )
        resolved_gen = hist["schema_gen"]
        restored_rules = deepcopy(hist["rules"])
    elif target_schema_gen is not None:
        if target_schema_gen not in GEN_ORDER:
            raise FertigationDomainError(
                "FGF_UNSUPPORTED_VERSION",
                f"Unsupported target schema generation: {target_schema_gen}",
            )
        resolved_gen = target_schema_gen
        restored_rules = build_merged_rules(
            base_policy=base_policy,
            current_rules=current["rules"],
            target_schema_gen=resolved_gen,
            rules_patch=None,
        )
    else:
        raise FertigationDomainError(
            "FGF_VALIDATION_ERROR",
            "Either rollback_to_version or target_schema_gen must be provided",
        )

    prev_state, new_state = store.commit_contract_transition(
        contract_id=contract_id,
        expected_version=expected_version,
        target_schema_gen=resolved_gen,
        new_rules=restored_rules,
        action="rollback",
        author=author,
        note=note,
    )
    invalidated = registry.propagate_hash(new_state["config_hash"])
    store.record_invalidation(
        old_hash=prev_state["config_hash"],
        new_hash=new_state["config_hash"],
        target_modules=invalidated,
        reason=f"rollback:{prev_state['schema_gen']}->{new_state['schema_gen']}",
    )
    epoch = int(registry.current_state()["epoch"])
    return ContractTransitionReceipt(
        action="rollback",
        contract_id=contract_id,
        previous_version=prev_state["version_num"],
        new_version=new_state["version_num"],
        previous_schema_gen=prev_state["schema_gen"],
        new_schema_gen=new_state["schema_gen"],
        old_config_hash=prev_state["config_hash"],
        new_config_hash=new_state["config_hash"],
        invalidated_modules=tuple(invalidated),
        cache_epoch=epoch,
        note=note,
    )


def build_state_view(contract: dict[str, Any]) -> ContractStateView:
    return ContractStateView(
        contract_id=contract["contract_id"],
        version_num=contract["version_num"],
        schema_gen=contract["schema_gen"],
        config_hash=contract["config_hash"],
        rules=contract["rules"],
        updated_at=contract["updated_at"],
        author=contract["author"],
        note=contract["note"],
        storage_mode=contract["storage_mode"],
    )
