"""Public service facade for fert_contract_hub propagating config_hash invalidations."""

from __future__ import annotations

from typing import Any

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
)
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService
from fertigation_feats.fert_contract_hub.contracts import (
    ContractStateView,
    ContractTransitionReceipt,
)
from fertigation_feats.fert_contract_hub.version_ledger import (
    build_state_view,
    execute_contract_rollback,
    execute_contract_upgrade,
)
from fertigation_feats.fert_feat_audit.service import FertFeatAuditService
from fertigation_feats.probe_drop_mux.service import ProbeDropMuxService


class FertContractHubService:
    """Manages versioned fertigation contracts and invalidates downstream feature caches."""

    def __init__(
        self,
        store: FertWalStore,
        registry: ConfigCacheRegistry,
        base_policy: dict[str, Any],
        bridge_service: EcSchemaBridgeService | None = None,
        mux_service: ProbeDropMuxService | None = None,
        audit_service: FertFeatAuditService | None = None,
    ) -> None:
        self._store = store
        self._registry = registry
        self._base_policy = base_policy
        self.bridge_service = bridge_service or EcSchemaBridgeService(registry)
        self.mux_service = mux_service or ProbeDropMuxService(registry)
        self.audit_service = audit_service or FertFeatAuditService(store, registry)
        active = self._store.get_contract()
        self._registry.propagate_hash(active["config_hash"])

    def active_contract(self, contract_id: str = "greenhouse_fertigation_main") -> ContractStateView:
        return build_state_view(self._store.get_contract(contract_id))

    def list_history(
        self,
        contract_id: str = "greenhouse_fertigation_main",
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        return self._store.list_history(contract_id=contract_id, limit=limit)

    def upgrade(
        self,
        expected_version: int,
        target_version: str,
        author: str = "agronomy_operator",
        note: str = "Contract upgrade",
        rules_patch: dict[str, Any] | None = None,
        contract_id: str = "greenhouse_fertigation_main",
    ) -> ContractTransitionReceipt:
        if expected_version < 1:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "expected_version must be >= 1")
        return execute_contract_upgrade(
            store=self._store,
            registry=self._registry,
            base_policy=self._base_policy,
            contract_id=contract_id,
            expected_version=expected_version,
            target_schema_gen=target_version,
            author=author,
            note=note,
            rules_patch=rules_patch,
        )

    def rollback(
        self,
        expected_version: int,
        rollback_to_version: int | None = None,
        target_version: str | None = None,
        author: str = "agronomy_operator",
        note: str = "Contract rollback",
        contract_id: str = "greenhouse_fertigation_main",
    ) -> ContractTransitionReceipt:
        if expected_version < 1:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "expected_version must be >= 1")
        return execute_contract_rollback(
            store=self._store,
            registry=self._registry,
            base_policy=self._base_policy,
            contract_id=contract_id,
            expected_version=expected_version,
            rollback_to_version=rollback_to_version,
            target_schema_gen=target_version,
            author=author,
            note=note,
        )

    def effective_policy(self, contract_id: str = "greenhouse_fertigation_main") -> dict[str, Any]:
        """Return policy merged with active contract overrides."""
        active = self._store.get_contract(contract_id)
        merged = dict(self._base_policy)
        rules = active["rules"]
        merged["calibration"] = dict(rules.get("calibration", merged.get("calibration", {})))
        merged["physical_bounds"] = dict(rules.get("physical_bounds", merged.get("physical_bounds", {})))
        merged["welford_eps"] = float(rules.get("welford_eps", merged.get("welford_eps", 1e-8)))
        generations = dict(merged.get("generations", {}))
        generations[active["schema_gen"]] = dict(rules.get("generation_rules", {}))
        merged["generations"] = generations
        return merged
