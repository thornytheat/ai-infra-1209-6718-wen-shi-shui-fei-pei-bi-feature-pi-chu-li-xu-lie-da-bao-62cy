"""Typed contracts for optimistic-locked contract upgrades, rollbacks, and propagation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ContractStateView:
    """Snapshot of the active greenhouse fertigation recipe contract."""

    contract_id: str
    version_num: int
    schema_gen: str
    config_hash: str
    rules: dict[str, Any]
    updated_at: str
    author: str
    note: str
    storage_mode: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_id": self.contract_id,
            "version_num": self.version_num,
            "schema_gen": self.schema_gen,
            "config_hash": self.config_hash,
            "rules": dict(self.rules),
            "updated_at": self.updated_at,
            "author": self.author,
            "note": self.note,
            "storage_mode": self.storage_mode,
        }


@dataclass(frozen=True)
class ContractTransitionReceipt:
    """Receipt returned after an optimistic-locked contract upgrade or rollback."""

    action: str
    contract_id: str
    previous_version: int
    new_version: int
    previous_schema_gen: str
    new_schema_gen: str
    old_config_hash: str
    new_config_hash: str
    invalidated_modules: tuple[str, ...]
    cache_epoch: int
    note: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "contract_id": self.contract_id,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_schema_gen": self.previous_schema_gen,
            "new_schema_gen": self.new_schema_gen,
            "old_config_hash": self.old_config_hash,
            "new_config_hash": self.new_config_hash,
            "invalidated_modules": list(self.invalidated_modules),
            "cache_epoch": self.cache_epoch,
            "note": self.note,
        }
