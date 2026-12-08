"""CLI entrypoint and shared FertigationEngine orchestration pipeline."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
    default_policy_path,
    default_zones_path,
    load_json_file,
)
from fertigation_feats.drip_event_guard.service import DripEventGuardService
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService
from fertigation_feats.fert_batch_frame.contracts import BenchFrameInput
from fertigation_feats.fert_batch_frame.service import FertBatchFrameService
from fertigation_feats.fert_contract_hub.service import FertContractHubService
from fertigation_feats.fert_feat_audit.service import FertFeatAuditService
from fertigation_feats.probe_drop_mux.service import ProbeDropMuxService
from fertigation_feats.soil_welford_norm.service import SoilWelfordNormService


def default_db_path() -> Path:
    env_db = os.environ.get("FGF_DB_PATH")
    if env_db:
        return Path(env_db)
    return Path(__file__).resolve().parents[2] / "data" / "fertigation_feats.sqlite3"


def _sample_data_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


class FertigationEngine:
    """Coordinates all seven fertigation subpackages over a shared WAL store and registry."""

    def __init__(
        self,
        db_path: Path | str | None = None,
        policy_path: Path | str | None = None,
        zones_path: Path | str | None = None,
    ) -> None:
        self.policy = load_json_file(Path(policy_path) if policy_path else default_policy_path())
        self.zones_cfg = load_json_file(Path(zones_path) if zones_path else default_zones_path())
        self.store = FertWalStore(db_path or default_db_path(), initial_policy=self.policy)
        self.registry = ConfigCacheRegistry()
        self.guard = DripEventGuardService()
        self.bridge = EcSchemaBridgeService(self.registry)
        self.welford = SoilWelfordNormService()
        self.mux = ProbeDropMuxService(self.registry)
        self.packer = FertBatchFrameService()
        self.audit = FertFeatAuditService(self.store, self.registry)
        self.hub = FertContractHubService(
            store=self.store,
            registry=self.registry,
            base_policy=self.policy,
            bridge_service=self.bridge,
            mux_service=self.mux,
            audit_service=self.audit,
        )

    def close(self) -> None:
        self.store.close()

    def assemble_features(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "Payload must be a JSON object")

        request_id = str(payload.get("request_id", "")).strip()
        if not request_id:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "request_id is required")
        decision_ts = str(payload.get("decision_ts", "")).strip()
        if not decision_ts:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "decision_ts is required")
        benches = payload.get("benches")
        if not isinstance(benches, list) or not benches:
            raise FertigationDomainError("FGF_EMPTY_BATCH", "benches must be a non-empty list")

        active = self.hub.active_contract()
        target_version = str(payload.get("target_version") or active.schema_gen)
        if target_version not in {"v1", "v2", "v3"}:
            raise FertigationDomainError(
                "FGF_UNSUPPORTED_VERSION",
                f"Unsupported target_version: {target_version}",
            )

        feature_dag = payload.get("feature_dag")
        if feature_dag is None:
            feature_dag = self.zones_cfg.get("default_feature_dag", {})
        window_start_ts = payload.get("window_start_ts")
        pad_to_len = int(payload.get("pad_to_len", 1))

        dag_result, guard_reports = self.guard.guard_batch(
            benches=benches,
            decision_ts=decision_ts,
            feature_dag=feature_dag,
            window_start_ts=window_start_ts,
        )

        effective_policy = self.hub.effective_policy()
        config_hash = active.config_hash
        stage_baselines = self.zones_cfg.get("crop_stage_baselines", {})
        zones_map = self.zones_cfg.get("zones", {})
        welford_eps = float(effective_policy.get("welford_eps", 1e-8))

        bench_inputs: list[BenchFrameInput] = []
        mux_summaries = []
        welford_summaries = []
        migration_summaries = []

        for bench_raw, guard_rep in zip(benches, guard_reports):
            bench_id = guard_rep.bench_id
            zone_id = str(bench_raw.get("zone_id", "")).strip()
            zone_meta = zones_map.get(zone_id, {})
            crop_stage = str(
                bench_raw.get("crop_stage")
                or zone_meta.get("default_stage")
                or "vegetative"
            )
            source_version = str(bench_raw.get("schema_version") or "v1")
            stage_baseline = stage_baselines.get(crop_stage) or stage_baselines.get("vegetative") or {}

            guarded_dicts = [
                {
                    "event_id": ev.event_id,
                    "event_ts_utc": ev.event_ts_utc,
                    "ec_ms_cm": ev.ec_ms_cm,
                    "ph": ev.ph,
                    "substrate_temp_c": ev.substrate_temp_c,
                    "moisture_kpa": ev.moisture_kpa,
                    "nitrate_meq_l": ev.nitrate_meq_l,
                    "phosphate_meq_l": ev.phosphate_meq_l,
                    "potassium_meq_l": ev.potassium_meq_l,
                    "calcium_meq_l": ev.calcium_meq_l,
                    "magnesium_meq_l": ev.magnesium_meq_l,
                    "osmotic_bin": ev.osmotic_bin,
                    "probe_logits": list(ev.probe_logits),
                    "probe_online": ev.probe_online,
                }
                for ev in guard_rep.accepted_events
            ]

            mux_summary = self.mux.resolve_bench_stream(
                bench_id=bench_id,
                events=guarded_dicts,
                zone_id=zone_id,
                crop_stage=crop_stage,
                policy=effective_policy,
                zones_cfg=self.zones_cfg,
                config_hash=config_hash,
            )
            mux_summaries.append(mux_summary)

            bridged_inputs = []
            for raw_ev, resolved in zip(guarded_dicts, mux_summary.resolved_readings):
                merged_ev = resolved.to_payload_dict()
                merged_ev["osmotic_bin"] = raw_ev.get("osmotic_bin")
                bridged_inputs.append(merged_ev)

            migration = self.bridge.bridge_stream(
                events=bridged_inputs,
                source_version=source_version,
                target_version=target_version,
                crop_stage=crop_stage,
                policy=effective_policy,
                stage_baseline=stage_baseline,
                config_hash=config_hash,
            )
            migration_summaries.append(
                {
                    "bench_id": bench_id,
                    "source_version": source_version,
                    "target_version": target_version,
                    "cache_hits": migration.cache_hits,
                    "cache_misses": migration.cache_misses,
                    "invalidations_observed": migration.invalidations_observed,
                }
            )

            norm_result = self.welford.normalize_bench(
                bench_id=bench_id,
                records=[rec.to_feature_dict() for rec in migration.records],
                eps=welford_eps,
            )
            welford_summaries.append(norm_result.to_summary_dict())

            bench_inputs.append(
                BenchFrameInput(
                    bench_id=bench_id,
                    zone_id=zone_id,
                    crop_stage=crop_stage,
                    bridged_records=migration.records,
                    norm_points=norm_result.points,
                    resolved_probes=mux_summary.resolved_readings,
                    truncated_future_count=len(guard_rep.truncated_future_ids),
                )
            )

        packed_batch = self.packer.pack_batch(
            benches=bench_inputs,
            target_version=target_version,
            config_hash=config_hash,
            min_pad_len=pad_to_len,
        )
        audit_receipt = self.audit.record_frame_run(
            request_id=request_id,
            packed_batch=packed_batch,
            mux_summaries=mux_summaries,
        )

        return {
            "request_id": request_id,
            "contract": {
                "contract_id": active.contract_id,
                "version_num": active.version_num,
                "schema_gen": active.schema_gen,
                "config_hash": active.config_hash,
                "storage_mode": active.storage_mode,
            },
            "dag_validation": {
                "acyclic": dag_result.acyclic,
                "topo_order": list(dag_result.topo_order),
                "node_count": dag_result.node_count,
            },
            "guard_reports": [r.to_summary_dict() for r in guard_reports],
            "mux_summaries": [m.to_summary_dict() for m in mux_summaries],
            "migration_summaries": migration_summaries,
            "welford_summaries": welford_summaries,
            "packed_batch": packed_batch.to_dict(),
            "audit_receipt": audit_receipt,
            "cache_state": self.registry.current_state(),
        }

    def upgrade_contract(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "Payload must be a JSON object")
        if "expected_version" not in payload or "target_version" not in payload:
            raise FertigationDomainError(
                "FGF_VALIDATION_ERROR",
                "expected_version and target_version are required",
            )
        receipt = self.hub.upgrade(
            expected_version=int(payload["expected_version"]),
            target_version=str(payload["target_version"]),
            author=str(payload.get("author", "agronomy_operator")),
            note=str(payload.get("note", "Contract upgrade")),
            rules_patch=payload.get("rules_patch"),
            contract_id=str(payload.get("contract_id", "greenhouse_fertigation_main")),
        )
        return {
            "receipt": receipt.to_dict(),
            "active_contract": self.hub.active_contract().to_dict(),
            "cache_state": self.registry.current_state(),
        }

    def rollback_contract(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "Payload must be a JSON object")
        if "expected_version" not in payload:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "expected_version is required")
        rollback_ver = payload.get("rollback_to_version")
        receipt = self.hub.rollback(
            expected_version=int(payload["expected_version"]),
            rollback_to_version=int(rollback_ver) if rollback_ver is not None else None,
            target_version=payload.get("target_version"),
            author=str(payload.get("author", "agronomy_operator")),
            note=str(payload.get("note", "Contract rollback")),
            contract_id=str(payload.get("contract_id", "greenhouse_fertigation_main")),
        )
        return {
            "receipt": receipt.to_dict(),
            "active_contract": self.hub.active_contract().to_dict(),
            "cache_state": self.registry.current_state(),
        }

    def query_audit(
        self,
        limit: int = 25,
        config_hash_filter: str | None = None,
        export_path: str | None = None,
    ) -> dict[str, Any]:
        active = self.hub.active_contract()
        query_res = self.audit.query_archive(
            active_config_hash=active.config_hash,
            limit=limit,
            config_hash_filter=config_hash_filter,
        )
        out = query_res.to_dict()
        out["contract_history"] = self.hub.list_history(limit=limit)
        if export_path:
            receipt = self.audit.export_json(
                target_path=export_path,
                active_config_hash=active.config_hash,
                limit=limit,
            )
            out["export_receipt"] = receipt.to_dict()
        return out


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fertigation-feats",
        description="Greenhouse drip fertigation feature pipeline CLI",
    )
    parser.add_argument("--db-path", help="Optional SQLite WAL store path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run nominal greenhouse telemetry sample pipeline")
    sub.add_parser("degraded", help="Run degraded burst & leakage sample pipeline")

    asm = sub.add_parser("assemble", help="Assemble feature frames from input JSON")
    asm.add_argument("--input", required=True, help="Path to telemetry JSON payload")
    asm.add_argument("--target-version", choices=["v1", "v2", "v3"])
    asm.add_argument("--decision-ts", help="Override decision_ts in ISO-8601 UTC")
    asm.add_argument("--pad-to-len", type=int, default=1)

    upg = sub.add_parser("upgrade", help="Upgrade fertigation recipe contract")
    upg.add_argument("--expected-version", type=int, required=True)
    upg.add_argument("--target-version", required=True, choices=["v1", "v2", "v3"])
    upg.add_argument("--author", default="cli_operator")
    upg.add_argument("--note", default="CLI contract upgrade")
    upg.add_argument("--rules-json", help="Optional JSON string patching contract rules")

    rb = sub.add_parser("rollback", help="Roll back fertigation recipe contract")
    rb.add_argument("--expected-version", type=int, required=True)
    rb.add_argument("--rollback-to-version", type=int)
    rb.add_argument("--target-version", choices=["v1", "v2", "v3"])
    rb.add_argument("--author", default="cli_operator")
    rb.add_argument("--note", default="CLI contract rollback")

    aud = sub.add_parser("audit", help="Query or atomically export audit archive")
    aud.add_argument("--limit", type=int, default=25)
    aud.add_argument("--config-hash")
    aud.add_argument("--export-path")

    return parser


def run_cli(argv: list[str] | None = None) -> tuple[int, dict[str, Any]]:
    parser = _build_parser()
    args = parser.parse_args(argv)
    engine = FertigationEngine(db_path=args.db_path)
    try:
        if args.command == "demo":
            payload = load_json_file(_sample_data_dir() / "greenhouse_drip_telemetry.json")
            return 0, engine.assemble_features(payload)
        if args.command == "degraded":
            payload = load_json_file(_sample_data_dir() / "degraded_probe_burst.json")
            return 0, engine.assemble_features(payload)
        if args.command == "assemble":
            payload = load_json_file(Path(args.input))
            if args.target_version:
                payload["target_version"] = args.target_version
            if args.decision_ts:
                payload["decision_ts"] = args.decision_ts
            payload["pad_to_len"] = args.pad_to_len
            return 0, engine.assemble_features(payload)
        if args.command == "upgrade":
            patch = json.loads(args.rules_json) if args.rules_json else None
            return 0, engine.upgrade_contract(
                {
                    "expected_version": args.expected_version,
                    "target_version": args.target_version,
                    "author": args.author,
                    "note": args.note,
                    "rules_patch": patch,
                }
            )
        if args.command == "rollback":
            return 0, engine.rollback_contract(
                {
                    "expected_version": args.expected_version,
                    "rollback_to_version": args.rollback_to_version,
                    "target_version": args.target_version,
                    "author": args.author,
                    "note": args.note,
                }
            )
        if args.command == "audit":
            return 0, engine.query_audit(
                limit=args.limit,
                config_hash_filter=args.config_hash,
                export_path=args.export_path,
            )
        raise FertigationDomainError("FGF_UNKNOWN_COMMAND", f"Unknown command: {args.command}")
    except FertigationDomainError as exc:
        return 1, exc.to_dict()
    finally:
        engine.close()


def main(argv: list[str] | None = None) -> int:
    code, result = run_cli(argv)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
