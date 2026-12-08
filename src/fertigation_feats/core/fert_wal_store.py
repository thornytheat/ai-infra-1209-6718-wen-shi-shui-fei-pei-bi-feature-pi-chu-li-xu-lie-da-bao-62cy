"""SQLite WAL store, optimistic contract locking, atomic JSON export, and config-hash cache."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
from typing import Any, Callable


class FertigationDomainError(Exception):
    """Structured domain exception carrying stable error codes for CLI and HTTP."""

    def __init__(self, code: str, message: str, detail: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_code": self.code,
            "message": self.message,
            "detail": self.detail,
        }


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _project_root() -> Path:
    return Path(__file__).resolve().parents[3]


def default_policy_path() -> Path:
    env_path = os.environ.get("FGF_POLICY_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "fertigation_policy.json"


def default_zones_path() -> Path:
    env_path = os.environ.get("FGF_ZONES_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "greenhouse_zones.json"


def load_json_file(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise FertigationDomainError("FGF_INVALID_CONFIG", f"Expected JSON object in {path}")
    return data


def compute_config_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def atomic_write_json(target_path: Path | str, payload: Any) -> Path:
    """Write JSON atomically via NamedTemporaryFile in target directory + os.replace."""
    dest = Path(target_path)
    parent = dest.parent
    try:
        parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise FertigationDomainError(
            "FGF_STORAGE_READONLY",
            f"Cannot prepare export directory {parent}: {exc}",
            {"target_path": str(dest)},
        ) from exc

    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(parent),
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = tmp_file.name
            json.dump(payload, tmp_file, ensure_ascii=False, indent=2, sort_keys=True)
            tmp_file.write("\n")
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, dest)
        tmp_path = None
        return dest
    except OSError as exc:
        raise FertigationDomainError(
            "FGF_STORAGE_READONLY",
            f"Atomic JSON export failed for {dest}: {exc}",
            {"target_path": str(dest)},
        ) from exc
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


class ConfigCacheRegistry:
    """Tracks config_hash-bound module caches and propagates deterministic invalidation."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active_hash = ""
        self._epoch = 0
        self._caches: dict[str, dict[tuple[str, str], Any]] = {}
        self._hooks: dict[str, Callable[[str, str], None]] = {}
        self._invalidation_counts: dict[str, int] = {}

    def register_module(
        self,
        module_name: str,
        on_invalidate: Callable[[str, str], None] | None = None,
    ) -> None:
        with self._lock:
            self._caches.setdefault(module_name, {})
            self._invalidation_counts.setdefault(module_name, 0)
            if on_invalidate is not None:
                self._hooks[module_name] = on_invalidate

    def current_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active_config_hash": self._active_hash,
                "epoch": self._epoch,
                "modules": {
                    mod: {
                        "cached_entries": len(entries),
                        "invalidations": self._invalidation_counts.get(mod, 0),
                    }
                    for mod, entries in sorted(self._caches.items())
                },
            }

    def get(self, module_name: str, config_hash: str, upstream_digest: str) -> Any | None:
        with self._lock:
            if self._active_hash and config_hash != self._active_hash:
                return None
            return self._caches.get(module_name, {}).get((config_hash, upstream_digest))

    def put(self, module_name: str, config_hash: str, upstream_digest: str, value: Any) -> None:
        with self._lock:
            bucket = self._caches.setdefault(module_name, {})
            bucket[(config_hash, upstream_digest)] = value

    def propagate_hash(self, new_config_hash: str) -> list[str]:
        with self._lock:
            old_hash = self._active_hash
            if old_hash == new_config_hash:
                return []
            self._active_hash = new_config_hash
            self._epoch += 1
            invalidated: list[str] = []
            for mod, bucket in sorted(self._caches.items()):
                stale_keys = [k for k in bucket if k[0] != new_config_hash]
                if stale_keys or old_hash:
                    for key in stale_keys:
                        del bucket[key]
                    self._invalidation_counts[mod] = self._invalidation_counts.get(mod, 0) + 1
                    invalidated.append(mod)
                hook = self._hooks.get(mod)
                if hook is not None:
                    hook(old_hash, new_config_hash)
            return invalidated


class FertWalStore:
    """SQLite WAL-backed persistence with BEGIN IMMEDIATE optimistic version locking."""

    def __init__(self, db_path: Path | str, initial_policy: dict[str, Any] | None = None) -> None:
        self.requested_path = Path(db_path)
        self._lock = threading.RLock()
        self.storage_mode = "sqlite_wal"
        self.storage_warning: str | None = None
        self._conn = self._open_connection(self.requested_path)
        self._init_schema()
        if initial_policy is not None:
            self.ensure_seeded(initial_policy)

    def _open_connection(self, path: Path) -> sqlite3.Connection:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(path), timeout=5.0, check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=3000")
            return conn
        except (OSError, sqlite3.Error) as exc:
            self.storage_mode = "readonly_memory_fallback"
            self.storage_warning = f"Falling back to in-memory store for {path}: {exc}"
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS fert_contract_state (
                    contract_id TEXT PRIMARY KEY,
                    version_num INTEGER NOT NULL,
                    schema_gen TEXT NOT NULL,
                    rules_json TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    author TEXT NOT NULL,
                    note TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fert_contract_history (
                    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    contract_id TEXT NOT NULL,
                    version_num INTEGER NOT NULL,
                    schema_gen TEXT NOT NULL,
                    rules_json TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    action TEXT NOT NULL,
                    author TEXT NOT NULL,
                    note TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fert_audit_archive (
                    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    schema_gen TEXT NOT NULL,
                    bench_count INTEGER NOT NULL,
                    truncated_future_count INTEGER NOT NULL,
                    fallback_summary_json TEXT NOT NULL,
                    frame_digest TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fert_invalidation_log (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    old_config_hash TEXT NOT NULL,
                    new_config_hash TEXT NOT NULL,
                    target_modules_json TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def ensure_seeded(self, policy: dict[str, Any], contract_id: str = "greenhouse_fertigation_main") -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM fert_contract_state WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if row is not None:
                return self._row_to_contract(row)
            default_gen = str(policy.get("default_contract_version", "v2"))
            gen_cfg = dict(policy.get("generations", {}).get(default_gen, {}))
            rules_payload = {
                "schema_gen": default_gen,
                "calibration": policy.get("calibration", {}),
                "physical_bounds": policy.get("physical_bounds", {}),
                "generation_rules": gen_cfg,
                "welford_eps": policy.get("welford_eps", 1e-8),
            }
            cfg_hash = compute_config_hash(rules_payload)
            now = utc_now_iso()
            rules_json = json.dumps(rules_payload, sort_keys=True, ensure_ascii=False)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO fert_contract_state (
                        contract_id, version_num, schema_gen, rules_json,
                        config_hash, updated_at, author, note
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (contract_id, 1, default_gen, rules_json, cfg_hash, now, "system_seed", "Initial contract seed"),
                )
                self._conn.execute(
                    """
                    INSERT INTO fert_contract_history (
                        contract_id, version_num, schema_gen, rules_json,
                        config_hash, action, author, note, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (contract_id, 1, default_gen, rules_json, cfg_hash, "seed", "system_seed", "Initial contract seed", now),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return self.get_contract(contract_id)

    def _row_to_contract(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "contract_id": row["contract_id"],
            "version_num": int(row["version_num"]),
            "schema_gen": row["schema_gen"],
            "rules": json.loads(row["rules_json"]),
            "config_hash": row["config_hash"],
            "updated_at": row["updated_at"],
            "author": row["author"],
            "note": row["note"],
            "storage_mode": self.storage_mode,
        }

    def get_contract(self, contract_id: str = "greenhouse_fertigation_main") -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM fert_contract_state WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
            if row is None:
                raise FertigationDomainError("FGF_CONTRACT_NOT_FOUND", f"Unknown contract_id: {contract_id}")
            return self._row_to_contract(row)

    def commit_contract_transition(
        self,
        contract_id: str,
        expected_version: int,
        target_schema_gen: str,
        new_rules: dict[str, Any],
        action: str,
        author: str,
        note: str,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Optimistic-locked transition via BEGIN IMMEDIATE checking expected_version."""
        new_hash = compute_config_hash(new_rules)
        rules_json = json.dumps(new_rules, sort_keys=True, ensure_ascii=False)
        now = utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur_row = self._conn.execute(
                    "SELECT * FROM fert_contract_state WHERE contract_id = ?",
                    (contract_id,),
                ).fetchone()
                if cur_row is None:
                    raise FertigationDomainError("FGF_CONTRACT_NOT_FOUND", f"Unknown contract_id: {contract_id}")
                prev_contract = self._row_to_contract(cur_row)
                current_version = int(cur_row["version_num"])
                if current_version != expected_version:
                    raise FertigationDomainError(
                        "FGF_STALE_CONTRACT_VERSION",
                        f"Expected version {expected_version}, but current active version is {current_version}",
                        {
                            "contract_id": contract_id,
                            "expected_version": expected_version,
                            "actual_version": current_version,
                            "active_config_hash": cur_row["config_hash"],
                        },
                    )
                next_version = current_version + 1
                cursor = self._conn.execute(
                    """
                    UPDATE fert_contract_state
                    SET version_num = ?, schema_gen = ?, rules_json = ?, config_hash = ?,
                        updated_at = ?, author = ?, note = ?
                    WHERE contract_id = ? AND version_num = ?
                    """,
                    (next_version, target_schema_gen, rules_json, new_hash, now, author, note, contract_id, expected_version),
                )
                if cursor.rowcount != 1:
                    raise FertigationDomainError(
                        "FGF_STALE_CONTRACT_VERSION",
                        "Concurrent modification rejected by optimistic version guard",
                        {"contract_id": contract_id, "expected_version": expected_version},
                    )
                self._conn.execute(
                    """
                    INSERT INTO fert_contract_history (
                        contract_id, version_num, schema_gen, rules_json,
                        config_hash, action, author, note, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (contract_id, next_version, target_schema_gen, rules_json, new_hash, action, author, note, now),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return prev_contract, self.get_contract(contract_id)

    def get_history_version(self, contract_id: str, version_num: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM fert_contract_history
                WHERE contract_id = ? AND version_num = ?
                ORDER BY history_id DESC LIMIT 1
                """,
                (contract_id, version_num),
            ).fetchone()
            if row is None:
                return None
            return {
                "contract_id": row["contract_id"],
                "version_num": int(row["version_num"]),
                "schema_gen": row["schema_gen"],
                "rules": json.loads(row["rules_json"]),
                "config_hash": row["config_hash"],
                "action": row["action"],
                "author": row["author"],
                "note": row["note"],
                "created_at": row["created_at"],
            }

    def list_history(self, contract_id: str = "greenhouse_fertigation_main", limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM fert_contract_history
                WHERE contract_id = ?
                ORDER BY version_num DESC, history_id DESC
                LIMIT ?
                """,
                (contract_id, limit),
            ).fetchall()
            return [
                {
                    "version_num": int(r["version_num"]),
                    "schema_gen": r["schema_gen"],
                    "config_hash": r["config_hash"],
                    "action": r["action"],
                    "author": r["author"],
                    "note": r["note"],
                    "created_at": r["created_at"],
                }
                for r in rows
            ]

    def record_invalidation(
        self,
        old_hash: str,
        new_hash: str,
        target_modules: list[str],
        reason: str,
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO fert_invalidation_log (
                        old_config_hash, new_config_hash, target_modules_json, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (old_hash, new_hash, json.dumps(target_modules), reason, utc_now_iso()),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def append_audit_record(
        self,
        request_id: str,
        config_hash: str,
        schema_gen: str,
        bench_count: int,
        truncated_future_count: int,
        fallback_summary: dict[str, Any],
        frame_digest: str,
        status: str,
    ) -> int:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    INSERT INTO fert_audit_archive (
                        request_id, config_hash, schema_gen, bench_count,
                        truncated_future_count, fallback_summary_json, frame_digest,
                        status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        request_id,
                        config_hash,
                        schema_gen,
                        bench_count,
                        truncated_future_count,
                        json.dumps(fallback_summary, sort_keys=True, ensure_ascii=False),
                        frame_digest,
                        status,
                        utc_now_iso(),
                    ),
                )
                self._conn.execute("COMMIT")
                return int(cur.lastrowid)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def query_audit_records(self, limit: int = 25, config_hash: str | None = None) -> dict[str, Any]:
        with self._lock:
            if config_hash:
                rows = self._conn.execute(
                    """
                    SELECT * FROM fert_audit_archive
                    WHERE config_hash = ?
                    ORDER BY audit_id DESC LIMIT ?
                    """,
                    (config_hash, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM fert_audit_archive
                    ORDER BY audit_id DESC LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
            inv_rows = self._conn.execute(
                "SELECT * FROM fert_invalidation_log ORDER BY event_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return {
                "storage_mode": self.storage_mode,
                "storage_warning": self.storage_warning,
                "records": [
                    {
                        "audit_id": int(r["audit_id"]),
                        "request_id": r["request_id"],
                        "config_hash": r["config_hash"],
                        "schema_gen": r["schema_gen"],
                        "bench_count": int(r["bench_count"]),
                        "truncated_future_count": int(r["truncated_future_count"]),
                        "fallback_summary": json.loads(r["fallback_summary_json"]),
                        "frame_digest": r["frame_digest"],
                        "status": r["status"],
                        "created_at": r["created_at"],
                    }
                    for r in rows
                ],
                "invalidation_events": [
                    {
                        "event_id": int(r["event_id"]),
                        "old_config_hash": r["old_config_hash"],
                        "new_config_hash": r["new_config_hash"],
                        "target_modules": json.loads(r["target_modules_json"]),
                        "reason": r["reason"],
                        "created_at": r["created_at"],
                    }
                    for r in inv_rows
                ],
            }
