"""Pure stdlib ThreadingHTTPServer exposing greenhouse fertigation feature APIs."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import signal
import sys
from typing import Any
from urllib.parse import parse_qs, urlparse

from fertigation_feats.batch_resume.contracts import BatchInterrupted
from fertigation_feats.batch_resume.resume_service import BatchResumeService
from fertigation_feats.cli import FertigationEngine
from fertigation_feats.core.fert_wal_store import FertigationDomainError

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {
        "method": "GET",
        "path": "/healthz",
        "summary": "Liveness probe with active contract version and config_hash",
    },
    {
        "method": "GET",
        "path": "/routes",
        "summary": "Structured route inventory for fertigation feature service",
    },
    {
        "method": "POST",
        "path": "/api/fert/features",
        "summary": "Guard temporal leakage, bridge v1/v2/v3 schema, apply 3-tier probe fallback, and pack invariant batch frames",
    },
    {
        "method": "POST",
        "path": "/api/fert/batches/resume",
        "summary": "Chunked checkpointed batch assembly with idempotent retry and contract-caliber adjudication",
    },
    {
        "method": "GET",
        "path": "/api/fert/batches/{batch_id}",
        "summary": "Fetch batch ledger, segment checkpoints, and caliber adjudication verdict",
    },
    {
        "method": "POST",
        "path": "/api/fert/batches/{batch_id}/adjudicate",
        "summary": "Rule which checkpoint segments remain usable under pinned or active contract caliber",
    },
    {
        "method": "POST",
        "path": "/api/fert/contract/upgrade",
        "summary": "Optimistic-locked contract upgrade propagating config_hash cache invalidation",
    },
    {
        "method": "POST",
        "path": "/api/fert/contract/rollback",
        "summary": "Optimistic-locked contract rollback propagating config_hash cache invalidation",
    },
    {
        "method": "GET",
        "path": "/api/fert/audit",
        "summary": "Query config-hash-bound audit archive and invalidation events",
    },
)


class FertigationHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer holding a shared FertigationEngine instance."""

    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], engine: FertigationEngine) -> None:
        self.engine = engine
        super().__init__(server_address, FertigationRequestHandler)


class FertigationRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler with structured 200/400/404 responses."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            raise FertigationDomainError("FGF_INVALID_JSON", "Missing Content-Length header")
        try:
            content_length = int(raw_len)
        except ValueError as exc:
            raise FertigationDomainError("FGF_INVALID_JSON", "Invalid Content-Length header") from exc
        if content_length <= 0:
            raise FertigationDomainError("FGF_INVALID_JSON", "Request body cannot be empty")
        raw_bytes = self.rfile.read(content_length)
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise FertigationDomainError("FGF_INVALID_JSON", f"Malformed JSON payload: {exc}") from exc
        if not isinstance(parsed, dict):
            raise FertigationDomainError("FGF_INVALID_JSON", "JSON root must be an object")
        return parsed

    def do_GET(self) -> None:
        parsed_url = urlparse(self.path)
        path = parsed_url.path
        engine: FertigationEngine = self.server.engine  # type: ignore[attr-defined]
        try:
            if path == "/healthz":
                active = engine.hub.active_contract()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "fertigation-feats",
                        "active_version": active.version_num,
                        "schema_gen": active.schema_gen,
                        "config_hash": active.config_hash,
                        "storage_mode": active.storage_mode,
                    },
                )
                return
            if path == "/routes":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "service": "fertigation-feats",
                        "routes": list(ROUTE_CATALOG),
                    },
                )
                return
            if path == "/api/fert/audit":
                qs = parse_qs(parsed_url.query)
                raw_limit = qs.get("limit", ["25"])[0]
                try:
                    limit = int(raw_limit)
                except ValueError as exc:
                    raise FertigationDomainError("FGF_VALIDATION_ERROR", "limit must be an integer") from exc
                cfg_hash = qs.get("config_hash", [None])[0]
                export_path = qs.get("export_path", [None])[0]
                result = engine.query_audit(
                    limit=limit,
                    config_hash_filter=cfg_hash,
                    export_path=export_path,
                )
                self._send_json(HTTPStatus.OK, result)
                return
            if path.startswith("/api/fert/batches/"):
                batch_id = path[len("/api/fert/batches/"):].strip("/")
                if not batch_id or "/" in batch_id:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"error_code": "FGF_ROUTE_NOT_FOUND", "message": f"Unknown batch route: {path}"},
                    )
                    return
                resume_service: BatchResumeService = self.server.resume_service  # type: ignore[attr-defined]
                self._send_json(HTTPStatus.OK, resume_service.get_batch_status(batch_id))
                return

            self._send_json(
                HTTPStatus.NOT_FOUND,
                {
                    "error_code": "FGF_ROUTE_NOT_FOUND",
                    "message": f"Unknown GET route: {path}",
                },
            )
        except FertigationDomainError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())
        except Exception as exc:
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error_code": "FGF_INTERNAL_ERROR", "message": str(exc)},
            )

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        engine: FertigationEngine = self.server.engine  # type: ignore[attr-defined]
        resume_service: BatchResumeService = self.server.resume_service  # type: ignore[attr-defined]
        try:
            body = self._read_json_body()
            if path == "/api/fert/features":
                # Opt-in resumable/idempotent path: clients may attach an
                # idempotency_key/batch_id (or "resume": true) to the same
                # feature payload so retries book the batch exactly once.
                if body.get("idempotency_key") or body.get("batch_id") or body.get("resume"):
                    result = resume_service.submit_or_resume(body)
                    self._send_json(HTTPStatus.OK, result)
                    return
                result = engine.assemble_features(body)
                self._send_json(HTTPStatus.OK, result)
                return
            if path == "/api/fert/batches/resume":
                try:
                    result = resume_service.submit_or_resume(body)
                except BatchInterrupted as exc:
                    self._send_json(HTTPStatus.OK, {"status": "INTERRUPTED", **exc.to_dict()})
                    return
                self._send_json(HTTPStatus.OK, result)
                return
            if path.startswith("/api/fert/batches/") and path.endswith("/adjudicate"):
                batch_id = path[len("/api/fert/batches/"):-len("/adjudicate")].strip("/")
                mode = body.get("caliber_mode") if isinstance(body, dict) else None
                self._send_json(
                    HTTPStatus.OK,
                    resume_service.adjudicate(batch_id, mode),
                )
                return
            if path == "/api/fert/contract/upgrade":
                result = engine.upgrade_contract(body)
                self._send_json(HTTPStatus.OK, result)
                return
            if path == "/api/fert/contract/rollback":
                result = engine.rollback_contract(body)
                self._send_json(HTTPStatus.OK, result)
                return

            self._send_json(
                HTTPStatus.NOT_FOUND,
                {
                    "error_code": "FGF_ROUTE_NOT_FOUND",
                    "message": f"Unknown POST route: {path}",
                },
            )
        except FertigationDomainError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, exc.to_dict())
        except (ValueError, TypeError) as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error_code": "FGF_VALIDATION_ERROR", "message": str(exc)},
            )
        except Exception as exc:
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error_code": "FGF_INTERNAL_ERROR", "message": str(exc)},
            )


def create_server(
    host: str | None = None,
    port: int | None = None,
    db_path: str | None = None,
) -> FertigationHTTPServer:
    resolved_host = host or os.environ.get("FGF_HOST", "0.0.0.0")
    resolved_port = int(port if port is not None else os.environ.get("FGF_PORT", "8000"))
    engine = FertigationEngine(db_path=db_path)
    resume_service = BatchResumeService(engine=engine)
    server = FertigationHTTPServer((resolved_host, resolved_port), engine)
    server.resume_service = resume_service  # type: ignore[attr-defined]
    return server


def main() -> int:
    server = create_server()

    def _shutdown_handler(signum: int, frame: Any) -> None:
        server.shutdown()

    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)
    try:
        server.serve_forever()
    finally:
        server.engine.close()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
