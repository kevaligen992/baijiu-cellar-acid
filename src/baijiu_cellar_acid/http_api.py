from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Tuple
from urllib.parse import parse_qs, urlparse

from .distill_ckpt_db import EpochConflictError
from .pipeline import CellarFermentPipeline

API_ROUTES = (
    {"method": "GET", "path": "/healthz", "description": "Service liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "description": "List available diagnostic and control routes"},
    {"method": "POST", "path": "/api/v1/cellar/commit", "description": "Ingest, align, gate, reduce, and commit a mud-pit batch"},
    {"method": "GET", "path": "/api/v1/cellar/epochs", "description": "Inspect committed and rolled-back cellar checkpoint epochs"},
    {"method": "POST", "path": "/api/v1/cellar/rollback", "description": "Rollback to a target epoch and advance cross-module fences"},
    {"method": "POST", "path": "/api/v1/cellar/retract", "description": "Formal deterministic-replay correction: ledger, spoilage holds, and model weights match an as-never-sampled state"},
)


class CellarRequestRouter:
    """Protocol-agnostic HTTP router for direct unit dispatch and ThreadingHTTPServer execution."""

    def __init__(self, pipeline: CellarFermentPipeline) -> None:
        self.pipeline = pipeline

    @staticmethod
    def _parse_json_body(body: bytes) -> Dict[str, Any]:
        if not body:
            return {}
        decoded = json.loads(body.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("JSON payload must be an object")
        return decoded

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> Tuple[int, Dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        verb = method.upper()

        try:
            if verb == "GET" and path == "/healthz":
                cur_epoch, cur_fence, cur_policy = self.pipeline.db_svc.get_meta()
                return int(HTTPStatus.OK), {
                    "status": "ok",
                    "service": "baijiu_cellar_acid",
                    "current_epoch_id": cur_epoch,
                    "current_epoch_fence": cur_fence,
                    "active_policy_revision": cur_policy,
                    "journal_mode": self.pipeline.db_svc.journal_mode(),
                }

            if verb == "GET" and path == "/routes":
                return int(HTTPStatus.OK), {
                    "service": "baijiu_cellar_acid",
                    "routes": list(API_ROUTES),
                }

            if verb == "GET" and path == "/api/v1/cellar/epochs":
                include_rb = query.get("include_rolled_back", ["true"])[0].lower() != "false"
                return int(HTTPStatus.OK), self.pipeline.list_epochs(include_rolled_back=include_rb)

            if verb == "POST" and path == "/api/v1/cellar/commit":
                payload = self._parse_json_body(body)
                batch_key = str(payload.get("batch_key", "")).strip()
                readings = payload.get("readings")
                if not batch_key or not isinstance(readings, list):
                    return int(HTTPStatus.BAD_REQUEST), {
                        "error": "batch_key (str) and readings (list) are required",
                    }
                result = self.pipeline.commit_cellar_batch(
                    batch_key=batch_key,
                    raw_readings=readings,
                    cutoff_day=int(payload.get("cutoff_day", 35)),
                    micro_batch_size=int(payload.get("micro_batch_size", 8)),
                    expected_epoch_id=payload.get("expected_epoch_id"),
                    policy_revision=payload.get("policy_revision"),
                )
                return int(HTTPStatus.OK), result

            if verb == "POST" and path == "/api/v1/cellar/rollback":
                payload = self._parse_json_body(body)
                if "target_epoch_id" not in payload:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "target_epoch_id is required"}
                result = self.pipeline.rollback_epoch(int(payload["target_epoch_id"]))
                return int(HTTPStatus.OK), result

            if verb == "POST" and path == "/api/v1/cellar/retract":
                payload = self._parse_json_body(body)
                required = ("cellar_row_id", "pit_code", "ferment_day", "sample_seq", "retract_batch_key")
                missing = [k for k in required if k not in payload]
                if missing:
                    return int(HTTPStatus.BAD_REQUEST), {
                        "error": f"Missing fields: {', '.join(missing)}",
                    }
                result = self.pipeline.retract_pit(
                    cellar_row_id=str(payload["cellar_row_id"]),
                    pit_code=str(payload["pit_code"]),
                    ferment_day=int(payload["ferment_day"]),
                    sample_seq=int(payload["sample_seq"]),
                    retract_batch_key=str(payload["retract_batch_key"]),
                )
                return int(HTTPStatus.OK), result

            return int(HTTPStatus.NOT_FOUND), {
                "error": f"Route not found: {verb} {path}",
            }
        except EpochConflictError as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc)}
        except KeyError as exc:
            return int(HTTPStatus.NOT_FOUND), {"error": str(exc)}
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}


def build_http_server(
    host: str = "0.0.0.0",
    port: int = 8080,
    pipeline: CellarFermentPipeline | None = None,
) -> ThreadingHTTPServer:
    active_pipeline = pipeline or CellarFermentPipeline(":memory:")
    router = CellarRequestRouter(active_pipeline)

    class CellarHTTPHandler(BaseHTTPRequestHandler):
        def _write_json(self, status_code: int, payload: Dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status_code, payload = router.dispatch("GET", self.path, b"")
            self._write_json(status_code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            status_code, payload = router.dispatch("POST", self.path, body)
            self._write_json(status_code, payload)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer((host, port), CellarHTTPHandler)
    return server
