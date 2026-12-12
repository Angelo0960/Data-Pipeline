"""Serve the local React dashboard and read-only loading audit API."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .contract import LoadError, safe_error
from .dashboard_data import fetch_dashboard_table_page, fetch_loading_dashboard_data

PROJECT_ROOT = Path(__file__).resolve().parents[2]
STATIC_ROOT = PROJECT_ROOT / "loading-dashboard" / "dist"
AUDIT_FIELDS = (
    "load_run_id", "pipeline_run_id", "transformation_run_id", "status", "load_status",
    "started_at", "ended_at", "row_counts", "error_message", "window_start", "window_end",
    "financial_approval_status", "publication_status", "batch_ids", "records_received",
    "records_inserted", "records_updated", "records_rejected", "pre_load_result",
    "post_load_result", "error_code", "duration_seconds", "operational_policy_status",
)


def read_load_runs(audit_dir: Path, limit: int = 100) -> dict[str, Any]:
    """Read recent local audit records without exposing bundle paths or secrets."""
    safe_limit = max(1, min(int(limit), 200))
    if not audit_dir.exists():
        return {"runs": [], "count": 0, "warnings": 0}
    if not audit_dir.is_dir():
        return {"runs": [], "count": 0, "warnings": 1}

    files = sorted(
        (path for path in audit_dir.glob("*.json") if path.is_file() and not path.is_symlink()),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )[:safe_limit]
    runs: list[dict[str, Any]] = []
    warnings = 0
    for path in files:
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            warnings += 1
            continue
        if not isinstance(record, dict):
            warnings += 1
            continue
        item = {key: record.get(key) for key in AUDIT_FIELDS if key in record}
        item.setdefault("load_run_id", path.stem)
        runs.append(item)

    runs.sort(key=lambda row: str(row.get("started_at") or ""), reverse=True)
    return {"runs": runs, "count": len(runs), "warnings": warnings}


def make_handler(audit_dir: Path, static_root: Path = STATIC_ROOT):
    class DashboardHandler(SimpleHTTPRequestHandler):
        server_version = "LoadingDashboard/1.0"

        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(static_root), **kwargs)

        def end_headers(self) -> None:
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            super().end_headers()

        def do_GET(self) -> None:
            path = urlsplit(self.path).path
            if path == "/api/health":
                self._send_json({"status": "ok"})
                return
            if path == "/api/loading/runs":
                self._send_json(read_load_runs(audit_dir))
                return
            if path == "/api/loading/data":
                self._send_json(fetch_loading_dashboard_data())
                return
            if path == "/api/loading/table":
                query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
                try:
                    page = int(query.get("page", ["1"])[0])
                    page_size = int(query.get("page_size", ["25"])[0])
                    result = fetch_dashboard_table_page(
                        query.get("table", [""])[0], page=page, page_size=page_size,
                    )
                except (ValueError, LoadError) as exc:
                    code = getattr(exc, "error_code", "")
                    status = 400 if code.startswith("DASHBOARD_") else 503
                    self._send_json({
                        "status": "error", "error_code": code or "DASHBOARD_QUERY_INVALID",
                        "message": safe_error(exc),
                    }, status=status)
                    return
                self._send_json(result)
                return
            super().do_GET()

        def _send_json(self, value: dict[str, Any], *, status: int = 200) -> None:
            body = json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            # Keep the local server log concise; audit details stay in the JSON API.
            super().log_message(format, *args)

    return DashboardHandler


def create_server(port: int = 8765, audit_dir: Path | None = None) -> ThreadingHTTPServer:
    host = "127.0.0.1"
    if not ipaddress.ip_address(host).is_loopback:
        raise RuntimeError("The loading dashboard must bind to localhost only")
    configured_dir = audit_dir or Path(os.getenv("PIPELINE_LOAD_LOG_DIR", "data/logs/load/audit"))
    if not configured_dir.is_absolute():
        configured_dir = Path.cwd() / configured_dir
    handler = make_handler(configured_dir.resolve())
    return ThreadingHTTPServer((host, port), handler)


def main() -> int:
    from ..extraction.extraction import load_dotenv_file
    load_dotenv_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765, help="Local dashboard port (default: 8765)")
    parser.add_argument("--audit-dir", type=Path, help="Override PIPELINE_LOAD_LOG_DIR for this dashboard")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    server = create_server(args.port, args.audit_dir)
    print(f"Loading dashboard listening at http://127.0.0.1:{server.server_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
