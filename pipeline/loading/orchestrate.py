"""Orchestrate an approved Loading run through Supabase REST and one RPC."""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from time import perf_counter, sleep
from typing import Any

from .audit import _counts, write_local_audit
from .contract import LoadError, MIGRATION_PATHS, _window_value, safe_error
from .mapping import _prepare_rows
from .persistence import migrate_database, persist_bundle
from .preflight import _operational_policy, preflight_target, schema_contract
from .supabase_client import SupabaseApiClient, SupabaseApiError
from .validation import inspect_approved_bundle


def _load_record(bundle_dir: Path, *, client: Any = None) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    started_clock = perf_counter()
    load_id = f"LOAD_{started_at.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    audit_dir = Path(os.getenv("PIPELINE_LOAD_LOG_DIR", "data/logs/load/audit"))
    context: dict[str, Any] = {"pipeline_run_id": "unknown", "transformation_run_id": "unknown", "tables": {}, "summaries": {}, "metadata": {}}
    counts: dict[str, int] = {}
    zeros: dict[str, int] = {}
    record: dict[str, Any] = {
        "load_run_id": load_id, "pipeline_run_id": "unknown", "transformation_run_id": "unknown",
        "status": "FAILED", "load_status": "FAILED", "started_at": started_at.isoformat(),
        "ended_at": "", "row_counts": {}, "error_message": "", "window_start": None,
        "window_end": None, "load_type": "RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT", "financial_approval_status": "UNKNOWN",
        "publication_status": "HOLD", "batch_ids": [], "records_received": {}, "records_inserted": {},
        "records_updated": {}, "records_rejected": {}, "record_classification": {}, "pre_load_result": "NOT_RUN",
        "post_load_result": "NOT_RUN", "error_code": None, "duration_seconds": Decimal("0.000"),
        "load_code_version": os.getenv("PIPELINE_LOAD_CODE_VERSION", "unknown"),
        "operational_policy_status": "NOT_CONFIGURED", "bundle_dir": str(bundle_dir),
    }
    try:
        context = inspect_approved_bundle(bundle_dir)
        context["prepared_rows"] = _prepare_rows(context)
        counts = _counts(context)
        zeros = {table: 0 for table in counts}
        profit = context["summaries"]["estimated_profit"][0]
        record.update({
            "pipeline_run_id": context["pipeline_run_id"],
            "transformation_run_id": context["transformation_run_id"],
            "row_counts": counts, "records_received": counts,
            "records_rejected": dict(counts),
            "batch_ids": sorted({row["id"].strip() for row in context["tables"]["pig_batches"]}),
            "financial_approval_status": profit["approval_status"],
            "publication_status": "APPROVED" if profit["approval_status"] == "APPROVED" else "HOLD",
            "window_start": _window_value(profit.get("window_start", ""), "estimated_profit.window_start"),
            "window_end": _window_value(profit.get("window_end", ""), "estimated_profit.window_end"),
        })
        policy, policy_status, capacity = _operational_policy()
        record["operational_policy_status"] = policy_status
        api = client or SupabaseApiClient.from_env()
        contract = schema_contract()
        preflight = preflight_target(api, contract)
        record["pre_load_result"] = "PASS"
        policy_payload = {
            "storage_reserve_bytes": policy.storage_threshold_bytes,
            "storage_available_bytes": capacity["storage_available_bytes"],
            "estimated_required_bytes": capacity["estimated_required_bytes"],
            "max_duration_seconds": str(policy.max_duration_seconds) if policy.max_duration_seconds is not None else None,
        }
        receipt = persist_bundle(api, context, record, policy_payload, contract)
        record.update(receipt)
        record.update({"status": "SUCCESS", "load_status": "SUCCESS", "error_message": "", "error_code": None})
        try:
            write_local_audit(audit_dir / f"{load_id}.json", record)
        except OSError:
            print("Warning: Supabase load succeeded, but the local audit file could not be written.", file=sys.stderr)
        return record
    except Exception as exc:
        remote_record = getattr(exc, "remote_record", None)
        if isinstance(remote_record, dict):
            record.update(remote_record)
        elapsed = Decimal(str(perf_counter() - started_clock)).quantize(Decimal("0.001"))
        record.update({
            "status": "FAILED", "load_status": "FAILED", "ended_at": datetime.now(timezone.utc).isoformat(),
            "error_message": safe_error(exc),
            "error_code": getattr(exc, "error_code", None) or ("LOAD_VALIDATION" if isinstance(exc, LoadError) else "LOAD_FAILURE"),
            "pre_load_result": "FAIL" if record["pre_load_result"] == "NOT_RUN" else record["pre_load_result"],
            "post_load_result": "FAIL" if record["post_load_result"] != "PASS" else "PASS",
            "records_inserted": dict(zeros), "records_updated": dict(zeros),
            "records_rejected": dict(counts), "duration_seconds": elapsed,
        })
        try:
            write_local_audit(audit_dir / f"{load_id}.json", record)
        except OSError:
            print("Warning: local load audit could not be written.", file=sys.stderr)
        if isinstance(exc, LoadError):
            raise
        if isinstance(exc, SupabaseApiError):
            raise LoadError(str(exc), code=exc.code, retryable=exc.retryable) from exc
        raise LoadError(f"Loading failed: {safe_error(exc)}") from exc


def load_approved_bundle(bundle_dir: Path, *, database_url: str | None = None,
                         client: Any = None) -> dict[str, Any]:
    """Load one approved run; database_url remains a rejected legacy argument."""
    if database_url:
        raise LoadError("Direct PostgreSQL database URLs are no longer supported", code="LEGACY_DATABASE_URL")
    return _load_record(bundle_dir, client=client)


def main() -> int:
    from ..extraction.extraction import load_dotenv_file
    load_dotenv_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle_dir", nargs="?", type=Path, help="Validated transformation run folder")
    parser.add_argument("--migrate-only", action="store_true", help="Print migration files; install SQL manually in Supabase SQL Editor")
    parser.add_argument("--check-api", action="store_true", help="Verify Supabase API, RPC installation, schema and permissions")
    parser.add_argument("--status", metavar="LOAD_RUN_ID", help="Read the remote status after an ambiguous API outcome")
    parser.add_argument("--max-attempts", type=int, default=3, help="Maximum attempts for explicitly retryable failures (default: 3)")
    parser.add_argument("--retry-interval-seconds", type=float, default=300, help="Wait between safe retries (default: 300 seconds)")
    args = parser.parse_args()
    try:
        if args.migrate_only:
            migrate_database()
            return 0
        if args.check_api:
            result = preflight_target(SupabaseApiClient.from_env(), schema_contract())
            print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
            return 0
        if args.status:
            result = SupabaseApiClient.from_env().rpc("pipeline_load_status", {"p_load_run_id": args.status}, read_only=True)
            if not isinstance(result, dict):
                raise LoadError("Status RPC returned an invalid response")
            print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
            return 0 if result.get("status") in {"SUCCESS", "FAILED"} else 2
        if args.bundle_dir is None:
            parser.error("bundle_dir is required unless --migrate-only, --check-api, or --status is used")
        if args.max_attempts < 1 or not math.isfinite(args.retry_interval_seconds) or args.retry_interval_seconds < 0:
            parser.error("retry attempts must be positive and retry interval must be finite and non-negative")
        for attempt in range(1, args.max_attempts + 1):
            try:
                result = load_approved_bundle(args.bundle_dir)
                print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
                return 0
            except LoadError as exc:
                if attempt >= args.max_attempts or not exc.retryable:
                    raise
                print(f"Confirmed rolled-back transient failure; retrying attempt {attempt + 1}/{args.max_attempts} after {args.retry_interval_seconds:g} seconds.", file=sys.stderr)
                sleep(args.retry_interval_seconds)
        return 1
    except LoadError as exc:
        print(f"Load failed: {safe_error(exc)}", file=sys.stderr)
        return 1


__all__ = ["_load_record", "load_approved_bundle", "main"]

if __name__ == "__main__":
    raise SystemExit(main())
