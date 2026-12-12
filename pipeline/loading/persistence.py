"""Supabase RPC persistence stage for one atomic loading transaction."""
from __future__ import annotations

import uuid
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from .contract import DATA_TARGET_COLUMNS, MIGRATION_PATHS, LoadError
from .supabase_client import SupabaseApiClient, SupabaseApiError


def _json_value(value: Any) -> Any:
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    return value


def _policy_value(policy: Any, name: str) -> Any:
    if isinstance(policy, dict):
        return policy.get(name)
    return getattr(policy, name, None)


def migrate_database(*_args: Any, **_kwargs: Any) -> None:
    """Print SQL migration files; never apply DDL from the Loading runtime."""
    if not MIGRATION_PATHS:
        raise LoadError("No versioned loading migrations are available")
    for path in MIGRATION_PATHS:
        try:
            sql = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise LoadError(f"Cannot read migration {path.name}") from exc
        print(f"-- ===== {path.name} =====")
        print(sql.rstrip())
        print()


def build_rpc_payload(context: dict[str, Any], record: dict[str, Any], policy: Any,
                      schema_contract: dict[str, Any]) -> dict[str, Any]:
    """Build one complete JSON request from locally validated, typed rows."""
    datasets: dict[str, list[dict[str, Any]]] = {}
    for table, columns in DATA_TARGET_COLUMNS.items():
        prepared_rows = context["prepared_rows"].get(table)
        if prepared_rows is None:
            raise LoadError(f"{table}: typed validation rows are unavailable")
        datasets[table] = [
            {column: _json_value(value) for column, value in zip(columns, values, strict=True)}
            for values in prepared_rows
        ]
    metadata = context["metadata"]
    profit = context["summaries"]["estimated_profit"][0]
    required = {
        "load_run_id": record.get("load_run_id"),
        "pipeline_run_id": context.get("pipeline_run_id"),
        "transformation_run_id": context.get("transformation_run_id"),
    }
    if any(not isinstance(value, str) or not value.strip() for value in required.values()):
        raise LoadError("Loading receipt identifiers are missing")
    return _json_value({
        **required,
        "started_at": record.get("started_at"),
        "window_start": record.get("window_start"),
        "window_end": record.get("window_end"),
        "load_type": "RUN_SCOPED_REPLACEMENT",
        "financial_approval_status": profit.get("approval_status", "UNKNOWN"),
        "publication_status": record.get("publication_status", "HOLD"),
        "batch_ids": record.get("batch_ids", []),
        "records_received": record.get("records_received", {}),
        "load_code_version": record.get("load_code_version", "unknown"),
        "operational_policy_status": record.get("operational_policy_status", "NOT_CONFIGURED"),
        "policy": {
            "storage_reserve_bytes": _policy_value(policy, "storage_threshold_bytes")
                if not isinstance(policy, dict) else _policy_value(policy, "storage_reserve_bytes"),
            "storage_available_bytes": _policy_value(policy, "storage_available_bytes"),
            "estimated_required_bytes": _policy_value(policy, "estimated_required_bytes"),
            "max_duration_seconds": _policy_value(policy, "max_duration_seconds"),
        },
        "schema_contract": schema_contract,
        "datasets": datasets,
        "metadata": {
            "handover_decision": metadata.get("handover_decision"),
            "transformation_status": metadata.get("transformation_status"),
            "financial_approval_status": metadata.get("financial_approval_status"),
            "quarantined_rows": metadata.get("quarantined_rows"),
        },
    })


def persist_bundle(client: Any, context: dict[str, Any], record: dict[str, Any],
                   policy: Any, schema_contract: dict[str, Any]) -> dict[str, Any]:
    """Submit all ten datasets in one database-side transaction RPC."""
    payload = build_rpc_payload(context, record, policy, schema_contract)
    try:
        result = client.rpc("pipeline_load_bundle", {"p_bundle": payload})
    except SupabaseApiError as exc:
        if exc.ambiguous:
            try:
                status = client.rpc("pipeline_load_status", {"p_load_run_id": payload["load_run_id"]},
                                    read_only=True, max_retries=1)
            except SupabaseApiError:
                status = None
            if isinstance(status, dict) and status.get("load_run_id") == payload["load_run_id"]:
                if status.get("status") in {"SUCCESS", "FAILED"}:
                    result = status
                else:
                    raise LoadError("Supabase RPC outcome is unknown; use --status with this load_run_id before retrying") from exc
            else:
                raise LoadError("Supabase RPC outcome is unknown; use --status with this load_run_id before retrying") from exc
        else:
            raise LoadError(str(exc), code=exc.code, retryable=exc.retryable) from exc
    if not isinstance(result, dict):
        raise LoadError("Supabase loading RPC returned an invalid receipt")
    for field in ("load_run_id", "pipeline_run_id", "transformation_run_id"):
        if result.get(field) != payload[field]:
            raise LoadError(f"Supabase loading RPC receipt has a mismatched {field}")
    if result.get("status") != "SUCCESS":
        raise LoadError(
            str(result.get("error_message") or "Supabase loading transaction failed"),
            code=str(result.get("error_code") or "RPC_LOAD_FAILED"),
            retryable=bool(result.get("retryable", False)),
            remote_record=result,
        )
    expected = payload["records_received"]
    if result.get("records_received") != expected or result.get("records_inserted") != expected:
        raise LoadError("Supabase loading receipt failed record-count reconciliation")
    if result.get("pre_load_result") != "PASS" or result.get("post_load_result") != "PASS":
        raise LoadError("Supabase loading receipt did not pass pre-load and post-load validation")
    return result


__all__ = ["build_rpc_payload", "migrate_database", "persist_bundle"]
