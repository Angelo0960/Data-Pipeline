"""Supabase RPC persistence stage for one atomic loading transaction."""
from __future__ import annotations

import uuid
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from .contract import DATASET_IDENTITY_COLUMNS, DATA_TARGET_COLUMNS, MIGRATION_PATHS, LoadError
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
        "load_type": "RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT",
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


def _validate_record_classification(payload: dict[str, Any], result: dict[str, Any]) -> None:
    """Validate the database receipt's existing/new partition against target keys."""
    datasets = payload.get("datasets")
    classification = result.get("record_classification")
    tables = set(DATA_TARGET_COLUMNS)
    if not isinstance(datasets, dict) or set(datasets) != tables:
        raise LoadError("Supabase receipt identity classification has an invalid dataset set")
    if not isinstance(classification, dict) or set(classification) != tables:
        raise LoadError("Supabase receipt identity classification is missing target datasets")

    count_maps = {
        "records_inserted": result.get("records_inserted"),
        "records_updated": result.get("records_updated"),
        "records_rejected": result.get("records_rejected"),
    }
    if any(not isinstance(counts, dict) or set(counts) != tables for counts in count_maps.values()):
        raise LoadError("Supabase loading receipt failed record-count reconciliation")
    inserted_counts = count_maps["records_inserted"]
    updated_counts = count_maps["records_updated"]
    rejected_counts = count_maps["records_rejected"]
    if (not isinstance(inserted_counts, dict) or not isinstance(updated_counts, dict)
            or not isinstance(rejected_counts, dict)):
        raise LoadError("Supabase loading receipt failed record-count reconciliation")

    run_id = payload.get("pipeline_run_id")
    for table, key_columns in DATASET_IDENTITY_COLUMNS.items():
        rows = datasets[table]
        groups = classification[table]
        if (not isinstance(rows, list) or not isinstance(groups, dict)
                or set(groups) != {"existing", "new"}):
            raise LoadError(f"Supabase receipt identity classification is invalid for {table}")

        def key_for(identity: Any, *, exact: bool = True) -> tuple[Any, ...]:
            if (not isinstance(identity, dict)
                    or (exact and set(identity) != set(key_columns))
                    or (not exact and not set(key_columns).issubset(identity))
                    or any(identity.get(column) is None for column in key_columns)
                    or identity.get("pipeline_run_id") != run_id):
                raise LoadError(f"Supabase receipt identity classification is invalid for {table}")
            values = tuple(identity[column] for column in key_columns)
            try:
                hash(values)
            except TypeError as exc:
                raise LoadError(f"Supabase receipt identity classification is invalid for {table}") from exc
            return values

        try:
            input_keys = [key_for(row, exact=False) for row in rows]
        except LoadError:
            raise
        if len(input_keys) != len(set(input_keys)):
            raise LoadError(f"Supabase receipt identity classification found duplicate input keys for {table}")

        group_keys: dict[str, set[tuple[Any, ...]]] = {}
        for category in ("existing", "new"):
            identities = groups[category]
            if not isinstance(identities, list):
                raise LoadError(f"Supabase receipt identity classification is invalid for {table}")
            try:
                keys = [key_for(identity) for identity in identities]
            except LoadError:
                raise
            if len(keys) != len(set(keys)):
                raise LoadError(f"Supabase receipt identity classification repeats keys for {table}")
            group_keys[category] = set(keys)

        existing = group_keys["existing"]
        new = group_keys["new"]
        if existing & new or existing | new != set(input_keys):
            raise LoadError(f"Supabase receipt identity classification does not match input for {table}")
        inserted = inserted_counts[table]
        updated = updated_counts[table]
        rejected = rejected_counts[table]
        if (any(not isinstance(value, int) or isinstance(value, bool) for value in (inserted, updated, rejected))
                or inserted != len(new) or updated != len(existing) or rejected != 0
                or inserted + updated + rejected != len(rows)):
            raise LoadError("Supabase loading receipt failed record-count reconciliation")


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
    if result.get("records_received") != expected:
        raise LoadError("Supabase loading receipt failed record-count reconciliation")
    if result.get("pre_load_result") != "PASS" or result.get("post_load_result") != "PASS":
        raise LoadError("Supabase loading receipt did not pass pre-load and post-load validation")
    _validate_record_classification(payload, result)
    return result


__all__ = ["build_rpc_payload", "migrate_database", "persist_bundle"]
