"""API-backed schema preflight and operator-supplied loading policy."""
from __future__ import annotations

import os
from typing import Any

from .contract import (
    EXPECTED_CONSTRAINTS, EXPECTED_INDEXES, REQUIRED_NOT_NULL, TARGET_COLUMNS,
    TARGET_SCHEMA, TARGET_TABLES, LoadError, LoadPolicy, _BOOLEAN_FIELDS,
    _DATE_FIELDS, _INTEGER_FIELDS, _JSON_FIELDS, _NUMERIC_PRECISION,
    _UUID_FIELDS, check_storage_capacity, load_policy, safe_error,
)
from .supabase_client import SupabaseApiError


def _expected_column_type(table: str, column: str) -> tuple[str, int | None, int | None]:
    if column in _JSON_FIELDS:
        return ("jsonb", None, None)
    if column in _UUID_FIELDS:
        return ("uuid", None, None)
    if (table, column) in _NUMERIC_PRECISION:
        precision, scale = _NUMERIC_PRECISION[(table, column)]
        return ("numeric", precision, scale)
    if column in _DATE_FIELDS:
        return ("date", None, None)
    if column == "feeding_time":
        return ("time without time zone", None, None)
    if column in _INTEGER_FIELDS:
        return ("integer", 32, 0)
    if column in _BOOLEAN_FIELDS:
        return ("boolean", None, None)
    if column in {"started_at", "ended_at", "created_at", "checked_at", "expires_at"}:
        return ("timestamp with time zone", None, None)
    if column in {"window_start", "window_end"} and table not in {
        "feed_summary", "expense_summary", "farm_expense_summary"
    }:
        return ("timestamp with time zone", None, None)
    return ("text", None, None)


def schema_contract() -> dict[str, Any]:
    """Describe the exact existing target schema contract for DB-side checking."""
    columns = []
    for table, names in TARGET_COLUMNS.items():
        for name in sorted(names):
            data_type, precision, scale = _expected_column_type(table, name)
            columns.append({
                "table_name": table,
                "column_name": name,
                "data_type": data_type,
                "numeric_precision": precision,
                "numeric_scale": scale,
                "is_nullable": "NO" if name in REQUIRED_NOT_NULL[table] else "YES",
            })
    return {
        "schema_name": TARGET_SCHEMA,
        "tables": sorted(TARGET_TABLES),
        "columns": columns,
        "constraints": [
            {"table_name": table, "constraint_name": name}
            for table, names in EXPECTED_CONSTRAINTS.items()
            for name in sorted(names)
        ],
        "indexes": sorted(EXPECTED_INDEXES),
    }


def preflight_target(client: Any, contract: dict[str, Any] | None = None) -> dict[str, Any]:
    """Run schema, type, constraints, indexes and privilege checks in PostgreSQL."""
    try:
        result = client.rpc("pipeline_load_preflight", {"p_contract": contract or schema_contract()}, read_only=True)
    except SupabaseApiError as exc:
        raise LoadError(str(exc), code=exc.code, retryable=exc.retryable) from exc
    if not isinstance(result, dict) or result.get("status") != "PASS":
        detail = result.get("error_message") if isinstance(result, dict) else None
        raise LoadError(str(detail or "Destination schema preflight failed"), code="PREFLIGHT_FAILED")
    return result


def _operational_policy() -> tuple[LoadPolicy, str, dict[str, int | None]]:
    try:
        policy = load_policy()
    except ValueError as exc:
        raise LoadError(safe_error(exc), code="OPERATIONAL_POLICY") from exc
    available_text = os.getenv("PIPELINE_LOAD_STORAGE_AVAILABLE_BYTES", "").strip()
    required_text = os.getenv("PIPELINE_LOAD_ESTIMATED_REQUIRED_BYTES", "").strip()
    strict_setting = os.getenv("PIPELINE_LOAD_REQUIRE_OPERATIONAL_POLICY", "true").strip().lower()
    strict = strict_setting not in {"0", "false", "no"}
    capacity_configured = bool(available_text and required_text and policy.storage_threshold_bytes is not None)
    status = "CONFIGURED" if policy.max_duration_seconds is not None and capacity_configured else "PARTIALLY_CONFIGURED" if policy.max_duration_seconds is not None or capacity_configured else "NOT_CONFIGURED"
    capacity: dict[str, int | None] = {
        "storage_available_bytes": None,
        "estimated_required_bytes": None,
    }
    if capacity_configured:
        try:
            available, required = int(available_text), int(required_text)
            check_storage_capacity(available_bytes=available, estimated_required_bytes=required,
                                  reserve_bytes=policy.storage_threshold_bytes or 0)
            capacity.update({"storage_available_bytes": available, "estimated_required_bytes": required})
        except (ValueError, TypeError) as exc:
            raise LoadError(safe_error(exc), code="STORAGE_CAPACITY") from exc
    elif strict:
        raise LoadError("Operational policy is required but storage capacity inputs are not configured", code="STORAGE_CAPACITY")
    if strict and policy.max_duration_seconds is None:
        raise LoadError("Operational policy is required but PIPELINE_LOAD_MAX_DURATION_SECONDS is not configured", code="LOAD_DURATION_POLICY")
    return policy, status, capacity


__all__ = ["_expected_column_type", "_operational_policy", "preflight_target", "schema_contract"]
