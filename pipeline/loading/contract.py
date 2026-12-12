"""Shared contracts and primitives for loading stages."""
from __future__ import annotations
import argparse
import csv
import json
import math
import os
import re
import sys
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from time import perf_counter, sleep
from typing import Any
from ..transformation.business_rules import BATCH_REVENUE_COLUMNS, ESTIMATED_PROFIT_COLUMNS, SOURCE_EXPENSE_CURRENCY
from .policy import LoadPolicy, check_duration, check_storage_capacity, load_policy
PROJECT_ROOT = Path(__file__).resolve().parents[1]
MIGRATION_DIR = Path(__file__).resolve().parents[1] / "migrations"
MIGRATION_PATH = MIGRATION_DIR / "001_pipeline_load.sql"
MIGRATION_PATHS = tuple(sorted(MIGRATION_DIR.glob("*.sql")))
REQUIRED_OUTPUTS = (
    "pig_batches_transformed.csv", "feed_records_transformed.csv",
    "vaccination_records_transformed.csv", "expenses_transformed.csv",
    "market_price_reports_transformed.csv", "feed_summary.csv", "expense_summary.csv",
    "farm_expense_summary.csv", "batch_revenue_summary.csv", "estimated_profit.csv",
)
DETAIL_COLUMNS: dict[str, tuple[str, ...]] = {
    "pig_batches": ("id", "batch_code", "pig_count", "breed", "start_weight", "current_weight", "date_acquired", "status", "created_at", "weight_change"),
    "feed_records": ("id", "batch_id", "feed_type", "quantity_kg", "feeding_date", "feeding_time", "notes", "created_at"),
    "vaccination_records": ("id", "batch_id", "vaccine_name", "vaccination_date", "next_due_date", "administered_by", "dosage", "notes", "status", "created_at"),
    "expenses": ("id", "batch_id", "expense_type", "amount", "expense_date", "description", "created_at"),
}
SUMMARY_FILES = {
    "feed_summary": "feed_summary.csv",
    "expense_summary": "expense_summary.csv",
    "farm_expense_summary": "farm_expense_summary.csv",
    "batch_revenue_summary": "batch_revenue_summary.csv",
    "estimated_profit": "estimated_profit.csv",
}
MARKET_PRICE_REQUIRED_COLUMNS = (
    "id", "location", "price_min", "price_max", "price_unit", "reported_date",
    "reported_location", "summary", "confidence", "sources", "checked_at",
    "expires_at", "status", "error_message", "created_at",
)
MARKET_PRICE_OPTIONAL_COLUMNS = (
    "price_classification", "classification_evidence", "classification_source",
    "price_eligibility_reason", "price_eligible", "price_cache_status", "price_age_days",
    "farm_location_match_status", "price_selected_for_estimate", "price_selection_reason",
)
TARGET_SCHEMA = "prepapig_etl"
DETAIL_TARGET_COLUMNS: dict[str, tuple[str, ...]] = {
    "pig_batches": (
        "pipeline_run_id", "transformation_run_id", "id", "batch_code", "pig_count",
        "breed", "start_weight", "current_weight", "date_acquired", "status",
        "created_at", "weight_change", "source_record",
    ),
    "feed_records": (
        "pipeline_run_id", "transformation_run_id", "id", "batch_id", "feed_type",
        "quantity_kg", "feeding_date", "feeding_time", "notes", "created_at", "source_record",
    ),
    "vaccination_records": (
        "pipeline_run_id", "transformation_run_id", "id", "batch_id", "vaccine_name",
        "vaccination_date", "next_due_date", "administered_by", "dosage", "notes",
        "status", "created_at", "source_record",
    ),
    "expenses": (
        "pipeline_run_id", "transformation_run_id", "id", "batch_id", "expense_type",
        "amount", "expense_date", "description", "created_at", "source_record",
    ),
}
SUMMARY_TARGET_COLUMNS: dict[str, tuple[str, ...]] = {
    "feed_summary": (
        "pipeline_run_id", "transformation_run_id", "batch_id", "total_feed_kg",
        "window_start", "window_end", "source_record",
    ),
    "expense_summary": (
        "pipeline_run_id", "transformation_run_id", "batch_id", "total_expense",
        "window_start", "window_end", "source_record",
    ),
    "farm_expense_summary": (
        "pipeline_run_id", "transformation_run_id", "expense_type", "record_count",
        "total_expense", "window_start", "window_end", "source_record",
    ),
}
MARKET_PRICE_TARGET_COLUMNS = (
    "pipeline_run_id", "transformation_run_id", "id", "location", "price_min", "price_max",
    "price_unit", "reported_date", "reported_location", "summary", "confidence", "sources",
    "checked_at", "expires_at", "status", "error_message", "created_at", "price_classification",
    "classification_evidence", "classification_source", "price_eligibility_reason", "price_eligible",
    "price_cache_status", "price_age_days", "farm_location_match_status", "price_selected_for_estimate",
    "price_selection_reason", "source_record",
)
BATCH_REVENUE_TARGET_COLUMNS = (
    "pipeline_run_id", "transformation_run_id",
    *(column for column in BATCH_REVENUE_COLUMNS if column != "pipeline_run_id"),
    "source_record",
)
ESTIMATED_PROFIT_TARGET_COLUMNS = (
    "pipeline_run_id", "transformation_run_id",
    *(column for column in ESTIMATED_PROFIT_COLUMNS if column != "pipeline_run_id"),
    "source_record",
)
LOAD_RUN_COLUMNS = frozenset((
    "load_run_id", "pipeline_run_id", "transformation_run_id", "status",
    "started_at", "ended_at", "row_counts", "error_message", "window_start", "window_end",
    "load_type", "financial_approval_status", "publication_status", "batch_ids", "records_received", "records_inserted",
    "records_updated", "records_rejected", "record_classification", "pre_load_result", "post_load_result", "error_code",
    "duration_seconds", "load_code_version", "operational_policy_status",
))
LOAD_RUN_COLUMN_ORDER = tuple(sorted(LOAD_RUN_COLUMNS))
TARGET_COLUMNS: dict[str, frozenset[str]] = {
    **{table: frozenset(columns) for table, columns in DETAIL_TARGET_COLUMNS.items()},
    **{table: frozenset(columns) for table, columns in SUMMARY_TARGET_COLUMNS.items()},
    "market_price_reports": frozenset(MARKET_PRICE_TARGET_COLUMNS),
    "batch_revenue_summary": frozenset(BATCH_REVENUE_TARGET_COLUMNS),
    "estimated_profit": frozenset(ESTIMATED_PROFIT_TARGET_COLUMNS),
    "load_runs": LOAD_RUN_COLUMNS,
}
REQUIRED_NOT_NULL: dict[str, frozenset[str]] = {
    "pig_batches": frozenset({"pipeline_run_id", "transformation_run_id", "id", "batch_code", "pig_count", "created_at", "source_record"}),
    "feed_records": frozenset({"pipeline_run_id", "transformation_run_id", "id", "batch_id", "feed_type", "quantity_kg", "feeding_date", "created_at", "source_record"}),
    "vaccination_records": frozenset({"pipeline_run_id", "transformation_run_id", "id", "batch_id", "vaccine_name", "vaccination_date", "created_at", "source_record"}),
    "expenses": frozenset({"pipeline_run_id", "transformation_run_id", "id", "expense_type", "amount", "expense_date", "created_at", "source_record"}),
    "feed_summary": frozenset({"pipeline_run_id", "transformation_run_id", "batch_id", "total_feed_kg", "window_start", "window_end", "source_record"}),
    "expense_summary": frozenset({"pipeline_run_id", "transformation_run_id", "batch_id", "total_expense", "window_start", "window_end", "source_record"}),
    "farm_expense_summary": frozenset({"pipeline_run_id", "transformation_run_id", "expense_type", "record_count", "total_expense", "window_start", "window_end", "source_record"}),
    "market_price_reports": frozenset({"pipeline_run_id", "transformation_run_id", "id", "location", "price_unit", "summary", "status", "created_at", "source_record"}),
    "batch_revenue_summary": frozenset({"pipeline_run_id", "transformation_run_id", "batch_id", "batch_code", "batch_status", "active_pig_count", "weight_basis", "estimate_status", "source_record"}),
    "estimated_profit": frozenset({
        "pipeline_run_id", "transformation_run_id", "currency", "currency_evidence", "farm_location",
        "farm_location_source", "active_batch_count", "eligible_batch_count", "ineligible_batch_count",
        "total_recorded_expenses", "expense_record_count", "expense_scope", "expense_coverage_status",
        "financial_context_validation_status", "estimation_status", "approval_status", "quality_indicators", "source_record",
    }),
    "load_runs": frozenset({
        "load_run_id", "pipeline_run_id", "transformation_run_id", "status", "started_at", "row_counts",
        "error_message", "load_type", "financial_approval_status", "publication_status", "batch_ids",
        "records_received", "records_inserted", "records_updated", "records_rejected", "record_classification", "pre_load_result",
        "post_load_result", "load_code_version", "operational_policy_status",
    }),
}
TARGET_TABLES = tuple(TARGET_COLUMNS)
REPLACED_TABLES = (
    "batch_revenue_summary", "estimated_profit", "feed_records", "vaccination_records", "expenses",
    "feed_summary", "expense_summary", "farm_expense_summary", "market_price_reports", "pig_batches",
)
DATA_TARGET_COLUMNS: dict[str, tuple[str, ...]] = {
    **DETAIL_TARGET_COLUMNS,
    **SUMMARY_TARGET_COLUMNS,
    "market_price_reports": MARKET_PRICE_TARGET_COLUMNS,
    "batch_revenue_summary": BATCH_REVENUE_TARGET_COLUMNS,
    "estimated_profit": ESTIMATED_PROFIT_TARGET_COLUMNS,
}
DATASET_IDENTITY_COLUMNS: dict[str, tuple[str, ...]] = {
    "pig_batches": ("pipeline_run_id", "id"),
    "feed_records": ("pipeline_run_id", "id"),
    "vaccination_records": ("pipeline_run_id", "id"),
    "expenses": ("pipeline_run_id", "id"),
    "market_price_reports": ("pipeline_run_id", "id"),
    "feed_summary": ("pipeline_run_id", "batch_id", "window_start", "window_end"),
    "expense_summary": ("pipeline_run_id", "batch_id", "window_start", "window_end"),
    "farm_expense_summary": ("pipeline_run_id", "expense_type", "window_start", "window_end"),
    "batch_revenue_summary": ("pipeline_run_id", "batch_id"),
    "estimated_profit": ("pipeline_run_id",),
}
INSERT_ORDER = (
    "pig_batches", "market_price_reports", "feed_records", "vaccination_records", "expenses",
    "feed_summary", "expense_summary", "farm_expense_summary", "batch_revenue_summary", "estimated_profit",
)
EXPECTED_CONSTRAINTS: dict[str, frozenset[str]] = {
    "pig_batches": frozenset({"pig_batches_run_id_pk", "pig_batches_run_code_uq", "pig_batches_pig_count_nonnegative_ck", "pig_batches_weight_nonnegative_ck"}),
    "feed_records": frozenset({"feed_records_run_id_pk", "feed_records_run_batch_fk", "feed_records_quantity_nonnegative_ck"}),
    "vaccination_records": frozenset({"vaccination_records_run_id_pk", "vaccination_records_run_batch_fk"}),
    "expenses": frozenset({"expenses_run_id_pk", "expenses_run_batch_fk", "expenses_amount_nonnegative_ck"}),
    "feed_summary": frozenset({"feed_summary_run_key_uq", "feed_summary_run_batch_fk", "feed_summary_total_nonnegative_ck"}),
    "expense_summary": frozenset({"expense_summary_run_key_uq", "expense_summary_run_batch_fk", "expense_summary_total_nonnegative_ck"}),
    "farm_expense_summary": frozenset({"farm_expense_summary_run_key_uq", "farm_expense_summary_total_nonnegative_ck"}),
    "load_runs": frozenset({"load_runs_pkey", "load_runs_financial_approval_ck", "load_runs_publication_status_ck", "load_runs_pre_load_result_ck", "load_runs_post_load_result_ck", "load_runs_duration_nonnegative_ck"}),
    "market_price_reports": frozenset({"market_price_reports_run_id_pk", "market_price_reports_price_bounds_ck"}),
    "batch_revenue_summary": frozenset({"batch_revenue_summary_run_batch_pk", "batch_revenue_summary_run_batch_fk", "batch_revenue_summary_run_market_fk", "batch_revenue_summary_count_ck", "batch_revenue_summary_revenue_ck"}),
    "estimated_profit": frozenset({"estimated_profit_pkey", "estimated_profit_run_market_fk", "estimated_profit_counts_ck", "estimated_profit_approval_status_check"}),
}
EXPECTED_INDEXES = frozenset({
    "pig_batches_run_idx", "feed_records_run_batch_idx", "vaccination_records_run_batch_idx",
    "expenses_run_batch_idx", "load_runs_pipeline_run_idx", "market_price_reports_run_idx",
    "batch_revenue_summary_run_idx",
})
_UUID_FIELDS = frozenset({"id", "batch_id", "market_price_report_id"})
_JSON_FIELDS = frozenset({"source_record", "row_counts", "batch_ids", "records_received", "records_inserted", "records_updated", "records_rejected", "record_classification"})
_DATE_FIELDS = frozenset({
    "date_acquired", "feeding_date", "vaccination_date", "next_due_date", "expense_date",
    "reported_date", "market_price_report_date", "expense_observed_start_date",
    "expense_observed_end_date", "reporting_period_start", "reporting_period_end",
})
_INTEGER_FIELDS = frozenset({
    "pig_count", "record_count", "active_pig_count", "active_batch_count", "eligible_batch_count", "ineligible_batch_count",
    "expense_record_count", "price_age_days", "market_price_age_days",
})
_BOOLEAN_FIELDS = frozenset({"price_eligible", "price_selected_for_estimate"})
_NUMERIC_PRECISION: dict[tuple[str, str], tuple[int, int]] = {
    ("pig_batches", "start_weight"): (12, 2), ("pig_batches", "current_weight"): (12, 2),
    ("pig_batches", "weight_change"): (12, 2), ("feed_records", "quantity_kg"): (12, 2),
    ("expenses", "amount"): (12, 2), ("feed_summary", "total_feed_kg"): (14, 2),
    ("expense_summary", "total_expense"): (14, 2), ("farm_expense_summary", "total_expense"): (14, 2),
    ("market_price_reports", "price_min"): (12, 2), ("market_price_reports", "price_max"): (12, 2),
    ("batch_revenue_summary", "recorded_current_weight_kg"): (14, 2),
    ("batch_revenue_summary", "total_batch_weight_kg"): (14, 2),
    ("batch_revenue_summary", "market_price_min_per_kg"): (12, 2),
    ("batch_revenue_summary", "market_price_max_per_kg"): (12, 2),
    ("batch_revenue_summary", "estimated_revenue_min"): (16, 2),
    ("batch_revenue_summary", "estimated_revenue_max"): (16, 2),
    ("estimated_profit", "total_estimated_revenue_min"): (16, 2),
    ("estimated_profit", "total_estimated_revenue_max"): (16, 2),
    ("estimated_profit", "total_recorded_expenses"): (16, 2),
    ("estimated_profit", "estimated_profit_min"): (16, 2),
    ("estimated_profit", "estimated_profit_max"): (16, 2),
    ("estimated_profit", "profit_margin_min_percent"): (12, 2),
    ("estimated_profit", "profit_margin_max_percent"): (12, 2),
    ("estimated_profit", "market_price_min_per_kg"): (12, 2),
    ("estimated_profit", "market_price_max_per_kg"): (12, 2),
    ("load_runs", "duration_seconds"): (12, 3),
}
class LoadError(RuntimeError):
    """Raised when a bundle, target, or database operation is unsafe."""

    def __init__(self, message: str, *, code: str = "LOAD_FAILURE", retryable: bool = False,
                 remote_record: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.error_code = code
        self.retryable = retryable
        self.remote_record = remote_record

def safe_error(value: Any) -> str:
    text = str(value or "")
    text = re.sub(r"(?i)(password|api[_-]?key|token|secret)\s*[:=]\s*[^\s,;]+", r"\1=[REDACTED]", text)
    text = re.sub(r"(://[^:/\s]+:)[^@/\s]+@", r"\1[REDACTED]@", text)
    return text[:2000]
def _parse_uuid(value: str, label: str) -> uuid.UUID:
    try:
        return uuid.UUID(value.strip())
    except (ValueError, AttributeError) as exc:
        raise LoadError(f"{label} is not a valid UUID") from exc
def _optional_text(value: str) -> str | None:
    return value if value.strip() else None
def _decimal(value: str, label: str, *, required: bool = False) -> Decimal | None:
    text = (value or "").strip()
    if not text:
        if required:
            raise LoadError(f"{label} is required")
        return None
    try:
        number = Decimal(text)
        quantized = number.quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise LoadError(f"{label} is not a valid two-decimal number") from exc
    if not number.is_finite() or number != quantized:
        raise LoadError(f"{label} must be finite and have no more than two decimal places")
    return quantized
def _required_decimal(value: str, label: str) -> Decimal:
    parsed = _decimal(value, label, required=True)
    if parsed is None:
        raise LoadError(f"{label} is required")
    return parsed
def _nonnegative_decimal(value: str, label: str, *, required: bool = False) -> Decimal | None:
    parsed = _decimal(value, label, required=required)
    if parsed is not None and parsed < 0:
        raise LoadError(f"{label} cannot be negative")
    return parsed
def _required_nonnegative_decimal(value: str, label: str) -> Decimal:
    parsed = _nonnegative_decimal(value, label, required=True)
    if parsed is None:
        raise LoadError(f"{label} is required")
    return parsed
def _date(value: str, label: str) -> date | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise LoadError(f"{label} is not an ISO date") from exc
def _time(value: str, label: str) -> time | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        return time.fromisoformat(text)
    except ValueError as exc:
        raise LoadError(f"{label} is not an ISO time") from exc
def _timestamp(value: str, label: str) -> datetime:
    text = (value or "").strip()
    if not text:
        raise LoadError(f"{label} is required")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise LoadError(f"{label} is not an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise LoadError(f"{label} must include a timezone offset for PostgreSQL TIMESTAMPTZ")
    return parsed
def _required_date(value: str, label: str) -> date:
    parsed = _date(value, label)
    if parsed is None:
        raise LoadError(f"{label} is required")
    return parsed
def _integer(value: str, label: str, *, required: bool = False) -> int | None:
    text = str(value or "").strip()
    if not text:
        if required:
            raise LoadError(f"{label} is required")
        return None
    try:
        parsed = int(text)
    except ValueError as exc:
        raise LoadError(f"{label} is not an integer") from exc
    if parsed < 0:
        raise LoadError(f"{label} cannot be negative")
    return parsed
def _boolean(value: str, label: str) -> bool | None:
    text = str(value or "").strip().casefold()
    if not text:
        return None
    if text in {"true", "1", "yes"}:
        return True
    if text in {"false", "0", "no"}:
        return False
    raise LoadError(f"{label} is not a boolean")
def _required_text(value: str, label: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise LoadError(f"{label} is required")
    return text
def _money(value: Decimal) -> str:
    return format(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), ".2f")
UUID_FIELDS = {"id", "batch_id", "market_price_report_id"}
DATE_FIELDS = {
    "date_acquired", "reported_date", "market_price_report_date", "expense_observed_start_date",
    "expense_observed_end_date", "reporting_period_start", "reporting_period_end",
}
TIMESTAMP_FIELDS = {"checked_at", "expires_at", "created_at", "window_start", "window_end"}
INTEGER_FIELDS = {
    "price_age_days", "active_pig_count", "market_price_age_days", "active_batch_count", "eligible_batch_count",
    "ineligible_batch_count", "expense_record_count",
}
DECIMAL_FIELDS = {
    "price_min", "price_max", "price_min_per_kg", "price_max_per_kg",
    "market_price_min_per_kg", "market_price_max_per_kg", "recorded_current_weight_kg",
    "total_batch_weight_kg", "estimated_revenue_min", "estimated_revenue_max",
    "total_estimated_revenue_min", "total_estimated_revenue_max", "total_recorded_expenses",
    "estimated_profit_min", "estimated_profit_max", "profit_margin_min_percent",
    "profit_margin_max_percent",
}
BOOLEAN_FIELDS = {"price_eligible", "price_selected_for_estimate"}
REQUIRED_TEXT_FIELDS = {
    "market_price_reports": {"location", "price_unit", "summary", "status"},
    "batch_revenue_summary": {"batch_code", "batch_status", "weight_basis", "estimate_status"},
    "estimated_profit": {
        "currency", "currency_evidence", "farm_location", "farm_location_source", "expense_scope",
        "expense_coverage_status", "financial_context_validation_status", "estimation_status",
        "approval_status", "quality_indicators",
    },
}
REQUIRED_INTEGER_FIELDS = {
    "batch_revenue_summary": {"active_pig_count"},
    "estimated_profit": {"active_batch_count", "eligible_batch_count", "ineligible_batch_count", "expense_record_count"},
}
REQUIRED_DECIMAL_FIELDS = {"estimated_profit": {"total_recorded_expenses"}}

def _window_value(value: Any, label: str) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise LoadError(f"{label} is not an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise LoadError(f"{label} must include a timezone offset")
    return parsed.astimezone(timezone.utc)


__all__ = [name for name in globals() if not name.startswith("__")]
