"""Mapping stage of the PostgreSQL loading pipeline."""
from __future__ import annotations
from .contract import *  # shared schemas, typed parsers, and safe error handling



def _financial_summary_values(name: str, row: dict[str, str], context: dict[str, Any]) -> tuple[Any, ...]:
    columns = BATCH_REVENUE_COLUMNS if name == "batch_revenue_summary" else ESTIMATED_PROFIT_COLUMNS
    common = (context["pipeline_run_id"], context["transformation_run_id"])
    values = tuple(_typed_field_value(name, field, row) for field in columns if field != "pipeline_run_id")
    return common + values + (row,)

def _table_values(table: str, row: dict[str, str], context: dict[str, Any]) -> tuple[Any, ...]:
    if table in DETAIL_COLUMNS:
        return _detail_values(table, row, context)
    if table == "market_price_reports":
        return _market_price_values(row, context)
    if table in {"batch_revenue_summary", "estimated_profit"}:
        return _financial_summary_values(table, row, context)
    return _summary_values(table, row, context)

def _prepare_rows(context: dict[str, Any]) -> dict[str, list[tuple[Any, ...]]]:
    prepared: dict[str, list[tuple[Any, ...]]] = {}
    for table, rows in (context["tables"] | context["summaries"]).items():
        prepared[table] = [_table_values(table, row, context) for row in rows]
    return prepared

def _market_price_values(row: dict[str, str], context: dict[str, Any]) -> tuple[Any, ...]:
    common = (context["pipeline_run_id"], context["transformation_run_id"])
    values = tuple(
        _timestamp(row[field], "market_price_reports.created_at") if field == "created_at"
        else _typed_field_value("market_price_reports", field, row)
        for field in MARKET_PRICE_TARGET_COLUMNS[2:-1]
    )
    return common + values + (row,)

def _typed_field_value(table: str, field: str, row: dict[str, str]) -> Any:
    value = row.get(field, "")
    label = f"{table}.{field}"
    if field in UUID_FIELDS:
        if not str(value).strip() and field != "batch_id":
            return None
        return _parse_uuid(str(value), label)
    if field in DATE_FIELDS:
        return _date(str(value), label)
    if field in TIMESTAMP_FIELDS:
        return _window_value(value, label)
    if field in INTEGER_FIELDS:
        return _integer(value, label, required=field in REQUIRED_INTEGER_FIELDS.get(table, set()))
    if field in DECIMAL_FIELDS:
        return _decimal(value, label, required=field in REQUIRED_DECIMAL_FIELDS.get(table, set()))
    if field in BOOLEAN_FIELDS:
        return _boolean(value, label)
    if field in REQUIRED_TEXT_FIELDS.get(table, set()):
        return _required_text(str(value), label)
    return _optional_text(str(value))

def _detail_values(table: str, row: dict[str, str], context: dict[str, Any]) -> tuple[Any, ...]:
    common = (context["pipeline_run_id"], context["transformation_run_id"], _parse_uuid(row["id"], f"{table}.id"))
    if table == "pig_batches":
        values = (
            _required_text(row["batch_code"], "pig_batches.batch_code"), _integer(row["pig_count"], "pig_batches.pig_count", required=True),
            _optional_text(row.get("breed", "")), _nonnegative_decimal(row.get("start_weight", ""), "start_weight"),
            _nonnegative_decimal(row.get("current_weight", ""), "current_weight"), _date(row.get("date_acquired", ""), "date_acquired"),
            _optional_text(row.get("status", "")), _timestamp(row["created_at"], "created_at"),
            _decimal(row.get("weight_change", ""), "weight_change"), row,
        )
    elif table == "feed_records":
        values = (
            _parse_uuid(row["batch_id"], "feed_records.batch_id"), _required_text(row["feed_type"], "feed_records.feed_type"),
            _required_nonnegative_decimal(row["quantity_kg"], "quantity_kg"), _required_date(row["feeding_date"], "feeding_date"),
            _time(row.get("feeding_time", ""), "feeding_time"), _optional_text(row.get("notes", "")),
            _timestamp(row["created_at"], "created_at"), row,
        )
    elif table == "vaccination_records":
        values = (
            _parse_uuid(row["batch_id"], "vaccination_records.batch_id"), _required_text(row["vaccine_name"], "vaccination_records.vaccine_name"),
            _required_date(row.get("vaccination_date", ""), "vaccination_date"), _date(row.get("next_due_date", ""), "next_due_date"),
            _optional_text(row.get("administered_by", "")), _optional_text(row.get("dosage", "")),
            _optional_text(row.get("notes", "")), _optional_text(row.get("status", "")),
            _timestamp(row["created_at"], "created_at"), row,
        )
    else:
        batch_id = row.get("batch_id", "").strip()
        values = (
            _parse_uuid(batch_id, "expenses.batch_id") if batch_id else None,
            _required_text(row["expense_type"], "expenses.expense_type"), _required_nonnegative_decimal(row["amount"], "amount"),
            _required_date(row["expense_date"], "expense_date"), _optional_text(row.get("description", "")),
            _timestamp(row["created_at"], "created_at"), row,
        )
    return common + values

def _summary_values(name: str, row: dict[str, str], context: dict[str, Any]) -> tuple[Any, ...]:
    if name in {"batch_revenue_summary", "estimated_profit"}:
        return _financial_summary_values(name, row, context)
    common = (context["pipeline_run_id"], context["transformation_run_id"])
    if name == "feed_summary":
        return common + (
            _parse_uuid(row["batch_id"], "feed_summary.batch_id"),
            _required_nonnegative_decimal(row["total_feed_kg"], "total_feed_kg"),
            row["window_start"] or "", row["window_end"] or "", row,
        )
    if name == "expense_summary":
        return common + (
            _parse_uuid(row["batch_id"], "expense_summary.batch_id"),
            _required_nonnegative_decimal(row["total_expense"], "total_expense"),
            row["window_start"] or "", row["window_end"] or "", row,
        )
    if name == "farm_expense_summary":
        return common + (
            row["expense_type"], int(row["record_count"]),
            _required_nonnegative_decimal(row["total_expense"], "total_expense"),
            row["window_start"] or "", row["window_end"] or "", row,
        )
    raise LoadError(f"Unknown summary target: {name}")

__all__ = [name for name in globals() if not name.startswith("__")]
