"""Business calculations and financial estimates for transformed farm data."""
from __future__ import annotations

import os
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

SOURCE_EXPENSE_CURRENCY = "PHP"
SOURCE_EXPENSE_CURRENCY_EVIDENCE = (
    "PrepAPig financial UI renders monetary amounts with the Philippine-peso symbol (₱); "
    "the source expenses.amount column is numeric and has no currency column."
)

DEFAULT_FARM_LOCATION = "Calaca City, Batangas, Philippines"
DEFAULT_FARM_LOCATION_EVIDENCE = (
    "PrepAPig backend/config/constants.js DEFAULT_LOCATION, used as the default "
    "location for market-price queries. The extraction does not include a farm-address field."
)
FARM_LOCATION_ENV = "PIPELINE_FARM_LOCATION"


@dataclass(frozen=True)
class FinancialSourceConfig:
    expense_currency: str
    expense_currency_evidence: str
    farm_location: str
    farm_location_source: str


def load_financial_source_config(
    verified_farm_location: str | None = None,
) -> FinancialSourceConfig:
    override = os.environ.get(FARM_LOCATION_ENV, "").strip()
    if override:
        farm_location = override
        location_source = f"operator configuration via {FARM_LOCATION_ENV}"
    elif verified_farm_location:
        farm_location = verified_farm_location.strip()
        location_source = "verified financial_context farm location"
    else:
        farm_location = DEFAULT_FARM_LOCATION
        location_source = "PrepAPig backend/config/constants.js DEFAULT_LOCATION"
    return FinancialSourceConfig(
        expense_currency=SOURCE_EXPENSE_CURRENCY,
        expense_currency_evidence=SOURCE_EXPENSE_CURRENCY_EVIDENCE,
        farm_location=farm_location,
        farm_location_source=location_source,
    )


CENT = Decimal("0.01")

BATCH_REVENUE_COLUMNS = (
    "pipeline_run_id", "batch_id", "batch_code", "batch_status", "active_pig_count",
    "recorded_current_weight_kg", "weight_basis", "total_batch_weight_kg",
    "market_price_report_id", "market_price_report_date", "market_price_location",
    "market_price_unit", "market_price_min_per_kg", "market_price_max_per_kg",
    "market_price_sources", "market_price_classification", "market_price_status", "market_price_summary",
    "estimated_revenue_min", "estimated_revenue_max",
    "market_price_confidence", "estimate_status", "quality_indicators", "farm_location", "farm_location_source",
    "location_match_status", "market_price_cache_status", "market_price_age_days",
    "window_start", "window_end",
)

ESTIMATED_PROFIT_COLUMNS = (
    "pipeline_run_id", "window_start", "window_end", "currency", "currency_evidence",
    "farm_location", "farm_location_source", "location_match_status",
    "market_price_cache_status", "market_price_age_days", "expense_observed_start_date",
    "expense_observed_end_date", "active_batch_count",
    "eligible_batch_count", "ineligible_batch_count", "total_estimated_revenue_min",
    "total_estimated_revenue_max", "total_recorded_expenses", "expense_record_count",
    "expense_scope", "expense_coverage_status", "estimated_profit_min", "estimated_profit_max",
    "profit_margin_min_percent", "profit_margin_max_percent", "market_price_report_id",
    "market_price_report_date", "market_price_location", "market_price_unit", "market_price_confidence",
    "market_price_classification", "market_price_status",
    "market_price_min_per_kg", "market_price_max_per_kg", "market_price_sources", "market_price_summary",
    "reporting_period_start", "reporting_period_end", "financial_context_provenance",
    "financial_context_validation_status", "estimation_status", "approval_status", "quality_indicators",
)


def _as_decimal(value: Any) -> Decimal | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _money(value: Decimal) -> str:
    return format(value.quantize(CENT, rounding=ROUND_HALF_UP), ".2f")


def _parse_timestamp(value: str) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def classify_price_report(row: dict[str, str]) -> tuple[str, str]:
    """Classify only from the report's own summary; search-result noise is not authoritative."""
    summary = str(row.get("summary", "")).strip()
    text = summary.casefold()
    text = re.sub(
        r"\bnot\s+(?:a\s+)?live[\s-]*(?:weight[\s-]*)?(?:hog|hogs|pig|pigs)\b",
        "",
        text,
    )
    has_live_hog = bool(re.search(r"\blive[\s-]*(?:weight[\s-]*)?(?:hog|hogs|pig|pigs)\b", text))
    has_retail_pork = "retail" in text and ("pork" in text or "hog" in text)
    has_retail_pork = has_retail_pork or ("retail pork" in text)
    if has_live_hog and has_retail_pork:
        return "mixed", summary
    if has_live_hog:
        return "liveweight_hog", summary
    if has_retail_pork:
        return "retail_pork", summary
    if not _as_decimal(row.get("price_min")) and not _as_decimal(row.get("price_max")):
        return "unavailable", summary
    return "unknown", summary


def _report_key(row: dict[str, str]) -> tuple[date, datetime, str] | None:
    try:
        reported = date.fromisoformat(row["reported_date"])
    except (KeyError, ValueError, TypeError):
        return None
    checked = _parse_timestamp(row.get("checked_at", ""))
    if checked is None:
        return None
    return reported, checked, row.get("id", "")


def _price_cache_status(row: dict[str, str], as_of: datetime) -> str:
    expires = _parse_timestamp(row.get("expires_at", ""))
    if expires is None:
        return "UNKNOWN"
    return "EXPIRED" if expires <= as_of else "ACTIVE"


def _report_age_days(row: dict[str, str], as_of: datetime) -> str:
    try:
        reported = date.fromisoformat(row.get("reported_date", ""))
    except ValueError:
        return ""
    return str((as_of.date() - reported).days)


def _normalize_location(value: str) -> str:
    return " ".join(re.sub(r"[^a-z0-9]+", " ", str(value or "").casefold()).split())


def _locations_match(configured: str, reported: str) -> bool:
    configured_key = _normalize_location(configured)
    reported_key = _normalize_location(reported)
    return bool(
        configured_key
        and reported_key
        and (
            configured_key == reported_key
            or configured_key.startswith(reported_key + " ")
            or reported_key.startswith(configured_key + " ")
        )
    )


def _price_eligibility_reason(row: dict[str, str], as_of: datetime) -> str:
    classification = row.get("price_classification")
    if classification != "liveweight_hog":
        return f"classification_{classification or 'unknown'}"
    if str(row.get("status", "")).casefold() != "success":
        return "report_status_not_success"
    if str(row.get("price_unit", "")).replace(" ", "").upper() != "PHP/KG":
        return "unsupported_price_unit"
    minimum = _as_decimal(row.get("price_min"))
    maximum = _as_decimal(row.get("price_max"))
    if minimum is None or maximum is None:
        return "price_bounds_missing_or_invalid"
    if minimum < 0 or maximum < minimum:
        return "price_bounds_out_of_range"
    key = _report_key(row)
    checked = _parse_timestamp(row.get("checked_at", ""))
    expires = _parse_timestamp(row.get("expires_at", ""))
    if key is None or checked is None or expires is None:
        return "report_date_or_validity_timestamp_missing_or_invalid"
    if expires <= checked:
        return "expiry_not_after_checked_at"
    if key[0] > as_of.date():
        return "reported_date_is_in_future"
    if checked > as_of:
        return "checked_at_is_in_future"
    if str(row.get("error_message", "")).strip():
        return "report_contains_error"
    return "eligible_valid_liveweight_hog_report"


def _eligible_reports(
    reports: list[dict[str, str]], as_of: datetime
) -> list[dict[str, str]]:
    eligible: list[dict[str, str]] = []
    for row in reports:
        if _price_eligibility_reason(row, as_of) == "eligible_valid_liveweight_hog_report":
            eligible.append(row)
    return eligible


def _financial_context_errors(
    context: Any,
    pipeline_run_id: str,
    expenses: list[dict[str, str]],
) -> list[str]:
    """Validate explicit synthetic-fixture evidence before it can affect approval."""
    if not isinstance(context, dict):
        return ["financial_context_missing_or_not_an_object"]
    errors: list[str] = []
    if context.get("test_fixture") is not True or context.get("provenance") != "synthetic_test_fixture":
        errors.append("financial_context_test_provenance_not_verified")
    if not (pipeline_run_id.upper().startswith("TEST_") or (context.get("_external_fixture_validated") is True and context.get("pipeline_run_id") == pipeline_run_id)) or not str(context.get("fixture_name", "")).strip():
        errors.append("financial_context_not_bound_to_named_test_run")
    if context.get("currency") != SOURCE_EXPENSE_CURRENCY:
        errors.append("financial_context_currency_does_not_match_source_configuration")
    location = str(context.get("farm_location", "")).strip()
    if context.get("farm_location_verified") is not True or not location:
        errors.append("financial_context_farm_location_not_verified")
    if context.get("weight_semantics") != "current_weight_is_total_batch_weight":
        errors.append("financial_context_weight_semantics_mismatch")
    if context.get("expense_coverage_complete") is not True:
        errors.append("financial_context_expense_coverage_not_complete")
    if context.get("expense_scope") != "ALL_EXPENSES_FOR_DECLARED_REPORTING_PERIOD":
        errors.append("financial_context_expense_scope_not_declared")
    if not str(context.get("expense_basis", "")).strip():
        errors.append("financial_context_expense_basis_missing")
    if context.get("market_price_provenance") != "synthetic_test_only":
        errors.append("financial_context_market_price_provenance_not_declared_synthetic")

    try:
        period_start = date.fromisoformat(str(context.get("reporting_period_start", "")))
        period_end = date.fromisoformat(str(context.get("reporting_period_end", "")))
        if period_start.isoformat() != context.get("reporting_period_start"):
            raise ValueError
        if period_end.isoformat() != context.get("reporting_period_end") or period_start > period_end:
            raise ValueError
    except (TypeError, ValueError):
        errors.append("financial_context_reporting_period_invalid")
        period_start = period_end = None

    expected_count = context.get("expense_record_count")
    if isinstance(expected_count, bool) or not isinstance(expected_count, int) or expected_count != len(expenses):
        errors.append("financial_context_expense_record_count_mismatch")
    expected_total = _as_decimal(context.get("expense_total"))
    observed_total = sum((_as_decimal(row.get("amount")) or Decimal(0) for row in expenses), Decimal(0))
    if expected_total is None or expected_total != observed_total:
        errors.append("financial_context_expense_total_mismatch")
    if period_start is not None and period_end is not None:
        for expense in expenses:
            try:
                expense_date = date.fromisoformat(str(expense.get("expense_date", "")))
            except ValueError:
                errors.append("financial_context_expense_date_invalid")
                break
            if not period_start <= expense_date <= period_end:
                errors.append("financial_context_expense_outside_reporting_period")
                break
    return errors


def _financial_context_approves_estimate(
    context: dict[str, Any],
    batch_rows: list[dict[str, str]],
    active_count: int,
    selected_price: dict[str, str] | None,
    selected_cache_status: str,
    selected_price_age: str,
    location_match_status: str,
) -> bool:
    if not selected_price or active_count <= 0 or len(batch_rows) != active_count:
        return False
    if any(row.get("estimate_status") != "ESTIMATED" for row in batch_rows):
        return False
    if selected_cache_status != "ACTIVE" or not selected_price_age or int(selected_price_age) < 0:
        return False
    if location_match_status != "MATCHED_CONFIGURED_FARM_LOCATION":
        return False
    if str(selected_price.get("status", "")).casefold() != "success":
        return False
    if selected_price.get("price_classification") != "liveweight_hog":
        return False
    if str(selected_price.get("price_unit", "")).replace(" ", "").upper() != "PHP/KG":
        return False
    if str(selected_price.get("confidence", "")).casefold() != "high":
        return False
    summary = str(selected_price.get("summary", "")).casefold()
    if "synthetic" not in summary or "test only" not in summary:
        return False
    try:
        report_date = date.fromisoformat(selected_price.get("reported_date", ""))
        period_start = date.fromisoformat(str(context["reporting_period_start"]))
        period_end = date.fromisoformat(str(context["reporting_period_end"]))
    except (KeyError, TypeError, ValueError):
        return False
    return period_start <= report_date <= period_end


def build_financial_estimates(
    batches: list[dict[str, str]],
    expenses: list[dict[str, str]],
    market_price_reports: list[dict[str, str]],
    pipeline_run_id: str,
    window_start: Any,
    window_end: Any,
    *,
    as_of: datetime | None = None,
    financial_context: dict[str, Any] | None = None,
) -> tuple[list[dict[str, str]], list[dict[str, str]], dict[str, Any]]:
    """Build batch revenue ranges and one farm-level estimate without allocating costs."""
    evaluated_at = as_of or datetime.now(timezone.utc)
    if evaluated_at.tzinfo is None:
        evaluated_at = evaluated_at.replace(tzinfo=timezone.utc)
    evaluated_at = evaluated_at.astimezone(timezone.utc)
    context_errors = _financial_context_errors(financial_context, pipeline_run_id, expenses)
    verified_location = (
        str(financial_context.get("farm_location", "")).strip()
        if not context_errors and isinstance(financial_context, dict)
        else None
    )
    source_config = load_financial_source_config(verified_location)
    if verified_location and not _locations_match(verified_location, source_config.farm_location):
        context_errors.append("financial_context_location_conflicts_with_operator_configuration")
        source_config = load_financial_source_config()
    financial_context_valid = not context_errors
    # Reproduce the original financial snapshot for validated offline fixtures.
    if financial_context_valid:
        fixture_reference = _parse_timestamp(str(window_end or ""))
        if fixture_reference is not None:
            evaluated_at = fixture_reference
    for report in market_price_reports:
        classification, evidence = classify_price_report(report)
        report["price_classification"] = classification
        report["classification_evidence"] = evidence
        report["classification_source"] = "summary"
        report["price_eligibility_reason"] = _price_eligibility_reason(report, evaluated_at)
        report["price_eligible"] = str(
            report["price_eligibility_reason"] == "eligible_valid_liveweight_hog_report"
        ).lower()
        report["price_cache_status"] = _price_cache_status(report, evaluated_at)
        report["price_age_days"] = _report_age_days(report, evaluated_at)
        reported_location = report.get("reported_location") or report.get("location", "")
        report["farm_location_match_status"] = (
            "MATCHED_CONFIGURED_FARM_LOCATION"
            if _locations_match(source_config.farm_location, reported_location)
            else "NO_MATCH_CONFIGURED_FARM_LOCATION"
        )
        report["price_selected_for_estimate"] = "false"
        report["price_selection_reason"] = "not_selected"

    usable_reports = [
        row for row in _eligible_reports(market_price_reports, evaluated_at)
        if row["farm_location_match_status"] == "MATCHED_CONFIGURED_FARM_LOCATION"
    ]
    selected_price = max(
        usable_reports,
        key=lambda row: _report_key(row) or (date.min, datetime.min.replace(tzinfo=timezone.utc), ""),
        default=None,
    )
    for report in market_price_reports:
        if report["price_eligibility_reason"] != "eligible_valid_liveweight_hog_report":
            report["price_selection_reason"] = "ineligible_source_report"
        elif report["farm_location_match_status"] != "MATCHED_CONFIGURED_FARM_LOCATION":
            report["price_selection_reason"] = "excluded_location_does_not_match_configuration"
        else:
            report["price_selection_reason"] = "not_latest_reported_date_for_configured_location"
    if selected_price:
        selected_price["price_selected_for_estimate"] = "true"
        selected_price["price_selection_reason"] = "selected_latest_valid_reported_price_for_configured_location"

    start_text = "" if window_start is None else str(window_start)
    end_text = "" if window_end is None else str(window_end)
    expense_dates = sorted(
        date.fromisoformat(row["expense_date"])
        for row in expenses
        if str(row.get("expense_date", "")).strip()
    )
    expense_date_start = expense_dates[0].isoformat() if expense_dates else ""
    expense_date_end = expense_dates[-1].isoformat() if expense_dates else ""
    selected_price_age = _report_age_days(selected_price, evaluated_at) if selected_price else ""
    selected_cache_status = _price_cache_status(selected_price, evaluated_at) if selected_price else ""
    selected_price_is_provisional = bool(
        selected_price
        and (
            selected_cache_status != "ACTIVE"
            or source_config.farm_location_source == "PrepAPig backend/config/constants.js DEFAULT_LOCATION"
        )
    )
    selected_location_match_status = (
        selected_price.get("farm_location_match_status", "")
        if selected_price else "NO_MATCHING_VALID_REPORT"
    )
    batch_rows: list[dict[str, str]] = []
    active_count = 0
    for batch in batches:
        if str(batch.get("status", "")).strip().casefold() != "active":
            continue
        active_count += 1
        indicators: list[str] = []
        count = int(batch.get("pig_count") or 0)
        current_weight_text = str(batch.get("current_weight") or "").strip()
        current_weight = _as_decimal(current_weight_text)
        status = "UNAVAILABLE"
        revenue_min = revenue_max = weight_text = ""
        if count <= 0:
            status = "UNAVAILABLE"
            indicators.append("active_batch_has_no_positive_pig_count")
        elif current_weight is None or current_weight < 0:
            status = "UNAVAILABLE"
            indicators.append("current_batch_weight_missing_or_invalid")
        else:
            # PrepAPig stores current_weight as a total; its pig-sync logic divides it by pig_count.
            weight_text = _money(current_weight)
            indicators.append("current_weight_verified_as_total_batch_weight")
            if selected_price is None:
                indicators.append("no_valid_liveweight_price_matches_configured_location")
            else:
                minimum = _as_decimal(selected_price["price_min"])
                maximum = _as_decimal(selected_price["price_max"])
                assert minimum is not None and maximum is not None
                revenue_min = _money(current_weight * minimum)
                revenue_max = _money(current_weight * maximum)
                status = "PROVISIONAL" if selected_price_is_provisional else "ESTIMATED"
                indicators.append("market_report_location_matches_source_configuration")
                if selected_cache_status == "EXPIRED":
                    indicators.append("market_price_cache_expired_refresh_due")
                elif selected_cache_status != "ACTIVE":
                    indicators.append("market_price_cache_validity_unknown")
                elif selected_price_age and int(selected_price_age) > 0:
                    indicators.append("previous_day_market_price_cache_active")
                if source_config.farm_location_source == "PrepAPig backend/config/constants.js DEFAULT_LOCATION":
                    indicators.append("farm_location_uses_application_market_default_not_batch_address")
        row = {
            "pipeline_run_id": pipeline_run_id,
            "batch_id": batch.get("id", ""),
            "batch_code": batch.get("batch_code", ""),
            "batch_status": batch.get("status", ""),
            "active_pig_count": str(count),
            "recorded_current_weight_kg": current_weight_text,
            "weight_basis": "current_weight_is_total_batch_weight",
            "total_batch_weight_kg": weight_text,
            "market_price_report_id": selected_price.get("id", "") if selected_price else "",
            "market_price_report_date": selected_price.get("reported_date", "") if selected_price else "",
            "market_price_location": selected_price.get("reported_location") or selected_price.get("location", "") if selected_price else "",
            "market_price_unit": selected_price.get("price_unit", "") if selected_price else "",
            "market_price_min_per_kg": selected_price.get("price_min", "") if selected_price else "",
            "market_price_max_per_kg": selected_price.get("price_max", "") if selected_price else "",
            "market_price_sources": selected_price.get("sources", "") if selected_price else "",
            "market_price_classification": selected_price.get("price_classification", "") if selected_price else "",
            "market_price_status": selected_price.get("status", "") if selected_price else "",
            "market_price_summary": selected_price.get("summary", "") if selected_price else "",
            "market_price_confidence": selected_price.get("confidence", "") if selected_price else "",
            "estimated_revenue_min": revenue_min,
            "estimated_revenue_max": revenue_max,
            "estimate_status": status,
            "quality_indicators": ";".join(indicators),
            "farm_location": source_config.farm_location,
            "farm_location_source": source_config.farm_location_source,
            "location_match_status": selected_location_match_status,
            "market_price_cache_status": selected_cache_status,
            "market_price_age_days": selected_price_age,
            "window_start": start_text,
            "window_end": end_text,
        }
        batch_rows.append(row)

    estimated_rows = [row for row in batch_rows if row["estimate_status"] in {"ESTIMATED", "PROVISIONAL"}]
    revenue_min_total = sum((_as_decimal(row["estimated_revenue_min"]) or Decimal(0) for row in estimated_rows), Decimal(0))
    revenue_max_total = sum((_as_decimal(row["estimated_revenue_max"]) or Decimal(0) for row in estimated_rows), Decimal(0))
    total_expenses = sum((_as_decimal(row.get("amount")) or Decimal(0) for row in expenses), Decimal(0))
    revenue_complete = active_count > 0 and len(estimated_rows) == active_count
    provisional_estimate = any(row["estimate_status"] == "PROVISIONAL" for row in estimated_rows)
    has_revenue_inputs = bool(estimated_rows)
    profit_min = _money(revenue_min_total - total_expenses) if has_revenue_inputs else ""
    profit_max = _money(revenue_max_total - total_expenses) if has_revenue_inputs else ""
    margin_min = ""
    margin_max = ""
    if has_revenue_inputs and revenue_min_total != 0:
        margin_min = _money((revenue_min_total - total_expenses) / revenue_min_total * Decimal(100))
    if has_revenue_inputs and revenue_max_total != 0:
        margin_max = _money((revenue_max_total - total_expenses) / revenue_max_total * Decimal(100))

    quality: list[str] = []
    if selected_price is None:
        quality.append("no_valid_liveweight_price_matches_configured_location")
    elif selected_cache_status == "EXPIRED":
        quality.append("historical_or_cache_expired_market_price_used_provisionally")
        quality.append("market_price_report_cache_expired_refresh_due")
    elif selected_cache_status != "ACTIVE":
        quality.append("market_price_cache_validity_unknown")
    elif selected_price_age and int(selected_price_age) > 0:
        quality.append("previous_day_market_price_cache_active")
    if not revenue_complete:
        quality.append("revenue_incomplete_for_active_batches")
    if financial_context_valid:
        quality.append("synthetic_test_fixture_financial_context_verified")
        quality.append("expense_reporting_period_coverage_verified_from_fixture_metadata")
        if selected_price and str(selected_price.get("confidence", "")).casefold() != "high":
            quality.append("market_price_confidence_below_approval_threshold")
    else:
        quality.extend(context_errors)
        quality.append("expense_reporting_period_coverage_unverified")
        quality.append("expense_date_bounds_describe_observed_rows_not_complete_reporting_coverage")
    if source_config.farm_location_source == "PrepAPig backend/config/constants.js DEFAULT_LOCATION":
        quality.append("farm_location_uses_source_market_default_not_batch_address")
    if total_expenses == 0 and not expenses:
        quality.append("no_expense_records_in_input")
    if has_revenue_inputs and revenue_min_total == 0 and revenue_max_total == 0:
        quality.append("zero_revenue")
    if has_revenue_inputs and (
        (profit_min and Decimal(profit_min) < 0) or (profit_max and Decimal(profit_max) < 0)
    ):
        quality.append("negative_profit")

    approval_ready = bool(
        financial_context_valid
        and isinstance(financial_context, dict)
        and _financial_context_approves_estimate(
            financial_context,
            batch_rows,
            active_count,
            selected_price,
            selected_cache_status,
            selected_price_age,
            selected_location_match_status,
        )
    )
    if not has_revenue_inputs:
        estimation_status = "UNAVAILABLE"
    elif approval_ready:
        estimation_status = "VERIFIED_COMPLETE"
    elif provisional_estimate and revenue_complete:
        estimation_status = "PROVISIONAL_REVIEW_REQUIRED"
    elif provisional_estimate:
        estimation_status = "INCOMPLETE_PROVISIONAL_REVIEW_REQUIRED"
    elif revenue_complete:
        estimation_status = "REVIEW_REQUIRED"
    else:
        estimation_status = "INCOMPLETE_REVIEW_REQUIRED"
    profit_row = {
        "pipeline_run_id": pipeline_run_id,
        "window_start": start_text,
        "window_end": end_text,
        "currency": source_config.expense_currency,
        "currency_evidence": source_config.expense_currency_evidence,
        "farm_location": source_config.farm_location,
        "farm_location_source": source_config.farm_location_source,
        "location_match_status": selected_location_match_status,
        "market_price_cache_status": selected_cache_status,
        "market_price_age_days": selected_price_age,
        "expense_observed_start_date": expense_date_start,
        "expense_observed_end_date": expense_date_end,
        "active_batch_count": str(active_count),
        "eligible_batch_count": str(len(estimated_rows)),
        "ineligible_batch_count": str(active_count - len(estimated_rows)),
        "total_estimated_revenue_min": _money(revenue_min_total) if has_revenue_inputs else "",
        "total_estimated_revenue_max": _money(revenue_max_total) if has_revenue_inputs else "",
        "total_recorded_expenses": _money(total_expenses),
        "expense_record_count": str(len(expenses)),
        "expense_scope": (
            str(financial_context["expense_scope"])
            if financial_context_valid and isinstance(financial_context, dict)
            else "ALL_ACCEPTED_EXPENSES_IN_EXTRACTION_UNSCOPED"
        ),
        "expense_coverage_status": (
            "VERIFIED_COMPLETE_FOR_REPORTING_PERIOD"
            if financial_context_valid else "UNVERIFIED_REPORTING_PERIOD_NOT_IN_SOURCE_SCHEMA"
        ),
        "estimated_profit_min": profit_min,
        "estimated_profit_max": profit_max,
        "profit_margin_min_percent": margin_min,
        "profit_margin_max_percent": margin_max,
        "market_price_report_id": selected_price.get("id", "") if selected_price else "",
        "market_price_report_date": selected_price.get("reported_date", "") if selected_price else "",
        "market_price_location": selected_price.get("reported_location") or selected_price.get("location", "") if selected_price else "",
        "market_price_unit": selected_price.get("price_unit", "") if selected_price else "",
        "market_price_confidence": selected_price.get("confidence", "") if selected_price else "",
        "market_price_classification": selected_price.get("price_classification", "") if selected_price else "",
        "market_price_status": selected_price.get("status", "") if selected_price else "",
        "market_price_summary": selected_price.get("summary", "") if selected_price else "",
        "market_price_min_per_kg": selected_price.get("price_min", "") if selected_price else "",
        "market_price_max_per_kg": selected_price.get("price_max", "") if selected_price else "",
        "market_price_sources": selected_price.get("sources", "") if selected_price else "",
        "reporting_period_start": (
            str(financial_context.get("reporting_period_start", ""))
            if financial_context_valid and isinstance(financial_context, dict) else ""
        ),
        "reporting_period_end": (
            str(financial_context.get("reporting_period_end", ""))
            if financial_context_valid and isinstance(financial_context, dict) else ""
        ),
        "financial_context_provenance": (
            str(financial_context.get("provenance", ""))
            if financial_context_valid and isinstance(financial_context, dict) else ""
        ),
        "financial_context_validation_status": "VERIFIED" if financial_context_valid else "UNVERIFIED",
        "estimation_status": estimation_status,
        "approval_status": "APPROVED" if approval_ready else "NOT_APPROVED",
        "quality_indicators": ";".join(dict.fromkeys(quality)),
    }
    summary = {
        "active_batches": active_count,
        "eligible_batches": len(estimated_rows),
        "ineligible_batches": active_count - len(estimated_rows),
        "selected_market_price_report_id": profit_row["market_price_report_id"],
        "selected_market_price_report_date": profit_row["market_price_report_date"],
        "selected_market_price_location": profit_row["market_price_location"],
        "revenue_min": profit_row["total_estimated_revenue_min"],
        "revenue_max": profit_row["total_estimated_revenue_max"],
        "recorded_expenses": profit_row["total_recorded_expenses"],
        "expense_coverage_status": profit_row["expense_coverage_status"],
        "expense_scope": profit_row["expense_scope"],
        "financial_context_validation_status": profit_row["financial_context_validation_status"],
        "expense_observed_start_date": expense_date_start,
        "expense_observed_end_date": expense_date_end,
        "currency": source_config.expense_currency,
        "farm_location": source_config.farm_location,
        "farm_location_source": source_config.farm_location_source,
        "location_match_status": selected_location_match_status,
        "estimation_status": estimation_status,
        "approval_status": "NOT_APPROVED",
        "quality_indicators": list(dict.fromkeys(quality)),
        "evaluated_at": evaluated_at.isoformat(),
    }
    return batch_rows, [profit_row], summary


def validate_financial_estimates(
    batches: list[dict[str, str]],
    expenses: list[dict[str, str]],
    batch_summary: list[dict[str, str]],
    profit_summary: list[dict[str, str]],
    *,
    financial_context: dict[str, Any] | None = None,
) -> list[str]:
    errors: list[str] = []
    active = {row["id"]: row for row in batches if str(row.get("status", "")).strip().casefold() == "active"}
    if set(active) != {row.get("batch_id") for row in batch_summary}:
        errors.append("batch_revenue_summary does not contain exactly one row per active batch")
    if len(profit_summary) != 1:
        errors.append("estimated_profit must contain exactly one farm-level summary row")
        return errors
    row = profit_summary[0]
    context_errors = _financial_context_errors(
        financial_context, row.get("pipeline_run_id", ""), expenses
    )
    verified_location = (
        str(financial_context.get("farm_location", "")).strip()
        if not context_errors and isinstance(financial_context, dict)
        else None
    )
    source_config = load_financial_source_config(verified_location)
    if verified_location and not _locations_match(verified_location, source_config.farm_location):
        context_errors.append("financial_context_location_conflicts_with_operator_configuration")
        source_config = load_financial_source_config()
    context_valid = not context_errors
    expected_expenses = sum((_as_decimal(item.get("amount")) or Decimal(0) for item in expenses), Decimal(0))
    if row.get("total_recorded_expenses") != _money(expected_expenses):
        errors.append("estimated_profit expense total does not reconcile with accepted expenses")
    if row.get("currency") != source_config.expense_currency:
        errors.append("estimated_profit currency does not match verified source currency configuration")
    if row.get("farm_location") != source_config.farm_location:
        errors.append("financial estimates do not match configured farm location")
    expense_dates = sorted(
        date.fromisoformat(item["expense_date"])
        for item in expenses
        if str(item.get("expense_date", "")).strip()
    )
    expected_date_start = expense_dates[0].isoformat() if expense_dates else ""
    expected_date_end = expense_dates[-1].isoformat() if expense_dates else ""
    if row.get("expense_observed_start_date") != expected_date_start or row.get("expense_observed_end_date") != expected_date_end:
        errors.append("observed expense date bounds do not reconcile with accepted expense rows")
    expected_min = Decimal(0)
    expected_max = Decimal(0)
    eligible = [item for item in batch_summary if item.get("estimate_status") in {"ESTIMATED", "PROVISIONAL"}]
    for item in eligible:
        weight = _as_decimal(item.get("total_batch_weight_kg"))
        price_min = _as_decimal(item.get("market_price_min_per_kg"))
        price_max = _as_decimal(item.get("market_price_max_per_kg"))
        if weight is None or price_min is None or price_max is None:
            errors.append("eligible batch revenue row is missing calculation inputs")
            continue
        if item.get("estimated_revenue_min") != _money(weight * price_min):
            errors.append("batch estimated minimum revenue does not match weight multiplied by price")
        if item.get("estimated_revenue_max") != _money(weight * price_max):
            errors.append("batch estimated maximum revenue does not match weight multiplied by price")
        expected_min += _as_decimal(item["estimated_revenue_min"]) or Decimal(0)
        expected_max += _as_decimal(item["estimated_revenue_max"]) or Decimal(0)
    if eligible:
        if row.get("total_estimated_revenue_min") != _money(expected_min):
            errors.append("farm minimum revenue does not equal eligible batch revenues")
        if row.get("total_estimated_revenue_max") != _money(expected_max):
            errors.append("farm maximum revenue does not equal eligible batch revenues")
        if row.get("estimated_profit_min") != _money(expected_min - expected_expenses):
            errors.append("farm minimum profit does not equal revenue minus recorded expenses")
        if row.get("estimated_profit_max") != _money(expected_max - expected_expenses):
            errors.append("farm maximum profit does not equal revenue minus recorded expenses")
        expected_margin_min = (
            _money((expected_min - expected_expenses) / expected_min * Decimal(100))
            if expected_min else ""
        )
        expected_margin_max = (
            _money((expected_max - expected_expenses) / expected_max * Decimal(100))
            if expected_max else ""
        )
        if row.get("profit_margin_min_percent") != expected_margin_min:
            errors.append("farm minimum profit margin does not match profit divided by revenue")
        if row.get("profit_margin_max_percent") != expected_margin_max:
            errors.append("farm maximum profit margin does not match profit divided by revenue")
    if row.get("financial_context_validation_status") != ("VERIFIED" if context_valid else "UNVERIFIED"):
        errors.append("financial context validation status does not match supplied evidence")
    if context_valid and isinstance(financial_context, dict):
        if row.get("expense_scope") != financial_context.get("expense_scope"):
            errors.append("financial expense scope does not match verified context")
        if row.get("expense_coverage_status") != "VERIFIED_COMPLETE_FOR_REPORTING_PERIOD":
            errors.append("verified financial context must report complete expense coverage")
        if row.get("reporting_period_start") != financial_context.get("reporting_period_start"):
            errors.append("reported financial period start does not match verified context")
        if row.get("reporting_period_end") != financial_context.get("reporting_period_end"):
            errors.append("reported financial period end does not match verified context")
        if row.get("financial_context_provenance") != financial_context.get("provenance"):
            errors.append("financial context provenance does not match verified context")
    approval_price = {
        "confidence": row.get("market_price_confidence", ""),
        "reported_date": row.get("market_price_report_date", ""),
        "status": row.get("market_price_status", ""),
        "price_classification": row.get("market_price_classification", ""),
        "price_unit": row.get("market_price_unit", ""),
        "summary": row.get("market_price_summary", ""),
    }
    approval_ready = bool(
        context_valid
        and isinstance(financial_context, dict)
        and _financial_context_approves_estimate(
            financial_context,
            batch_summary,
            len(active),
            approval_price if row.get("market_price_report_id") else None,
            row.get("market_price_cache_status", ""),
            row.get("market_price_age_days", ""),
            row.get("location_match_status", ""),
        )
    )
    expected_approval = "APPROVED" if approval_ready else "NOT_APPROVED"
    if row.get("approval_status") != expected_approval:
        errors.append("financial approval status does not match validated evidence and estimate quality")
    if approval_ready and row.get("estimation_status") != "VERIFIED_COMPLETE":
        errors.append("approved financial estimate must have VERIFIED_COMPLETE status")
    return errors


def apply_business_rules(
    accepted: dict[str, list[dict[str, str]]],
    pipeline_run_id: str,
    window_start: Any,
    window_end: Any,
    *,
    as_of: Any = None,
    financial_context: dict[str, Any] | None = None,
) -> tuple[dict[str, list[dict[str, str]]], list[dict[str, str]], list[dict[str, str]], list[dict[str, str]]]:
    """Return detail rows with approved derived fields and separate summaries."""
    transformed = {table: [dict(row) for row in rows] for table, rows in accepted.items()}
    for row in transformed["pig_batches"]:
        start = row.get("start_weight", "")
        current = row.get("current_weight", "")
        row["weight_change"] = format(Decimal(current) - Decimal(start), ".2f") if start and current else ""

    feed_totals: defaultdict[str, Decimal] = defaultdict(Decimal)
    for row in transformed["feed_records"]:
        feed_totals[row["batch_id"]] += Decimal(row["quantity_kg"])
    expense_totals: defaultdict[str, Decimal] = defaultdict(Decimal)
    farm_expense_totals: defaultdict[str, Decimal] = defaultdict(Decimal)
    farm_expense_counts: defaultdict[str, int] = defaultdict(int)
    for row in transformed["expenses"]:
        batch_id = row.get("batch_id", "").strip()
        if batch_id:
            expense_totals[batch_id] += Decimal(row["amount"])
        else:
            expense_type = row["expense_type"]
            farm_expense_totals[expense_type] += Decimal(row["amount"])
            farm_expense_counts[expense_type] += 1

    start_window = "" if window_start is None else str(window_start)
    end_window = "" if window_end is None else str(window_end)
    feed_summary = [
        {"batch_id": batch_id, "total_feed_kg": format(amount, ".2f"),
         "pipeline_run_id": pipeline_run_id, "window_start": start_window, "window_end": end_window}
        for batch_id, amount in sorted(feed_totals.items())
    ]
    expense_summary = [
        {"batch_id": batch_id, "total_expense": format(amount, ".2f"),
         "pipeline_run_id": pipeline_run_id, "window_start": start_window, "window_end": end_window}
        for batch_id, amount in sorted(expense_totals.items())
    ]
    farm_expense_summary = [
        {"expense_type": expense_type, "record_count": str(farm_expense_counts[expense_type]),
         "total_expense": format(amount, ".2f"), "pipeline_run_id": pipeline_run_id,
         "window_start": start_window, "window_end": end_window}
        for expense_type, amount in sorted(farm_expense_totals.items())
    ]
    batch_revenue_summary, estimated_profit, _ = build_financial_estimates(
        transformed["pig_batches"],
        transformed["expenses"],
        transformed["market_price_reports"],
        pipeline_run_id,
        window_start,
        window_end,
        as_of=as_of,
        financial_context=financial_context,
    )
    transformed["batch_revenue_summary"] = batch_revenue_summary
    transformed["estimated_profit"] = estimated_profit
    # Vaccination due status is intentionally omitted until its business rule is approved.
    return transformed, feed_summary, expense_summary, farm_expense_summary


def validate_summaries(
    feed_rows: list[dict[str, str]],
    expense_rows: list[dict[str, str]],
    feed_summary: list[dict[str, str]],
    expense_summary: list[dict[str, str]],
    farm_expense_summary: list[dict[str, str]],
) -> list[str]:
    errors: list[str] = []
    expected_feed: defaultdict[str, Decimal] = defaultdict(Decimal)
    for row in feed_rows:
        expected_feed[row["batch_id"]] += Decimal(row["quantity_kg"])
    observed_feed = {row["batch_id"]: Decimal(row["total_feed_kg"]) for row in feed_summary}
    if dict(expected_feed) != observed_feed:
        errors.append("feed_summary totals do not match accepted feed detail")

    expected_expense: defaultdict[str, Decimal] = defaultdict(Decimal)
    expected_farm_expense: defaultdict[str, Decimal] = defaultdict(Decimal)
    expected_farm_count: defaultdict[str, int] = defaultdict(int)
    for row in expense_rows:
        batch_id = row.get("batch_id", "").strip()
        if batch_id:
            expected_expense[batch_id] += Decimal(row["amount"])
        else:
            expense_type = row["expense_type"]
            expected_farm_expense[expense_type] += Decimal(row["amount"])
            expected_farm_count[expense_type] += 1
    observed_expense = {row["batch_id"]: Decimal(row["total_expense"]) for row in expense_summary}
    if dict(expected_expense) != observed_expense:
        errors.append("expense_summary totals do not match accepted expense detail")
    observed_farm_expense = {
        row["expense_type"]: (int(row["record_count"]), Decimal(row["total_expense"]))
        for row in farm_expense_summary
    }
    expected_farm = {
        key: (expected_farm_count[key], amount)
        for key, amount in expected_farm_expense.items()
    }
    if expected_farm != observed_farm_expense:
        errors.append("farm_expense_summary does not reconcile with farm-level expense detail")
    return errors
