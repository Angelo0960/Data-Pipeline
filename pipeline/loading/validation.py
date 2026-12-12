"""Validation stage of the PostgreSQL loading pipeline."""
from __future__ import annotations
from .contract import *  # shared schemas, typed parsers, and safe error handling
from .mapping import _prepare_rows
from .contract import _window_value



def _read_json(path: Path, label: str) -> dict[str, Any]:
    try:
        result = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise LoadError(f"Cannot read {label}: {safe_error(exc)}") from exc
    if not isinstance(result, dict):
        raise LoadError(f"{label} must contain a JSON object")
    return result

def _validate_row_window(row: dict[str, str], metadata: dict[str, Any], table: str) -> None:
    for field in ("window_start", "window_end"):
        if _window_value(row.get(field), f"{table}.{field}") != _window_value(metadata.get(field), f"metadata.{field}"):
            raise LoadError(f"{table}: {field} does not match the approved transformation window")

def _validate_full_scope(context: dict[str, Any]) -> None:
    metadata = context["metadata"]
    run_id = context["pipeline_run_id"]
    tables = context["tables"]
    summaries = context["summaries"]
    window_start = _window_value(metadata.get("window_start"), "metadata.window_start")
    window_end = _window_value(metadata.get("window_end"), "metadata.window_end")
    # A full extraction has no lower boundary; the upper boundary is fixed.
    if window_end is None:
        raise LoadError("Transformation metadata must include window_end")
    if window_start is not None and window_start > window_end:
        raise LoadError("Transformation metadata reporting window is reversed")

    for table in SUMMARY_FILES:
        for row in summaries[table]:
            _validate_row_window(row, metadata, table)
    unique_keys = {
        "feed_summary": lambda row: (row["batch_id"].strip(), row["window_start"], row["window_end"]),
        "expense_summary": lambda row: (row["batch_id"].strip(), row["window_start"], row["window_end"]),
        "farm_expense_summary": lambda row: (row["expense_type"], row["window_start"], row["window_end"]),
        "batch_revenue_summary": lambda row: (str(_parse_uuid(row["batch_id"], "batch_revenue_summary.batch_id")),),
    }
    for table, key_for in unique_keys.items():
        keys = [key_for(row) for row in summaries[table]]
        if len(keys) != len(set(keys)):
            raise LoadError(f"{table}: duplicate summary keys")
    if len(summaries["estimated_profit"]) != 1:
        raise LoadError("estimated_profit must contain exactly one farm-level summary row")

    reports: dict[str, dict[str, str]] = {}
    for report in tables["market_price_reports"]:
        report_id = str(_parse_uuid(report["id"], "market_price_reports.id"))
        reports[report_id] = report
        minimum = _nonnegative_decimal(report.get("price_min", ""), "market_price_reports.price_min")
        maximum = _nonnegative_decimal(report.get("price_max", ""), "market_price_reports.price_max")
        if minimum is not None and maximum is not None and minimum > maximum:
            raise LoadError("market_price_reports: price_min exceeds price_max")
        for field in ("checked_at", "expires_at", "created_at"):
            if report.get(field, "").strip():
                _timestamp(report[field], f"market_price_reports.{field}")

    batches = {str(_parse_uuid(row["id"], "pig_batches.id")): row for row in tables["pig_batches"]}
    active_batches = {
        batch_id: row for batch_id, row in batches.items()
        if str(row.get("status", "")).strip().casefold() == "active"
    }
    revenue_rows = summaries["batch_revenue_summary"]
    revenue_by_batch = {
        str(_parse_uuid(row["batch_id"], "batch_revenue_summary.batch_id")): row
        for row in revenue_rows
    }
    if set(revenue_by_batch) != set(active_batches):
        raise LoadError("batch_revenue_summary must contain exactly one row per active batch")

    for batch_id, row in revenue_by_batch.items():
        if row["pipeline_run_id"] != run_id:
            raise LoadError("batch_revenue_summary pipeline_run_id does not match this bundle")
        batch = active_batches[batch_id]
        for summary_field, batch_field in (("batch_code", "batch_code"), ("batch_status", "status")):
            if row.get(summary_field, "").strip() != batch.get(batch_field, "").strip():
                raise LoadError(f"batch_revenue_summary {summary_field} does not match pig_batches")
        if _integer(row.get("active_pig_count", ""), "active_pig_count", required=True) != _integer(batch.get("pig_count", ""), "pig_count", required=True):
            raise LoadError("batch_revenue_summary active_pig_count does not match pig_batches")
        weight = _decimal(batch.get("current_weight", ""), "pig_batches.current_weight")
        if (_decimal(row.get("recorded_current_weight_kg", ""), "recorded_current_weight_kg") != weight
                or _decimal(row.get("total_batch_weight_kg", ""), "total_batch_weight_kg") != weight):
            raise LoadError("batch_revenue_summary weight does not match recorded total batch weight")
        if row.get("weight_basis") != "current_weight_is_total_batch_weight":
            raise LoadError("batch_revenue_summary has an unsupported weight basis")
        report = _reference_report(row, reports, "batch_revenue_summary")
        status = row.get("estimate_status", "")
        if status not in {"ESTIMATED", "PROVISIONAL", "UNAVAILABLE"}:
            raise LoadError("batch_revenue_summary has an invalid estimate_status")
        if status in {"ESTIMATED", "PROVISIONAL"}:
            if report is None:
                raise LoadError("eligible batch revenue must reference a market price report")
            total_weight = _required_nonnegative_decimal(row.get("total_batch_weight_kg", ""), "total_batch_weight_kg")
            price_min = _required_nonnegative_decimal(row.get("market_price_min_per_kg", ""), "market_price_min_per_kg")
            price_max = _required_nonnegative_decimal(row.get("market_price_max_per_kg", ""), "market_price_max_per_kg")
            if row.get("market_price_classification") != "liveweight_hog" or row.get("market_price_unit", "").replace(" ", "").upper() != "PHP/KG":
                raise LoadError("eligible batch revenue has an invalid market-price classification or unit")
            if row.get("estimated_revenue_min") != _money(total_weight * price_min):
                raise LoadError("batch revenue minimum does not equal total weight multiplied by price")
            if row.get("estimated_revenue_max") != _money(total_weight * price_max):
                raise LoadError("batch revenue maximum does not equal total weight multiplied by price")
        elif row.get("estimated_revenue_min", "").strip() or row.get("estimated_revenue_max", "").strip():
            raise LoadError("unavailable batch revenue must preserve blank estimates")

    profit = summaries["estimated_profit"][0]
    if profit["pipeline_run_id"] != run_id:
        raise LoadError("estimated_profit pipeline_run_id does not match this bundle")
    _reference_report(profit, reports, "estimated_profit")
    approval = str(metadata.get("financial_approval_status", "")).strip().upper()
    if approval not in {"APPROVED", "NOT_APPROVED"} or profit.get("approval_status", "").strip().upper() != approval:
        raise LoadError("Financial approval status is missing or does not match estimated_profit")
    if approval == "APPROVED" and (
        profit.get("financial_context_validation_status") != "VERIFIED"
        or profit.get("estimation_status") != "VERIFIED_COMPLETE"
    ):
        raise LoadError("Financial approval requires verified context and a complete estimate")
    if profit.get("currency") != SOURCE_EXPENSE_CURRENCY or not profit.get("currency_evidence", "").strip():
        raise LoadError("estimated_profit currency or currency evidence is invalid")
    if not profit.get("farm_location", "").strip() or not profit.get("farm_location_source", "").strip():
        raise LoadError("estimated_profit location provenance is required")

    eligible = [row for row in revenue_rows if row["estimate_status"] in {"ESTIMATED", "PROVISIONAL"}]
    expected_counts = (len(active_batches), len(eligible), len(active_batches) - len(eligible))
    actual_counts = tuple(_integer(profit[field], f"estimated_profit.{field}", required=True) for field in (
        "active_batch_count", "eligible_batch_count", "ineligible_batch_count",
    ))
    if actual_counts != expected_counts:
        raise LoadError("estimated_profit batch counts do not reconcile with batch_revenue_summary")
    expenses = tables["expenses"]
    total_expenses = sum((_required_nonnegative_decimal(row["amount"], "expenses.amount") for row in expenses), Decimal(0))
    if _integer(profit["expense_record_count"], "expense_record_count", required=True) != len(expenses):
        raise LoadError("estimated_profit expense_record_count does not reconcile with expenses")
    if profit.get("total_recorded_expenses") != _money(total_expenses):
        raise LoadError("estimated_profit total_recorded_expenses does not reconcile with expenses")
    dates = sorted(_required_date(row["expense_date"], "expenses.expense_date") for row in expenses)
    if dates and (profit.get("expense_observed_start_date") != dates[0].isoformat()
                  or profit.get("expense_observed_end_date") != dates[-1].isoformat()):
        raise LoadError("estimated_profit observed expense dates do not reconcile")
    if not dates and (profit.get("expense_observed_start_date", "").strip() or profit.get("expense_observed_end_date", "").strip()):
        raise LoadError("estimated_profit observed expense dates must be blank without expense rows")
    if eligible:
        revenue_min = sum((_required_nonnegative_decimal(row["estimated_revenue_min"], "estimated_revenue_min") for row in eligible), Decimal(0))
        revenue_max = sum((_required_nonnegative_decimal(row["estimated_revenue_max"], "estimated_revenue_max") for row in eligible), Decimal(0))
        expected = {
            "total_estimated_revenue_min": _money(revenue_min),
            "total_estimated_revenue_max": _money(revenue_max),
            "estimated_profit_min": _money(revenue_min - total_expenses),
            "estimated_profit_max": _money(revenue_max - total_expenses),
            "profit_margin_min_percent": _money((revenue_min - total_expenses) / revenue_min * Decimal(100)) if revenue_min else "",
            "profit_margin_max_percent": _money((revenue_max - total_expenses) / revenue_max * Decimal(100)) if revenue_max else "",
        }
        for field, value in expected.items():
            if profit.get(field, "") != value:
                raise LoadError(f"estimated_profit {field} does not reconcile with revenue and expenses")
    else:
        for field in ("total_estimated_revenue_min", "total_estimated_revenue_max", "estimated_profit_min", "estimated_profit_max", "profit_margin_min_percent", "profit_margin_max_percent"):
            if profit.get(field, "").strip():
                raise LoadError(f"estimated_profit {field} must remain unavailable without eligible revenue")

def _validate_summary_totals(
    tables: dict[str, list[dict[str, str]]], summaries: dict[str, list[dict[str, str]]],
) -> None:
    expected_feed: defaultdict[str, Decimal] = defaultdict(Decimal)
    expected_expense: defaultdict[str, Decimal] = defaultdict(Decimal)
    expected_farm: defaultdict[str, tuple[int, Decimal]] = defaultdict(lambda: (0, Decimal(0)))
    for row in tables["feed_records"]:
        expected_feed[row["batch_id"].strip()] += _decimal(row["quantity_kg"], "feed_records.quantity_kg", required=True) or Decimal(0)
    for row in tables["expenses"]:
        amount = _decimal(row["amount"], "expenses.amount", required=True) or Decimal(0)
        batch_id = row.get("batch_id", "").strip()
        if batch_id:
            expected_expense[batch_id] += amount
        else:
            count, total = expected_farm[row["expense_type"]]
            expected_farm[row["expense_type"]] = (count + 1, total + amount)
    observed_feed = {r["batch_id"].strip(): _decimal(r["total_feed_kg"], "feed_summary.total_feed_kg", required=True) for r in summaries["feed_summary"]}
    observed_expense = {r["batch_id"].strip(): _decimal(r["total_expense"], "expense_summary.total_expense", required=True) for r in summaries["expense_summary"]}
    observed_farm = {r["expense_type"]: (int(r["record_count"]), _decimal(r["total_expense"], "farm_expense_summary.total_expense", required=True)) for r in summaries["farm_expense_summary"]}
    if expected_feed != observed_feed:
        raise LoadError("feed_summary totals do not reconcile with detail rows")
    if expected_expense != observed_expense:
        raise LoadError("expense_summary totals do not reconcile with detail rows")
    if dict(expected_farm) != observed_farm:
        raise LoadError("farm_expense_summary does not reconcile with NULL-batch expense rows")

def inspect_approved_bundle(bundle_dir: Path) -> dict[str, Any]:
    bundle_dir = bundle_dir.resolve()
    metadata = _read_json(bundle_dir / "transformation_metadata.json", "transformation metadata")
    run_id = str(metadata.get("pipeline_run_id") or "").strip()
    transform_id = str(metadata.get("transformation_run_id") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", run_id) or ".." in run_id:
        raise LoadError("Transformation metadata has an invalid pipeline_run_id")
    if not transform_id or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", transform_id) or ".." in transform_id:
        raise LoadError("Transformation metadata has an invalid transformation_run_id")
    if bundle_dir.name != run_id:
        raise LoadError("Bundle folder name does not match transformation metadata pipeline_run_id")
    if metadata.get("handover_decision") != "APPROVED" or metadata.get("transformation_status") != "PASS":
        raise LoadError("Only PASS/APPROVED transformation bundles may be loaded")
    if int(metadata.get("quarantined_rows", -1)) != 0:
        raise LoadError("Transformation bundle contains quarantined rows and requires manual review")
    missing = [name for name in REQUIRED_OUTPUTS if not (bundle_dir / name).is_file()]
    if missing:
        raise LoadError("Bundle is incomplete: " + ", ".join(missing))

    log_rows, _ = _read_csv(bundle_dir / "transformation_log.csv", (
        "pipeline_run_id", "transformation_run_id", "transformation_status", "handover_decision",
    ))
    if len(log_rows) != 1:
        raise LoadError("transformation_log.csv must contain exactly one run record")
    log = log_rows[0]
    if (log["pipeline_run_id"] != run_id or log["transformation_run_id"] != transform_id
            or log["transformation_status"] != "PASS" or log["handover_decision"] != "APPROVED"):
        raise LoadError("Transformation log does not agree with the approved metadata")

    tables: dict[str, list[dict[str, str]]] = {}
    for table, columns in DETAIL_COLUMNS.items():
        rows, _ = _read_csv(bundle_dir / f"{table}_transformed.csv", columns)
        expected = metadata.get("counts", {}).get(table, {}).get("accepted_records")
        if expected is None:
            raise LoadError(f"{table}: accepted row count is missing from transformation metadata")
        if len(rows) != int(expected):
            raise LoadError(f"{table}: accepted row count does not match transformation metadata")
        ids = [_parse_uuid(row["id"], f"{table}.id") for row in rows]
        if len(ids) != len(set(ids)):
            raise LoadError(f"{table}: missing or duplicate primary key")
        tables[table] = rows
    market_rows, market_headers = _read_csv(
        bundle_dir / "market_price_reports_transformed.csv", MARKET_PRICE_REQUIRED_COLUMNS
    )
    if market_rows and not set(MARKET_PRICE_OPTIONAL_COLUMNS).issubset(market_headers):
        missing_fields = sorted(set(MARKET_PRICE_OPTIONAL_COLUMNS) - set(market_headers))
        raise LoadError("market_price_reports_transformed.csv is missing derived columns: " + ", ".join(missing_fields))
    expected_market_count = metadata.get("counts", {}).get("market_price_reports", {}).get("accepted_records")
    if expected_market_count is None or len(market_rows) != int(expected_market_count):
        raise LoadError("market_price_reports: accepted row count does not match transformation metadata")
    market_ids = [_parse_uuid(row["id"], "market_price_reports.id") for row in market_rows]
    if len(market_ids) != len(set(market_ids)):
        raise LoadError("market_price_reports: missing or duplicate primary key")
    tables["market_price_reports"] = market_rows
    batches = tables["pig_batches"]
    batch_ids = {str(_parse_uuid(row["id"], "pig_batches.id")) for row in batches}
    batch_codes = [row["batch_code"].strip() for row in batches]
    if any(not code for code in batch_codes) or len(batch_codes) != len(set(batch_codes)):
        raise LoadError("pig_batches: batch_code must be nonblank and unique after trimming")
    for table in ("feed_records", "vaccination_records", "expenses"):
        for row in tables[table]:
            batch_id = row.get("batch_id", "").strip()
            if batch_id:
                normalized_batch_id = str(_parse_uuid(batch_id, f"{table}.batch_id"))
                if normalized_batch_id not in batch_ids:
                    raise LoadError(f"{table}: batch_id does not reference a batch in this run")
            elif table != "expenses":
                raise LoadError(f"{table}: batch_id is required")

    summaries: dict[str, list[dict[str, str]]] = {}
    required_summary_cols = {
        "feed_summary": ("batch_id", "total_feed_kg", "pipeline_run_id", "window_start", "window_end"),
        "expense_summary": ("batch_id", "total_expense", "pipeline_run_id", "window_start", "window_end"),
        "farm_expense_summary": ("expense_type", "record_count", "total_expense", "pipeline_run_id", "window_start", "window_end"),
        "batch_revenue_summary": tuple(BATCH_REVENUE_COLUMNS),
        "estimated_profit": tuple(ESTIMATED_PROFIT_COLUMNS),
    }
    for name, filename in SUMMARY_FILES.items():
        rows, _ = _read_csv(bundle_dir / filename, required_summary_cols[name])
        if any(row["pipeline_run_id"] != run_id for row in rows):
            raise LoadError(f"{filename}: pipeline_run_id does not match this bundle")
        summaries[name] = rows
    summary_counts = metadata.get("summary_rows")
    if not isinstance(summary_counts, dict):
        raise LoadError("Transformation metadata is missing summary_rows counts")
    for name, rows in summaries.items():
        expected = summary_counts.get(name)
        if expected is None or len(rows) != int(expected):
            raise LoadError(f"{name}: row count does not match transformation metadata")
    _validate_summary_totals(tables, summaries)
    context = {
        "metadata": metadata, "pipeline_run_id": run_id,
        "transformation_run_id": transform_id, "tables": tables,
        "summaries": summaries, "bundle_dir": str(bundle_dir),
    }
    _validate_full_scope(context)
    context["prepared_rows"] = _prepare_rows(context)
    return context

def _read_csv(path: Path, required: tuple[str, ...] = ()) -> tuple[list[dict[str, str]], list[str]]:
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            headers = list(reader.fieldnames or [])
            if not headers:
                raise LoadError(f"{path.name}: CSV has no header")
            missing = sorted(set(required) - set(headers))
            if missing:
                raise LoadError(f"{path.name}: missing required columns: {', '.join(missing)}")
            rows = []
            for index, row in enumerate(reader, start=2):
                if None in row:
                    raise LoadError(f"{path.name} row {index}: more values than header columns")
                rows.append({str(key): value or "" for key, value in row.items() if key is not None})
            return rows, headers
    except (OSError, csv.Error) as exc:
        raise LoadError(f"Cannot read {path.name}: {safe_error(exc)}") from exc

def _publication_status(context: dict[str, Any]) -> str:
    metadata = context["metadata"]
    profit_rows = context["summaries"].get("estimated_profit", [])
    if (
        metadata.get("financial_approval_status") == "APPROVED"
        and metadata.get("handover_decision") == "APPROVED"
        and metadata.get("transformation_status") == "PASS"
        and len(profit_rows) == 1
        and profit_rows[0].get("approval_status") == "APPROVED"
    ):
        return "APPROVED"
    return "HOLD"

def _reference_report(row: dict[str, str], reports: dict[str, dict[str, str]], table: str) -> dict[str, str] | None:
    report_id = str(row.get("market_price_report_id", "")).strip()
    if not report_id:
        return None
    report = reports.get(str(_parse_uuid(report_id, f"{table}.market_price_report_id")))
    if report is None:
        raise LoadError(f"{table}: market_price_report_id does not reference this run")
    comparisons = {
        "market_price_report_date": report.get("reported_date", ""),
        "market_price_location": report.get("reported_location") or report.get("location", ""),
        "market_price_unit": report.get("price_unit", ""),
        "market_price_min_per_kg": report.get("price_min", ""),
        "market_price_max_per_kg": report.get("price_max", ""),
        "market_price_classification": report.get("price_classification", ""),
        "market_price_status": report.get("status", ""),
        "market_price_summary": report.get("summary", ""),
        "market_price_confidence": report.get("confidence", ""),
        "market_price_sources": report.get("sources", ""),
    }
    for field, expected in comparisons.items():
        if str(row.get(field, "")).strip() != str(expected or "").strip():
            raise LoadError(f"{table}: {field} does not match the referenced market report")
    return report

__all__ = [name for name in globals() if not name.startswith("__")]
