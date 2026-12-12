"""Read-only dashboard data fetched through the Loading Supabase RPC."""
from __future__ import annotations

from typing import Any

from .contract import LoadError, safe_error
from .supabase_client import SupabaseApiClient, SupabaseApiError

DASHBOARD_TABLES = frozenset({
    "pig_batches", "feed_records", "vaccination_records", "expenses",
    "market_price_reports", "feed_summary", "expense_summary", "farm_expense_summary",
    "batch_revenue_summary", "estimated_profit",
})


def _empty_payload(status: str, message: str) -> dict[str, Any]:
    return {
        "database_status": status, "message": message, "latest_load": None,
        "data_run": None, "load_runs": [], "expense_summary": [],
        "farm_expense_summary": [], "feed_summary": [], "recent_expenses": [],
        "expenses_total_count": None, "recent_expenses_limit": 100,
        "batch_revenue_summary": [], "estimated_profit": None,
    }


def fetch_loading_dashboard_data(*, client: SupabaseApiClient | None = None) -> dict[str, Any]:
    """Read the dashboard's complete view model with one read-only RPC request."""
    try:
        api = client or SupabaseApiClient.from_env()
        result = api.rpc("pipeline_loading_dashboard", {}, read_only=True)
        if not isinstance(result, dict) or result.get("database_status") != "ready":
            return _empty_payload("error", "Loading dashboard RPC returned an invalid response.")
        return result
    except SupabaseApiError as exc:
        status = "not_configured" if exc.code in {"MISSING_API_URL", "MISSING_API_KEY"} else "unavailable"
        return _empty_payload(status, str(exc))
    except Exception:
        return _empty_payload("unavailable", "Could not read loading data from the Supabase API.")


def fetch_dashboard_table_page(
    table_name: str, *, page: int = 1, page_size: int = 25,
    client: SupabaseApiClient | None = None,
) -> dict[str, Any]:
    """Fetch a validated, read-only page from one allowlisted loaded dataset."""
    table = str(table_name or "").strip().lower()
    if table not in DASHBOARD_TABLES:
        raise LoadError("Dashboard table is not available", code="DASHBOARD_TABLE_NOT_ALLOWED")
    if isinstance(page, bool) or not isinstance(page, int) or page < 1:
        raise LoadError("Dashboard page must be a positive integer", code="DASHBOARD_PAGE_INVALID")
    if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 100:
        raise LoadError("Dashboard page size must be between 1 and 100", code="DASHBOARD_PAGE_SIZE_INVALID")
    api = client or SupabaseApiClient.from_env()
    try:
        result = api.rpc("pipeline_loading_dashboard_page", {
            "p_table_name": table, "p_page": page, "p_page_size": page_size,
        }, read_only=True)
    except SupabaseApiError as exc:
        raise LoadError(safe_error(exc), code=exc.code, retryable=exc.retryable) from exc
    if not isinstance(result, dict) or result.get("status") != "ready":
        raise LoadError("Dashboard page RPC returned an invalid response", code="DASHBOARD_PAGE_INVALID_RESPONSE")
    rows = result.get("rows")
    total_count = result.get("total_count")
    if (result.get("table_name") != table or result.get("page") != page
            or result.get("page_size") != page_size or not isinstance(rows, list)
            or any(not isinstance(row, dict) for row in rows)
            or type(total_count) is not int or total_count < 0):
        raise LoadError("Dashboard page RPC returned an invalid response", code="DASHBOARD_PAGE_INVALID_RESPONSE")
    return result


__all__ = ["DASHBOARD_TABLES", "_empty_payload", "fetch_dashboard_table_page", "fetch_loading_dashboard_data"]
