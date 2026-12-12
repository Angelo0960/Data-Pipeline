"""Regression tests for time-bounded financial price evidence."""
from __future__ import annotations

import os
import unittest
from datetime import datetime, timezone
from typing import Any
from unittest.mock import patch

from pipeline.transformation.business_rules import build_financial_estimates
from pipeline.transformation.cleaning import clean_records
from pipeline.transformation.standardize import SOURCE_COLUMNS


LOCATION = "Calaca City, Batangas, Philippines"
UTC = timezone.utc


class MarketPriceFreshnessTests(unittest.TestCase):
    def _estimate(
        self,
        *,
        window_end: str,
        as_of: datetime,
        checked_at: str = "2026-11-28T23:55:00Z",
        expires_at: str = "2026-11-29T00:30:00Z",
        price_min: str = "187.00",
        price_max: str = "190.00",
        price_unit: str = "PHP/kg",
        batch_weight: str = "180.00",
        expense_amount: str = "100.00",
        report_summary: str = "SYNTHETIC TEST ONLY: liveweight hog price range.",
        financial_context: dict[str, Any] | None = None,
        additional_reports: list[dict[str, str]] | None = None,
    ) -> tuple[list[dict[str, str]], dict[str, str], dict[str, Any], dict[str, str]]:
        batches = [{
            "id": "44d8627f-56e4-5734-b6c3-7a40edd3ed12",
            "batch_code": "DEMO-001",
            "pig_count": "6",
            "current_weight": batch_weight,
            "status": "Active",
        }]
        expenses = [{
            "id": "8f03ba3f-8e6c-4f37-9a35-018e3cda67c4",
            "batch_id": "44d8627f-56e4-5734-b6c3-7a40edd3ed12",
            "expense_type": "Feed",
            "amount": expense_amount,
            "expense_date": "2026-11-05",
        }]
        report = {
            "id": "9d3bd000-52bf-4f6f-b71e-0bc954ae1c14",
            "location": LOCATION,
            "price_min": price_min,
            "price_max": price_max,
            "price_unit": price_unit,
            "reported_date": "2026-11-28",
            "reported_location": LOCATION,
            "summary": report_summary,
            "confidence": "High",
            "sources": "[]",
            "checked_at": checked_at,
            "expires_at": expires_at,
            "status": "success",
            "error_message": "",
            "created_at": "2026-11-28T23:55:00Z",
        }
        context: dict[str, Any] = financial_context if financial_context is not None else {
            "test_fixture": True,
            "provenance": "synthetic_test_fixture",
            "fixture_name": "market_price_freshness_regression",
            "reporting_period_start": "2026-10-01",
            "reporting_period_end": "2026-11-30",
            "expense_coverage_complete": True,
            "expense_record_count": 1,
            "expense_total": "100.00",
            "expense_scope": "ALL_EXPENSES_FOR_DECLARED_REPORTING_PERIOD",
            "currency": "PHP",
            "farm_location": LOCATION,
            "farm_location_verified": True,
            "weight_semantics": "current_weight_is_total_batch_weight",
            "expense_basis": "Complete controlled synthetic expense ledger.",
            "market_price_provenance": "synthetic_test_only",
        }
        with patch.dict(os.environ, {"PIPELINE_FARM_LOCATION": LOCATION}):
            batch_rows, profit_rows, summary = build_financial_estimates(
                batches,
                expenses,
                [report, *(additional_reports or [])],
                "TEST_MARKET_PRICE_FRESHNESS",
                "2026-10-01T00:00:00Z",
                window_end,
                as_of=as_of,
                financial_context=context,
            )
        return batch_rows, profit_rows[0], summary, report

    def test_midnight_rollover_keeps_unexpired_cache_active(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        batches, profit, _, report = self._estimate(
            window_end="2026-11-29T08:10:00+08:00",
            as_of=as_of,
            checked_at="2026-11-28T23:55:00Z",
            expires_at="2026-11-29T00:30:00Z",
        )
        self.assertEqual(report["price_cache_status"], "ACTIVE")
        self.assertEqual(batches[0]["estimate_status"], "ESTIMATED")
        self.assertEqual(profit["approval_status"], "APPROVED")
        self.assertNotIn("historical_or_cache_expired_market_price_used_provisionally", profit["quality_indicators"])
        self.assertNotIn("market_price_report_date_precedes_transformation_date", profit["quality_indicators"])

    def test_active_previous_day_report_is_not_provisional(self):
        as_of = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
        batches, profit, _, report = self._estimate(
            window_end="2026-11-29T12:00:00Z",
            as_of=as_of,
            checked_at="2026-11-28T08:00:00Z",
            expires_at="2026-11-29T23:00:00Z",
        )
        self.assertEqual(report["price_cache_status"], "ACTIVE")
        self.assertEqual(profit["market_price_age_days"], "1")
        self.assertEqual(batches[0]["estimate_status"], "ESTIMATED")
        self.assertEqual(profit["approval_status"], "APPROVED")
        self.assertNotIn("historical_or_cache_expired_market_price_used_provisionally", profit["quality_indicators"])
        self.assertNotIn("market_price_report_date_precedes_transformation_date", profit["quality_indicators"])

    def test_newer_valid_liveweight_price_wins_over_older_and_retail_reports(self):
        as_of = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
        newer_liveweight = {
            "id": "a2b483b9-83d5-52c6-8b0a-739baf06c500",
            "location": LOCATION,
            "price_min": "120.00",
            "price_max": "130.00",
            "price_unit": "PHP/kg",
            "reported_date": "2026-11-29",
            "reported_location": LOCATION,
            "summary": "SYNTHETIC TEST ONLY: liveweight hog price.",
            "confidence": "High",
            "sources": "[]",
            "checked_at": "2026-11-29T00:05:00Z",
            "expires_at": "2026-11-29T23:00:00Z",
            "status": "success",
            "error_message": "",
            "created_at": "2026-11-29T00:05:00Z",
        }
        newer_retail = {
            **newer_liveweight,
            "id": "af779409-225b-57c3-8f18-773b110e6511",
            "price_min": "900.00",
            "price_max": "900.00",
            "summary": "Retail pork price for Calaca City, Batangas.",
            "checked_at": "2026-11-29T00:10:00Z",
            "created_at": "2026-11-29T00:10:00Z",
        }
        batches, profit, _, report = self._estimate(
            window_end="2026-11-29T12:00:00Z",
            as_of=as_of,
            additional_reports=[newer_liveweight, newer_retail],
        )
        self.assertEqual(batches[0]["market_price_report_id"], newer_liveweight["id"])
        self.assertEqual(batches[0]["estimated_revenue_min"], "21600.00")
        self.assertEqual(batches[0]["estimated_revenue_max"], "23400.00")
        self.assertEqual(profit["approval_status"], "APPROVED")

    def test_genuinely_expired_price_stays_provisional_and_unapproved(self):
        as_of = datetime(2026, 11, 30, 0, 15, tzinfo=UTC)
        batches, profit, _, report = self._estimate(
            window_end="2026-11-30T00:15:00Z",
            as_of=as_of,
            checked_at="2026-11-28T23:55:00Z",
            expires_at="2026-11-29T00:30:00Z",
        )
        self.assertEqual(report["price_cache_status"], "EXPIRED")
        self.assertEqual(batches[0]["estimate_status"], "PROVISIONAL")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")
        self.assertIn("market_price_report_cache_expired_refresh_due", profit["quality_indicators"])

    def test_synthetic_fixture_uses_window_end_independent_of_execution_time(self):
        reference = "2026-11-29T00:10:00Z"
        early = self._estimate(
            window_end=reference,
            as_of=datetime(2026, 11, 28, 23, 50, tzinfo=UTC),
            checked_at="2026-11-29T00:05:00Z",
            expires_at="2026-11-29T00:30:00Z",
        )
        late = self._estimate(
            window_end=reference,
            as_of=datetime(2030, 5, 1, 12, 0, tzinfo=UTC),
            checked_at="2026-11-29T00:05:00Z",
            expires_at="2026-11-29T00:30:00Z",
        )
        self.assertEqual(early[2]["evaluated_at"], late[2]["evaluated_at"])
        self.assertEqual(early[3]["price_eligibility_reason"], late[3]["price_eligibility_reason"])
        self.assertEqual(early[1]["market_price_cache_status"], "ACTIVE")
        self.assertEqual(early[1]["approval_status"], "APPROVED")
        self.assertEqual(early[1]["estimated_profit_min"], late[1]["estimated_profit_min"])

    def test_expiration_must_follow_the_cache_check_timestamp(self):
        as_of = datetime(2026, 11, 29, 0, 20, tzinfo=UTC)
        _, profit, _, report = self._estimate(
            window_end="2026-11-29T00:20:00Z",
            as_of=as_of,
            checked_at="2026-11-29T00:10:00Z",
            expires_at="2026-11-29T00:05:00Z",
        )
        self.assertEqual(report["price_eligibility_reason"], "expiry_not_after_checked_at")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")

    def test_invalid_price_bounds_are_not_approved(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        batches, profit, _, report = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            price_min="190.00",
            price_max="187.00",
        )
        self.assertNotEqual(report["price_eligibility_reason"], "eligible_valid_liveweight_hog_report")
        self.assertEqual(batches[0]["estimate_status"], "UNAVAILABLE")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")

    def test_invalid_market_price_rows_remain_quarantined(self):
        base = {
            "id": "9d3bd000-52bf-4f6f-b71e-0bc954ae1c14",
            "location": LOCATION,
            "price_min": "187.00",
            "price_max": "190.00",
            "price_unit": "PHP/KG",
            "reported_date": "2026-11-28",
            "reported_location": LOCATION,
            "summary": "Synthetic test only: liveweight hog price.",
            "confidence": "High",
            "sources": "[]",
            "checked_at": "2026-11-28T23:55:00Z",
            "expires_at": "2026-11-29T00:30:00Z",
            "status": "success",
            "error_message": "",
            "created_at": "2026-11-28T23:55:00Z",
        }
        bad_date = {**base, "reported_date": "2026-02-30"}
        bad_price = {**base, "id": "a2b483b9-83d5-52c6-8b0a-739baf06c500", "price_min": "-1.00"}
        raw = {table: [] for table in SOURCE_COLUMNS}
        raw["market_price_reports"] = [bad_date, bad_price]
        headers = {table: list(columns) for table, columns in SOURCE_COLUMNS.items()}

        accepted, quarantine, _, _, _ = clean_records(
            raw,
            headers,
            "TEST_INVALID_MARKET_PRICE_ROWS",
            "2026-10-01T00:00:00Z",
            "2026-11-29T00:10:00Z",
        )

        self.assertEqual(accepted["market_price_reports"], [])
        self.assertEqual(len(quarantine), 2)
        self.assertTrue(all(row["table_name"] == "market_price_reports" for row in quarantine))

    def test_missing_valid_price_keeps_batch_revenue_unavailable(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        batches, profit, _, _ = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            price_unit="PHP/TONNE",
        )
        self.assertEqual(batches[0]["estimate_status"], "UNAVAILABLE")
        self.assertEqual(batches[0]["estimated_revenue_min"], "")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")

    def test_zero_revenue_does_not_divide_by_zero_for_margin(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        _, profit, _, _ = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            price_min="0.00",
            price_max="0.00",
            batch_weight="0.00",
        )
        self.assertEqual(profit["total_estimated_revenue_min"], "0.00")
        self.assertEqual(profit["profit_margin_min_percent"], "")
        self.assertIn("zero_revenue", profit["quality_indicators"])

    def test_negative_profit_is_preserved_without_verified_expense_evidence(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        _, profit, _, _ = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            price_min="100.00",
            price_max="100.00",
            batch_weight="1.00",
            expense_amount="150.00",
            financial_context={},
        )
        self.assertEqual(profit["estimated_profit_min"], "-50.00")
        self.assertEqual(profit["profit_margin_min_percent"], "-50.00")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")
        self.assertIn("financial_context_validation_status", profit)

    def test_retail_price_is_not_used_as_liveweight_hog_price(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        batches, profit, _, report = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            report_summary="Retail pork price for Calaca City, Batangas.",
        )
        self.assertEqual(report["price_classification"], "retail_pork")
        self.assertEqual(batches[0]["estimate_status"], "UNAVAILABLE")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")

    def test_missing_financial_context_does_not_approve_active_price(self):
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        _, profit, _, report = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            financial_context={},
        )
        self.assertEqual(report["price_cache_status"], "ACTIVE")
        self.assertEqual(profit["financial_context_validation_status"], "UNVERIFIED")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")

    def test_incomplete_expense_coverage_does_not_approve_active_price(self):
        context = {
            "test_fixture": True,
            "provenance": "synthetic_test_fixture",
            "fixture_name": "incomplete_expenses",
            "reporting_period_start": "2026-10-01",
            "reporting_period_end": "2026-11-30",
            "expense_coverage_complete": False,
            "expense_record_count": 1,
            "expense_total": "100.00",
            "expense_scope": "ALL_EXPENSES_FOR_DECLARED_REPORTING_PERIOD",
            "currency": "PHP",
            "farm_location": LOCATION,
            "farm_location_verified": True,
            "weight_semantics": "current_weight_is_total_batch_weight",
            "expense_basis": "Incomplete controlled expense ledger.",
            "market_price_provenance": "synthetic_test_only",
        }
        as_of = datetime(2026, 11, 29, 0, 10, tzinfo=UTC)
        _, profit, _, report = self._estimate(
            window_end="2026-11-29T00:10:00Z",
            as_of=as_of,
            financial_context=context,
        )
        self.assertEqual(report["price_cache_status"], "ACTIVE")
        self.assertEqual(profit["financial_context_validation_status"], "UNVERIFIED")
        self.assertEqual(profit["approval_status"], "NOT_APPROVED")


if __name__ == "__main__":
    unittest.main()
