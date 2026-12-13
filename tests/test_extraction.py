# Author: Isabella Grace M. Elola
# Date: 2026-13-12
# Test Suite: Extraction
# Description: Unit tests for extraction retrieval, completeness, consistency, successful validation, and empty source handling.

from __future__ import annotations

import copy
import unittest
from datetime import datetime, timezone
from typing import cast
from unittest.mock import patch

from pipeline.extraction.extraction import TABLES, extract_table
from pipeline.extraction.validation import validate_extraction

from tests.fixtures import valid_records


WINDOW_START = datetime(2026, 11, 28, tzinfo=timezone.utc)
WINDOW_END = datetime(2026, 11, 30, tzinfo=timezone.utc)
ALLOWABLE_MISSING_REQUIRED_VALUES = 0  # Documented zero-tolerance policy
DECLARED_COLUMNS = {name: list(columns) for name, columns in TABLES.items()}


class ExtractionTests(unittest.TestCase):
    # E-TC01 — Successful Data Retrieval
    def test_E_TC01_successful_data_retrieval_preserves_all_source_records(self):
        """Mock retrieval returns every expected row unchanged, without validation."""
        expected_records = [
            {"id": "record-1", "notes": "original value", "amount": "10.50"},
            {"id": "record-2", "notes": "", "amount": None},
        ]
        source_response = copy.deepcopy(expected_records)
        original_response = copy.deepcopy(source_response)

        with patch(
            "pipeline.extraction.extraction.request_json", return_value=source_response
        ) as request:
            extracted = extract_table(
                "https://unit-test.invalid", "test-key", "expenses", None, WINDOW_END, 10
            )

        self.assertEqual(extracted, expected_records)
        self.assertEqual(source_response, original_response)
        request.assert_called_once()

    # E-TC02 — Data Completeness Validation
    def test_E_TC02_zero_missing_required_values_passes_completeness(self):
        """A valid report has zero missing documented required values and passes."""
        records = valid_records()
        expected_missing_values = []

        result = validate_extraction(
            records,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
            declared_columns=DECLARED_COLUMNS,
        )

        self.assertEqual(
            result["tables"]["market_price_reports"]["missing_required_values"],
            expected_missing_values,
        )
        self.assertEqual(result["validation_result"], "PASS")

    def test_E_TC02_missing_null_and_empty_required_values_fail(self):
        """Missing keys, None, empty, and whitespace values exceed the zero allowable missing-value threshold."""
        cases = (
            ("missing key", "missing"),
            ("NULL value", None),
            ("empty value", ""),
            ("whitespace-only value", "   "),
        )
        expected_failure = (
            "market_price_reports[0]: missing required value for status"
        )

        for case_name, value in cases:
            with self.subTest(case=case_name):
                records = valid_records()
                report = cast(dict[str, object], records["market_price_reports"][0])
                if value == "missing":
                    report.pop("status")
                else:
                    report["status"] = value

                result = validate_extraction(
                    records,
                    window_start=WINDOW_START,
                    window_end=WINDOW_END,
                    declared_columns=DECLARED_COLUMNS,
                )

                self.assertEqual(result["validation_result"], "FAIL")
                self.assertIn(expected_failure, result["failures"])
                self.assertEqual(
                    result["tables"]["market_price_reports"]["missing_required_values"],
                    [expected_failure],
                )

    def test_E_TC02_multiple_missing_required_values_are_reported(self):
        """Three missing required values exceed the zero allowable threshold."""
        records = valid_records()
        report = records["market_price_reports"][0]
        report["location"] = ""
        report["summary"] = None
        report["status"] = "   "
        expected_failures = [
            "market_price_reports[0]: missing required value for location",
            "market_price_reports[0]: missing required value for summary",
            "market_price_reports[0]: missing required value for status",
        ]

        result = validate_extraction(
            records,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
            declared_columns=DECLARED_COLUMNS,
        )

        self.assertEqual(result["validation_result"], "FAIL")
        self.assertCountEqual(
            result["tables"]["market_price_reports"]["missing_required_values"],
            expected_failures,
        )
        for failure in expected_failures:
            self.assertIn(failure, result["failures"])

    def test_E_TC02_missing_null_and_empty_primary_ids_fail(self):
        """Missing, NULL, and empty required identifiers are counted as missing."""
        cases = (("missing key", "missing"), ("NULL value", None), ("empty value", ""))
        expected_failure = "pig_batches: 1 record(s) missing id"

        for case_name, value in cases:
            with self.subTest(case=case_name):
                records = valid_records()
                batch = cast(dict[str, object], records["pig_batches"][0])
                if value == "missing":
                    batch.pop("id")
                else:
                    batch["id"] = value

                result = validate_extraction(
                    records,
                    window_start=WINDOW_START,
                    window_end=WINDOW_END,
                    declared_columns=DECLARED_COLUMNS,
                )

                self.assertEqual(result["validation_result"], "FAIL")
                self.assertIn(expected_failure, result["failures"])
                self.assertFalse(result["tables"]["pig_batches"]["ids_present"])

    def test_E_TC02_documented_threshold_and_handover(self):
        """Equal to zero passes; one or three missing required values fail."""
        cases = (
            ("equal", {}, 0, "PASS", "APPROVED"),
            ("missing", {"status": None}, 1, "FAIL", "REJECTED"),
            ("multiple", {"location": "", "summary": None, "status": " "}, 3, "FAIL", "REJECTED"),
        )
        for name, changes, expected_count, expected_status, expected_decision in cases:
            with self.subTest(case=name):
                records = valid_records()
                records["market_price_reports"][0].update(changes)
                result = validate_extraction(records, window_start=WINDOW_START,
                    window_end=WINDOW_END, declared_columns=DECLARED_COLUMNS)
                table = result["tables"]["market_price_reports"]
                findings = table["missing_required_values"]
                self.assertEqual(len(findings), expected_count)
                self.assertCountEqual(findings, [
                    f"market_price_reports[0]: missing required value for {field}"
                    for field in changes
                ])
                self.assertEqual(len(findings) > ALLOWABLE_MISSING_REQUIRED_VALUES,
                                 expected_status == "FAIL")
                self.assertEqual(table["validation_result"], expected_status)
                self.assertEqual(result["validation_result"], expected_status)
                self.assertEqual(result["handover_decision"], expected_decision)
                self.assertEqual(result["transformation_allowed"], expected_status == "PASS")
                for finding in findings:
                    self.assertIn(finding, result["failures"])

    def test_E_TC02_null_optional_expense_batch_id_passes(self):
        """NULL expense batch_id denotes a farm-level expense, not missing required data."""
        records = valid_records()
        records["expenses"][1]["batch_id"] = None
        result = validate_extraction(records, window_start=WINDOW_START,
            window_end=WINDOW_END, declared_columns=DECLARED_COLUMNS)
        self.assertEqual(result["tables"]["expenses"]["missing_required_values"], [])
        self.assertEqual(result["validation_result"], "PASS")
        self.assertEqual(result["handover_decision"], "APPROVED")

    # Additional extraction regression — record-count reconciliation
    def test_record_count_mismatch_is_reported(self):
        """API, extracted, and CSV counts must agree for every source table."""
        records = valid_records()
        actual_counts = {table: len(rows) for table, rows in records.items()}
        expected_api_counts = dict(actual_counts)
        expected_api_counts["market_price_reports"] += 1
        expected_failure = (
            "market_price_reports: API, extracted, and CSV record counts do not match"
        )

        result = validate_extraction(
            records,
            api_counts=expected_api_counts,
            extracted_counts=actual_counts,
            csv_counts=actual_counts,
            declared_columns=DECLARED_COLUMNS,
        )

        self.assertEqual(result["validation_result"], "FAIL")
        self.assertIn(expected_failure, result["failures"])

    # E-TC03 — Data Consistency Validation
    def test_E_TC03_date_text_in_identifier_is_rejected(self):
        """A date string in a UUID id is identified as an inconsistent record."""
        records = valid_records()
        records["pig_batches"][0]["id"] = "2026-11-29"
        expected_failure = "pig_batches[0]: invalid id"

        result = validate_extraction(
            records,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
            declared_columns=DECLARED_COLUMNS,
        )
        self.assertEqual(result["validation_result"], "FAIL")
        self.assertIn(expected_failure, result["failures"])

    # E-TC04 — Successful Extraction with Valid Data
    def test_E_TC04_valid_complete_consistent_dataset_passes_all_extraction_checks(self):
        """A valid fixture passes every table check with no rejected records."""
        expected_tables = set(TABLES)
        result = validate_extraction(
            valid_records(),
            window_start=WINDOW_START,
            window_end=WINDOW_END,
            declared_columns=DECLARED_COLUMNS,
        )
        self.assertEqual(result["validation_result"], "PASS")
        self.assertEqual(result["handover_decision"], "APPROVED")
        self.assertEqual(result["failures"], [])
        self.assertEqual(result["warnings"], [])
        self.assertEqual(set(result["tables"]), expected_tables)
        for table_result in result["tables"].values():
            self.assertEqual(table_result["validation_result"], "PASS")
            self.assertEqual(table_result["failures"], [])
            self.assertEqual(table_result["records_rejected"], 0)

    # E-TC05 — Empty Source Data Validation
    def test_E_TC05_empty_incremental_api_responses_are_valid_with_matching_schema_and_counts(self):
        """Successful empty API pages are valid when the incremental window has no rows."""
        expected_records = {table: [] for table in TABLES}
        expected_counts = {table: 0 for table in TABLES}

        with patch(
            "pipeline.extraction.extraction.request_json", return_value=[]
        ) as request:
            extracted_records = {
                table: extract_table(
                    "https://unit-test.invalid",
                    "test-key",
                    table,
                    WINDOW_START,
                    WINDOW_END,
                    10,
                )
                for table in TABLES
            }

        self.assertEqual(extracted_records, expected_records)
        self.assertEqual(request.call_count, len(TABLES))

        result = validate_extraction(
            extracted_records,
            window_start=WINDOW_START,
            window_end=WINDOW_END,
            api_counts=expected_counts,
            extracted_counts=expected_counts,
            csv_counts=expected_counts,
            declared_columns=DECLARED_COLUMNS,
        )

        self.assertEqual(result["validation_result"], "PASS")
        self.assertEqual(result["handover_decision"], "APPROVED")
        self.assertEqual(result["failures"], [])
        for table_result in result["tables"].values():
            self.assertEqual(table_result["records_read"], 0)
            self.assertEqual(table_result["counts"], {
                "api_records": 0,
                "extracted_records": 0,
                "csv_rows": 0,
            })

    # Additional extraction regression — orphaned child records
    def test_E_TC05_missing_parent_records_with_child_records_are_rejected(self):
        """Empty parent data is rejected when a child row references a missing batch."""
        records = {table: [] for table in TABLES}
        records["feed_records"] = [{
            "id": "8f03ba3f-8e6c-4f37-9a35-018e3cda67c4",
            "batch_id": "44d8627f-56e4-5734-b6c3-7a40edd3ed12",
            "feed_type": "Pellets", "quantity_kg": "2.50",
            "feeding_date": "2026-11-29", "feeding_time": "08:30:00",
            "notes": "", "created_at": "2026-11-29T12:00:00Z",
        }]
        result = validate_extraction(
            records,
            declared_columns=DECLARED_COLUMNS,
            api_counts={table: len(rows) for table, rows in records.items()},
            extracted_counts={table: len(rows) for table, rows in records.items()},
        )
        expected_failure = "feed_records[0]: batch_id does not reference pig_batches.id"
        self.assertEqual(result["validation_result"], "FAIL")
        self.assertIn(expected_failure, result["failures"])


if __name__ == "__main__":
    unittest.main()
