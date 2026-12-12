# Author: Mark Angelo G. Patal and Yhuan Domingo
# Date: 2026-12-13
# Test Suite: Loading
# Description: Unit tests for the Loading functions of the PrepAPig ETL pipeline.

from __future__ import annotations

import copy
import csv
import json
import shutil
import tempfile
import unittest
from argparse import Namespace
from contextlib import redirect_stdout
from datetime import datetime, timezone
from decimal import Decimal
from io import StringIO
from pathlib import Path
from typing import Any
from uuid import UUID
from unittest.mock import Mock, patch

from pipeline.loading.contract import LoadError, TARGET_COLUMNS, DATASET_IDENTITY_COLUMNS
from pipeline.loading.mapping import _detail_values, _prepare_rows
from pipeline.loading.orchestrate import load_approved_bundle
from pipeline.loading.persistence import build_rpc_payload, persist_bundle
from pipeline.loading.policy import check_duration
from pipeline.loading.preflight import _expected_column_type, schema_contract
from pipeline.loading.supabase_client import HttpResponse, SupabaseApiClient, SupabaseApiError
from pipeline.loading.validation import inspect_approved_bundle
from pipeline.transformation.transform import transform
from tests.fixtures import (
    BATCH_EXPENSE_ID, BATCH_ID, FARM_EXPENSE_ID, FEED_ID, PRICE_ID, VACCINE_ID,
    make_transformed_bundle, valid_records, write_extraction_bundle,
)

EXPECTED_DATASETS = {
    "pig_batches", "feed_records", "vaccination_records", "expenses",
    "market_price_reports", "feed_summary", "expense_summary", "farm_expense_summary",
    "batch_revenue_summary", "estimated_profit",
}
FIXED_TRANSFORM_TIME = datetime(2026, 12, 12, 23, 59, 59, tzinfo=timezone.utc)
EXPECTED_RECORDS = {
    "pig_batches": [{
        "id": BATCH_ID, "batch_code": "SQA-001", "pig_count": 6,
        "breed": "Duroc", "status": "Active",
        "created_at": "2026-11-29T12:00:00+00:00",
        "start_weight": "25.00", "current_weight": "180.00",
        "date_acquired": "2026-11-01", "weight_change": "155.00",
    }],
    "feed_records": [{
        "id": FEED_ID, "batch_id": BATCH_ID, "feed_type": "Pellets",
        "quantity_kg": "2.50", "feeding_date": "2026-11-29",
        "feeding_time": "08:30:00", "notes": None,
        "created_at": "2026-11-29T12:00:00+00:00",
    }],
    "vaccination_records": [{
        "id": VACCINE_ID, "batch_id": BATCH_ID, "vaccine_name": "Routine",
        "vaccination_date": "2026-11-15", "next_due_date": None,
        "administered_by": None, "dosage": None, "notes": None,
        "status": "Completed", "created_at": "2026-11-29T12:00:00+00:00",
    }],
    "expenses": [
        {"id": BATCH_EXPENSE_ID, "batch_id": BATCH_ID, "expense_type": "Feed",
         "amount": "10.50", "expense_date": "2026-11-29", "description": "Batch feed",
         "created_at": "2026-11-29T12:00:00+00:00"},
        {"id": FARM_EXPENSE_ID, "batch_id": None, "expense_type": "Utilities",
         "amount": "5.00", "expense_date": "2026-11-29", "description": "Farm utility",
         "created_at": "2026-11-29T12:00:00+00:00"},
    ],
    "market_price_reports": [{
        "location": "Calaca City, Batangas, Philippines",
        "id": PRICE_ID, "price_min": "187.00", "price_max": "190.00",
        "price_unit": "PHP/KG", "reported_date": "2026-11-29",
        "reported_location": "Calaca City, Batangas, Philippines",
        "summary": "SYNTHETIC TEST ONLY: liveweight hog price range.",
        "confidence": "High", "sources": "[]",
        "checked_at": "2026-11-29T12:00:00+00:00",
        "expires_at": "2026-11-30T12:00:00+00:00", "status": "success",
        "error_message": None, "created_at": "2026-11-29T12:00:00+00:00",
        "price_classification": "liveweight_hog",
        "classification_evidence": "SYNTHETIC TEST ONLY: liveweight hog price range.",
        "classification_source": "summary",
        "price_eligibility_reason": "eligible_valid_liveweight_hog_report",
        "price_eligible": True, "price_cache_status": "EXPIRED", "price_age_days": 13,
        "farm_location_match_status": "MATCHED_CONFIGURED_FARM_LOCATION",
        "price_selected_for_estimate": True,
        "price_selection_reason": "selected_latest_valid_reported_price_for_configured_location",
    }],
    "feed_summary": [{
        "batch_id": BATCH_ID, "total_feed_kg": "2.50",
        "window_start": "2026-11-28T00:00:00Z", "window_end": "2026-11-29T23:59:59Z",
    }],
    "expense_summary": [{
        "batch_id": BATCH_ID, "total_expense": "10.50",
        "window_start": "2026-11-28T00:00:00Z", "window_end": "2026-11-29T23:59:59Z",
    }],
    "farm_expense_summary": [{
        "expense_type": "Utilities", "record_count": 1, "total_expense": "5.00",
        "window_start": "2026-11-28T00:00:00Z", "window_end": "2026-11-29T23:59:59Z",
    }],
    "batch_revenue_summary": [{
        "batch_id": BATCH_ID, "batch_code": "SQA-001", "active_pig_count": 6,
        "batch_status": "Active", "estimate_status": "PROVISIONAL",
        "recorded_current_weight_kg": "180.00",
        "weight_basis": "current_weight_is_total_batch_weight",
        "total_batch_weight_kg": "180.00", "estimated_revenue_min": "33660.00",
        "estimated_revenue_max": "34200.00",
        "farm_location": "Calaca City, Batangas, Philippines",
        "farm_location_source": "PrepAPig backend/config/constants.js DEFAULT_LOCATION",
        "location_match_status": "MATCHED_CONFIGURED_FARM_LOCATION",
        "market_price_age_days": 13, "market_price_cache_status": "EXPIRED",
        "market_price_classification": "liveweight_hog",
        "market_price_confidence": "High",
        "market_price_location": "Calaca City, Batangas, Philippines",
        "market_price_max_per_kg": "190.00", "market_price_min_per_kg": "187.00",
        "market_price_report_date": "2026-11-29", "market_price_report_id": PRICE_ID,
        "market_price_sources": "[]", "market_price_status": "success",
        "market_price_summary": "SYNTHETIC TEST ONLY: liveweight hog price range.",
        "market_price_unit": "PHP/KG",
        "quality_indicators": "current_weight_verified_as_total_batch_weight;market_report_location_matches_source_configuration;market_price_cache_expired_refresh_due;farm_location_uses_application_market_default_not_batch_address",
        "window_start": "2026-11-28T00:00:00+00:00",
        "window_end": "2026-11-29T23:59:59+00:00",
    }],
    "estimated_profit": [{
        "currency": "PHP", "currency_evidence": "PrepAPig financial UI renders monetary amounts with the Philippine-peso symbol (₱); the source expenses.amount column is numeric and has no currency column.",
        "active_batch_count": 1, "eligible_batch_count": 1, "ineligible_batch_count": 0,
        "total_recorded_expenses": "15.50", "expense_record_count": 2,
        "expense_scope": "ALL_ACCEPTED_EXPENSES_IN_EXTRACTION_UNSCOPED",
        "expense_coverage_status": "UNVERIFIED_REPORTING_PERIOD_NOT_IN_SOURCE_SCHEMA",
        "financial_context_validation_status": "UNVERIFIED",
        "estimation_status": "PROVISIONAL_REVIEW_REQUIRED", "approval_status": "NOT_APPROVED",
        "quality_indicators": "historical_or_cache_expired_market_price_used_provisionally;market_price_report_cache_expired_refresh_due;financial_context_missing_or_not_an_object;expense_reporting_period_coverage_unverified;expense_date_bounds_describe_observed_rows_not_complete_reporting_coverage;farm_location_uses_source_market_default_not_batch_address",
        "farm_location": "Calaca City, Batangas, Philippines",
        "farm_location_source": "PrepAPig backend/config/constants.js DEFAULT_LOCATION",
        "location_match_status": "MATCHED_CONFIGURED_FARM_LOCATION",
        "financial_context_provenance": None,
        "expense_observed_end_date": "2026-11-29", "expense_observed_start_date": "2026-11-29",
        "market_price_age_days": 13, "market_price_cache_status": "EXPIRED",
        "market_price_classification": "liveweight_hog", "market_price_confidence": "High",
        "market_price_location": "Calaca City, Batangas, Philippines",
        "market_price_max_per_kg": "190.00", "market_price_min_per_kg": "187.00",
        "market_price_report_date": "2026-11-29", "market_price_report_id": PRICE_ID,
        "market_price_sources": "[]", "market_price_status": "success",
        "market_price_summary": "SYNTHETIC TEST ONLY: liveweight hog price range.",
        "market_price_unit": "PHP/KG",
        "estimated_profit_min": "33644.50", "estimated_profit_max": "34184.50",
        "profit_margin_min_percent": "99.95", "profit_margin_max_percent": "99.95",
        "reporting_period_start": None, "reporting_period_end": None,
        "total_estimated_revenue_min": "33660.00", "total_estimated_revenue_max": "34200.00",
        "window_start": "2026-11-28T00:00:00+00:00",
        "window_end": "2026-11-29T23:59:59+00:00",
    }],
}


def expected_rpc_payload(context):
    prepared_context = copy.deepcopy(context)
    prepared_context["prepared_rows"] = _prepare_rows(prepared_context)
    counts = {name: len(rows) for name, rows in prepared_context["tables"].items()} | {
        name: len(rows) for name, rows in prepared_context["summaries"].items()
    }
    return build_rpc_payload(
        prepared_context,
        {
            "load_run_id": "LOAD_SQA_EXPECTED_001",
            "started_at": "2026-12-13T00:00:00+00:00",
            "records_received": counts,
            "batch_ids": [BATCH_ID],
            "publication_status": "HOLD",
        },
        {
            "storage_reserve_bytes": 1,
            "storage_available_bytes": 100,
            "estimated_required_bytes": 10,
            "max_duration_seconds": 30,
        },
        schema_contract(),
    )


def assert_expected_records(test_case, datasets):
    for table, expected_rows in EXPECTED_RECORDS.items():
        actual_rows = datasets[table]
        test_case.assertEqual(len(actual_rows), len(expected_rows), table)
        for actual, expected in zip(actual_rows, expected_rows, strict=True):
            test_case.assertEqual(set(actual), TARGET_COLUMNS[table], table)
            for field, expected_value in expected.items():
                test_case.assertEqual(actual[field], expected_value, f"{table}.{field}")
            test_case.assertIsInstance(actual["source_record"], dict, table)
            test_case.assertEqual(actual["pipeline_run_id"], "TEST_SQA_LOAD_001", table)
            test_case.assertIsInstance(actual["transformation_run_id"], str, table)


class FakeSupabaseClient:
    def __init__(self, *, load_status="SUCCESS", error_code=None,
                 preflight_status="PASS", count_mismatch=False, existing_rows=None):
        self.calls = []
        self.load_status = load_status
        self.error_code = error_code
        self.preflight_status = preflight_status
        self.count_mismatch = count_mismatch
        self.target = {table: {} for table in EXPECTED_DATASETS}
        for table, rows in (existing_rows or {}).items():
            for row in rows:
                self.target[table][self.identity_key(table, row)] = copy.deepcopy(row)
        self.insert_operations = []

    @staticmethod
    def identity_key(table, row):
        return tuple(row[column] for column in DATASET_IDENTITY_COLUMNS[table])


    def rpc(self, name, params, **kwargs) -> Any:
        self.calls.append((name, params, kwargs))
        if name == "pipeline_load_preflight":
            return {"status": self.preflight_status, "issues": [] if self.preflight_status == "PASS" else [
                {"code": "COLUMN_MISMATCH", "object": "feed_records.quantity_kg"}
            ]}
        if name != "pipeline_load_bundle":
            raise AssertionError(f"unexpected RPC: {name}")
        payload = params["p_bundle"]
        counts = {table: len(rows) for table, rows in payload["datasets"].items()}
        inserted = {key: 0 for key in counts}
        updated = {key: 0 for key in counts}
        classification = {table: {"existing": [], "new": []} for table in counts}
        if self.load_status == "SUCCESS":
            for table, rows in payload["datasets"].items():
                incoming = set()
                for row in rows:
                    key = self.identity_key(table, row)
                    incoming.add(key)
                    identity = {column: row[column] for column in DATASET_IDENTITY_COLUMNS[table]}
                    if key in self.target[table]:
                        classification[table]["existing"].append(identity)
                        updated[table] += 1
                    else:
                        classification[table]["new"].append(identity)
                        inserted[table] += 1
                        self.insert_operations.append((table, copy.deepcopy(row)))
                    self.target[table][key] = copy.deepcopy(row)
                for key in list(self.target[table]):
                    if key[0] == payload["pipeline_run_id"] and key not in incoming:
                        del self.target[table][key]
        if self.count_mismatch and inserted:
            inserted["pig_batches"] += 1
        return {
            "status": self.load_status,
            "load_status": self.load_status,
            "load_run_id": payload["load_run_id"],
            "pipeline_run_id": payload["pipeline_run_id"],
            "transformation_run_id": payload["transformation_run_id"],
            "records_received": counts,
            "records_inserted": inserted,
            "records_updated": updated,
            "record_classification": classification,
            "records_rejected": {key: 0 for key in counts},
            "pre_load_result": "PASS",
            "post_load_result": "PASS" if self.load_status == "SUCCESS" else "FAIL",
            "error_code": self.error_code or (None if self.load_status == "SUCCESS" else "23505"),
            "error_message": "" if self.load_status == "SUCCESS" else {
                "23503": "Foreign-key validation failed",
                "23505": "Duplicate record or primary-key validation failed",
                "P0001": "Schema, insertion, or persisted-data verification failed",
            }.get(self.error_code or "23505", "Loading transaction failed validation"),
            "retryable": False,
        }


class LoadingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        with patch("pipeline.transformation.transform.now_utc", return_value=FIXED_TRANSFORM_TIME):
            self.bundle = make_transformed_bundle(self.root, run_id="TEST_SQA_LOAD_001")
        self.context = inspect_approved_bundle(self.bundle)

    def tearDown(self):
        self.temp.cleanup()

    def operational_env(self, audit_dir):
        return {
            "PIPELINE_LOAD_LOG_DIR": str(audit_dir),
            "PIPELINE_LOAD_REQUIRE_OPERATIONAL_POLICY": "true",
            "PIPELINE_LOAD_STORAGE_RESERVE_BYTES": "1",
            "PIPELINE_LOAD_STORAGE_AVAILABLE_BYTES": "100",
            "PIPELINE_LOAD_ESTIMATED_REQUIRED_BYTES": "10",
            "PIPELINE_LOAD_MAX_DURATION_SECONDS": "30",
        }

    def _copy_bundle(self, name):
        copied = self.root / name / self.bundle.name
        copied.parent.mkdir(parents=True)
        shutil.copytree(self.bundle, copied)
        return copied

    def _rewrite_csv(self, bundle, filename, mutate):
        path = bundle / filename
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = list(reader.fieldnames or [])
            rows = list(reader)
        fieldnames = mutate(fieldnames, rows) or fieldnames
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    def _assert_invalid_bundle_never_reaches_load_rpc(self, bundle, name, expected_message):
        api = FakeSupabaseClient()
        audit_dir = self.root / f"{name}-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            with self.assertRaisesRegex(LoadError, expected_message):
                load_approved_bundle(bundle, client=api)
        self.assertEqual(api.calls, [], name)
        audits = list(audit_dir.glob("*.json"))
        self.assertEqual(len(audits), 1, name)
        audit = json.loads(audits[0].read_text(encoding="utf-8"))
        self.assertEqual(audit["status"], "FAILED", name)
        self.assertEqual(audit["pre_load_result"], "FAIL", name)
        self.assertEqual(audit["error_code"], "LOAD_FAILURE", name)

    def _make_approved_financial_bundle(self):
        run_id = "TEST_SQA_APPROVED_001"
        location = "Calaca City, Batangas, Philippines"
        records = valid_records()
        records["market_price_reports"][0]["expires_at"] = "2027-11-30T12:00:00Z"
        input_dir, metadata_path = write_extraction_bundle(
            self.root / "approved-financial",
            run_id=run_id,
            records=records,
        )
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["financial_context"] = {
            "test_fixture": True,
            "provenance": "synthetic_test_fixture",
            "fixture_name": "loading_approved_status_regression",
            "reporting_period_start": "2026-11-28",
            "reporting_period_end": "2026-11-29",
            "expense_coverage_complete": True,
            "expense_record_count": 2,
            "expense_total": "15.50",
            "expense_scope": "ALL_EXPENSES_FOR_DECLARED_REPORTING_PERIOD",
            "currency": "PHP",
            "farm_location": location,
            "farm_location_verified": True,
            "weight_semantics": "current_weight_is_total_batch_weight",
            "expense_basis": "Complete synthetic fixture expense ledger.",
            "market_price_provenance": "synthetic_test_only",
        }
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        args = Namespace(
            input_dir=input_dir,
            metadata=metadata_path,
            output_dir=self.root / "approved-financial-output",
            financial_context=None,
        )
        with patch("pipeline.transformation.transform.now_utc", return_value=FIXED_TRANSFORM_TIME):
            with patch.dict("os.environ", {"PIPELINE_FARM_LOCATION": location}, clear=False):
                with redirect_stdout(StringIO()):
                    result = transform(args)
        return Path(result["output_location"])

    # L-REG01 - Typed UUID and decimal preparation
    def test_typed_validation_still_prepares_uuid_and_decimal_values(self):
        row = self.context["tables"]["feed_records"][0]
        values = _detail_values("feed_records", row, self.context)
        self.assertEqual(values[0], "TEST_SQA_LOAD_001")
        self.assertIsInstance(values[2], UUID)
        self.assertIsInstance(values[3], UUID)
        self.assertEqual(values[5], Decimal("2.50"))

    # L-TC06 - Successful Loading Validation
    def test_l_tc06_successful_loading_validation(self):
        context = inspect_approved_bundle(self.bundle)
        self.assertEqual(context["metadata"]["transformation_status"], "PASS")
        self.assertEqual(context["metadata"]["handover_decision"], "APPROVED")
        self.assertEqual(context["metadata"]["quarantined_rows"], 0)
        self.assertEqual(context["pipeline_run_id"], "TEST_SQA_LOAD_001")
        self.assertEqual(set(context["prepared_rows"]), EXPECTED_DATASETS)
        payload = expected_rpc_payload(context)
        assert_expected_records(self, payload["datasets"])
        self.assertEqual(context["summaries"]["estimated_profit"][0]["total_recorded_expenses"], "15.50")
        self.assertEqual(context["summaries"]["estimated_profit"][0]["approval_status"], "NOT_APPROVED")

        for table, column in (
            ("pig_batches", "pig_count"),
            ("farm_expense_summary", "record_count"),
            ("batch_revenue_summary", "active_pig_count"),
            ("estimated_profit", "active_batch_count"),
            ("market_price_reports", "price_age_days"),
        ):
            self.assertEqual(_expected_column_type(table, column), ("integer", 32, 0))
        contract_columns = {
            (item["table_name"], item["column_name"]): item
            for item in schema_contract()["columns"]
        }
        for table, column in (
            ("pig_batches", "pig_count"),
            ("farm_expense_summary", "record_count"),
            ("batch_revenue_summary", "active_pig_count"),
            ("estimated_profit", "active_batch_count"),
            ("market_price_reports", "price_age_days"),
        ):
            self.assertEqual(contract_columns[(table, column)]["data_type"], "integer")
            self.assertEqual(contract_columns[(table, column)]["numeric_precision"], 32)
            self.assertEqual(contract_columns[(table, column)]["numeric_scale"], 0)
        self.assertEqual(contract_columns[("expenses", "batch_id")]["is_nullable"], "YES")
        self.assertEqual(contract_columns[("feed_records", "batch_id")]["is_nullable"], "NO")
        self.assertEqual(contract_columns[("feed_records", "notes")]["is_nullable"], "YES")
        self.assertEqual(contract_columns[("pig_batches", "batch_code")]["is_nullable"], "NO")

    # L-REG02 - Empty optional farm expense summary
    def test_zero_optional_farm_expense_summary_is_valid(self):
        records = valid_records()
        records["expenses"] = [row for row in records["expenses"] if row["batch_id"]]
        bundle = make_transformed_bundle(
            self.root / "zero-farm-expense",
            run_id="TEST_SQA_ZERO_FARM_001",
            records=records,
        )
        context = inspect_approved_bundle(bundle)
        self.assertEqual(context["summaries"]["farm_expense_summary"], [])
        self.assertEqual(context["prepared_rows"]["farm_expense_summary"], [])
        payload = expected_rpc_payload(context)
        self.assertEqual(payload["datasets"]["farm_expense_summary"], [])
        self.assertEqual(context["summaries"]["estimated_profit"][0]["total_recorded_expenses"], "10.50")

    # L-REG03 - Financial approval preservation
    def test_approved_financial_status_is_preserved_during_successful_loading(self):
        bundle = self._make_approved_financial_bundle()
        context = inspect_approved_bundle(bundle)
        self.assertEqual(context["metadata"]["financial_approval_status"], "APPROVED")
        self.assertEqual(context["summaries"]["estimated_profit"][0]["approval_status"], "APPROVED")
        self.assertEqual(context["summaries"]["estimated_profit"][0]["total_recorded_expenses"], "15.50")

        api = FakeSupabaseClient()
        audit_dir = self.root / "approved-financial-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            result = load_approved_bundle(bundle, client=api)
        payload = next(params["p_bundle"] for name, params, _ in api.calls
                       if name == "pipeline_load_bundle")
        self.assertEqual(payload["financial_approval_status"], "APPROVED")
        self.assertEqual(payload["publication_status"], "APPROVED")
        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["financial_approval_status"], "APPROVED")
        self.assertEqual(result["publication_status"], "APPROVED")
        audit = json.loads((audit_dir / f"{result['load_run_id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(audit["financial_approval_status"], "APPROVED")
        self.assertEqual(audit["publication_status"], "APPROVED")

    # L-TC08 - Successful Database Insertion
    def test_l_tc08_successful_database_insertion(self):
        api = FakeSupabaseClient()
        audit_dir = self.root / "success-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            result = load_approved_bundle(self.bundle, client=api)
        self.assertEqual([call[0] for call in api.calls], [
            "pipeline_load_preflight", "pipeline_load_bundle",
        ])
        self.assertTrue(api.calls[0][2]["read_only"])
        self.assertEqual(api.calls[0][1], {"p_contract": schema_contract()})
        load_calls = [call for call in api.calls if call[0] == "pipeline_load_bundle"]
        self.assertEqual(len(load_calls), 1)
        payload = load_calls[0][1]["p_bundle"]
        self.assertEqual(set(payload["datasets"]), EXPECTED_DATASETS)
        assert_expected_records(self, payload["datasets"])
        expected_counts = {table: len(rows) for table, rows in EXPECTED_RECORDS.items()}
        self.assertEqual(payload["pipeline_run_id"], "TEST_SQA_LOAD_001")
        self.assertEqual(payload["transformation_run_id"], self.context["transformation_run_id"])
        self.assertEqual(payload["records_received"], expected_counts)
        self.assertEqual(payload["load_type"], "RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT")
        self.assertEqual(payload["financial_approval_status"], "NOT_APPROVED")
        self.assertEqual(payload["publication_status"], "HOLD")
        self.assertEqual(payload["policy"]["max_duration_seconds"], "30")
        self.assertEqual(payload["metadata"]["handover_decision"], "APPROVED")
        self.assertEqual(payload["metadata"]["transformation_status"], "PASS")
        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["load_run_id"], payload["load_run_id"])
        self.assertEqual(result["records_received"], expected_counts)
        self.assertEqual(result["records_inserted"], expected_counts)
        self.assertEqual(result["records_rejected"], {name: 0 for name in EXPECTED_DATASETS})
        self.assertEqual(result["records_updated"], {name: 0 for name in EXPECTED_DATASETS})
        self.assertEqual(result["pre_load_result"], "PASS")
        self.assertEqual(result["post_load_result"], "PASS")
        audit = json.loads((audit_dir / f"{result['load_run_id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(audit["status"], "SUCCESS")
        self.assertTrue(TARGET_COLUMNS["load_runs"].issubset(audit))
        self.assertEqual(audit["financial_approval_status"], "NOT_APPROVED")
        self.assertEqual(audit["publication_status"], "HOLD")

    # L-TC02 - Existing Record Validation
    def test_l_tc02_existing_record_validation(self):
        """A repeated run classifies existing identities and excludes them from insertion."""
        api = FakeSupabaseClient()
        audit_dir = self.root / "repeat-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            first = load_approved_bundle(self.bundle, client=api)
            second = load_approved_bundle(self.bundle, client=api)
        calls = [call for call in api.calls if call[0] == "pipeline_load_bundle"]
        self.assertEqual(len(calls), 2)
        payloads = [call[1]["p_bundle"] for call in calls]
        self.assertEqual({payload["pipeline_run_id"] for payload in payloads}, {"TEST_SQA_LOAD_001"})
        self.assertEqual({payload["load_type"] for payload in payloads}, {"RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT"})
        self.assertNotEqual(first["load_run_id"], second["load_run_id"])
        self.assertEqual(first["records_inserted"], {table: len(rows) for table, rows in EXPECTED_RECORDS.items()})
        self.assertEqual(second["records_inserted"], {table: 0 for table in EXPECTED_DATASETS})
        self.assertEqual(first["records_updated"], {table: 0 for table in EXPECTED_DATASETS})
        self.assertEqual(second["records_updated"], {table: len(rows) for table, rows in EXPECTED_RECORDS.items()})
        self.assertEqual(len(api.insert_operations), sum(len(rows) for rows in EXPECTED_RECORDS.values()))
        for table, rows in payloads[0]["datasets"].items():
            expected = [{column: row[column] for column in DATASET_IDENTITY_COLUMNS[table]} for row in rows]
            self.assertEqual(second["record_classification"][table], {"existing": expected, "new": []})
            self.assertEqual(len(api.target[table]), len(rows))
        self.assertEqual([call[0] for call in api.calls], [
            "pipeline_load_preflight", "pipeline_load_bundle",
            "pipeline_load_preflight", "pipeline_load_bundle",
        ])
        self.assertTrue(all(payload["datasets"]["pig_batches"][0]["id"] == BATCH_ID
                            for payload in payloads))

    # L-TC03 - New Record Identification
    def test_l_tc03_new_record_identification(self):
        """Send intended new rows in-scope, not unrelated or different-run rows."""
        run_id = "TEST_SQA_MIXED_001"
        records = valid_records()
        new_batch_id = "00000000-0000-4000-8000-000000000002"
        records["pig_batches"].append({
            "id": new_batch_id, "batch_code": "SQA-002", "pig_count": "4",
            "breed": "Landrace", "start_weight": "20", "current_weight": "100",
            "date_acquired": "2026-11-03", "status": "Active",
            "created_at": "2026-11-29T12:00:00Z",
        })
        bundle = make_transformed_bundle(
            self.root / "mixed-records",
            run_id=run_id,
            records=records,
        )
        unrelated_id = "00000000-0000-4000-8000-000000000003"
        api = FakeSupabaseClient(existing_rows={"pig_batches": [
            {"pipeline_run_id": run_id, "id": BATCH_ID},
            {"pipeline_run_id": run_id, "id": unrelated_id},
            {"pipeline_run_id": "OTHER_RUN", "id": new_batch_id},
        ]})
        audit_dir = self.root / "mixed-records-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            result = load_approved_bundle(bundle, client=api)

        payload = next(params["p_bundle"] for name, params, _ in api.calls
                       if name == "pipeline_load_bundle")
        batches = payload["datasets"]["pig_batches"]
        self.assertEqual({row["id"] for row in batches}, {BATCH_ID, new_batch_id})
        self.assertEqual({row["pipeline_run_id"] for row in batches}, {"TEST_SQA_MIXED_001"})
        self.assertEqual(result["records_received"]["pig_batches"], 2)
        self.assertEqual(result["records_inserted"]["pig_batches"], 1)
        self.assertEqual(result["records_updated"]["pig_batches"], 1)
        self.assertEqual(result["record_classification"]["pig_batches"], {
            "existing": [{"pipeline_run_id": run_id, "id": BATCH_ID}],
            "new": [{"pipeline_run_id": run_id, "id": new_batch_id}],
        })
        self.assertEqual([row["id"] for table, row in api.insert_operations if table == "pig_batches"], [new_batch_id])
        self.assertIn(("OTHER_RUN", new_batch_id), api.target["pig_batches"])
        self.assertNotIn((run_id, unrelated_id), api.target["pig_batches"])
        self.assertEqual({row["id"] for row in batches}, {BATCH_ID, new_batch_id})
        self.assertEqual(payload["load_type"], "RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT")
        self.assertEqual([name for name, _, _ in api.calls], [
            "pipeline_load_preflight", "pipeline_load_bundle",
        ])

    # L-REG04 - Required identity classification in receipt
    def test_success_receipt_must_include_database_identity_classification(self):
        context = copy.deepcopy(self.context)
        context["prepared_rows"] = _prepare_rows(context)
        payload = expected_rpc_payload(self.context)
        receipt = FakeSupabaseClient().rpc("pipeline_load_bundle", {"p_bundle": payload})
        receipt.pop("record_classification")

        class ReceiptClient:
            def rpc(self, _name, _params, **_kwargs):
                return receipt

        record = {
            "load_run_id": payload["load_run_id"],
            "started_at": payload["started_at"],
            "records_received": payload["records_received"],
        }
        with self.assertRaisesRegex(LoadError, "identity classification"):
            persist_bundle(ReceiptClient(), context, record, {
                "storage_reserve_bytes": 1,
                "storage_available_bytes": 100,
                "estimated_required_bytes": 10,
                "max_duration_seconds": 30,
            }, schema_contract())


    # L-REG05 - Sanitized failure audit
    def test_rpc_failure_writes_local_audit_with_sanitized_error(self):
        api = FakeSupabaseClient(load_status="FAILED", error_code="23505")
        audit_dir = self.root / "failure-audit"
        with patch.dict("os.environ", self.operational_env(audit_dir), clear=False):
            with self.assertRaisesRegex(LoadError, "Duplicate record"):
                load_approved_bundle(self.bundle, client=api)
        audits = list(audit_dir.glob("*.json"))
        self.assertEqual(len(audits), 1)
        record = json.loads(audits[0].read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["error_code"], "23505")
        self.assertEqual(record["post_load_result"], "FAIL")

   


if __name__ == "__main__":
    unittest.main()
