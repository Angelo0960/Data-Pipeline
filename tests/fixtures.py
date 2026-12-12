"""Deterministic synthetic records and isolated stage runners for SQA tests."""
from __future__ import annotations

import csv
import json
from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pipeline.extraction.extraction import TABLES as EXTRACTION_TABLES
from pipeline.transformation.transform import transform

WINDOW_START = "2026-11-28T00:00:00Z"
WINDOW_END = "2026-11-29T23:59:59Z"
FIXED_TRANSFORM_TIME = datetime(2026, 12, 12, 23, 59, 59, tzinfo=timezone.utc)
BATCH_ID = "44d8627f-56e4-5734-b6c3-7a40edd3ed12"
FEED_ID = "8f03ba3f-8e6c-4f37-9a35-018e3cda67c4"
VACCINE_ID = "9d3bd000-52bf-4f6f-b71e-0bc954ae1c14"
BATCH_EXPENSE_ID = "a6b2c010-5b2b-4ecb-97b0-013df17c6321"
FARM_EXPENSE_ID = "b7c3d121-6c3c-4fdc-88c1-024ea28d7432"
PRICE_ID = "c8d4e232-7d4d-4fec-99d2-135fb39e8543"


def valid_records() -> dict[str, list[dict[str, str]]]:
    """Return a small, internally consistent synthetic extraction dataset."""
    created_at = "2026-11-29T12:00:00Z"
    return {
        "pig_batches": [{
            "id": BATCH_ID, "batch_code": "SQA-001", "pig_count": "6",
            "breed": "Duroc", "start_weight": "25", "current_weight": "180",
            "date_acquired": "2026-11-01", "status": "Active", "created_at": created_at,
        }],
        "feed_records": [{
            "id": FEED_ID, "batch_id": BATCH_ID, "feed_type": " Pellets ",
            "quantity_kg": "2.5", "feeding_date": "2026-11-29", "feeding_time": "08:30:00",
            "notes": "", "created_at": created_at,
        }],
        "vaccination_records": [{
            "id": VACCINE_ID, "batch_id": BATCH_ID, "vaccine_name": "Routine",
            "vaccination_date": "2026-11-15", "next_due_date": "", "administered_by": "",
            "dosage": "", "notes": "", "status": "Completed", "created_at": created_at,
        }],
        "expenses": [
            {"id": BATCH_EXPENSE_ID, "batch_id": BATCH_ID, "expense_type": "Feed",
             "amount": "10.5", "expense_date": "2026-11-29", "description": "Batch feed", "created_at": created_at},
            {"id": FARM_EXPENSE_ID, "batch_id": "", "expense_type": "Utilities",
             "amount": "5", "expense_date": "2026-11-29", "description": "Farm utility", "created_at": created_at},
        ],
        "market_price_reports": [{
            "id": PRICE_ID, "location": "Calaca City, Batangas, Philippines",
            "price_min": "187", "price_max": "190", "price_unit": "PHP/kg",
            "reported_date": "2026-11-29", "reported_location": "Calaca City, Batangas, Philippines",
            "summary": "SYNTHETIC TEST ONLY: liveweight hog price range.", "confidence": "High",
            "sources": "[]", "checked_at": "2026-11-29T12:00:00Z",
            "expires_at": "2026-11-30T12:00:00Z", "status": "success",
            "error_message": "", "created_at": created_at,
        }],
    }


def write_extraction_bundle(
    root: Path,
    *,
    run_id: str = "TEST_SQA_VALID_001",
    records: dict[str, list[dict[str, str]]] | None = None,
) -> tuple[Path, Path]:
    """Write only local synthetic CSVs and approved metadata for transformation."""
    input_dir = root / "extraction"
    input_dir.mkdir(parents=True, exist_ok=True)
    records = valid_records() if records is None else records
    for table, columns in EXTRACTION_TABLES.items():
        with (input_dir / f"{table}.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(records[table])
    metadata_path = input_dir / "extraction_metadata.json"
    metadata = {
        "pipeline_run_id": run_id,
        "extraction_status": "SUCCESS",
        "validation_result": "PASS",
        "handover_decision": "APPROVED",
        "window_start": WINDOW_START,
        "window_end": WINDOW_END,
        "tables": [
            {"table_name": table, "records_extracted": len(records[table])}
            for table in EXTRACTION_TABLES
        ],
    }
    metadata_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return input_dir, metadata_path


def make_transformed_bundle(
    root: Path,
    *,
    run_id: str = "TEST_SQA_VALID_001",
    records: dict[str, list[dict[str, str]]] | None = None,
    transform_time: datetime = FIXED_TRANSFORM_TIME,
) -> Path:
    """Run the real transformation entrypoint using a temporary synthetic bundle."""
    input_dir, metadata_path = write_extraction_bundle(
        root, run_id=run_id, records=records
    )
    args = SimpleNamespace(
        input_dir=input_dir,
        metadata=metadata_path,
        output_dir=root / "output",
        financial_context=None,
    )
    with redirect_stdout(StringIO()):
        with patch("pipeline.transformation.transform.now_utc", return_value=transform_time):
            result = transform(args)
    return Path(result["output_location"])
