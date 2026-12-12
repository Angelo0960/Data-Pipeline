"""Local audit helpers for the Supabase-backed loading stage."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .contract import safe_error


def write_local_audit(path: Path, record: dict[str, Any]) -> None:
    """Atomically write a sanitized local record, including API failures."""
    path.parent.mkdir(parents=True, exist_ok=True)
    safe = dict(record)
    safe["error_message"] = safe_error(safe.get("error_message", ""))
    temp = path.with_suffix(".json.tmp")
    temp.write_text(json.dumps(safe, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    os.replace(temp, path)


def _counts(context: dict[str, Any]) -> dict[str, int]:
    return {name: len(rows) for name, rows in context["tables"].items()} | {
        name: len(rows) for name, rows in context["summaries"].items()
    }


__all__ = ["_counts", "write_local_audit"]
