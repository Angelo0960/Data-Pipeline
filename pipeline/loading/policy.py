"""Deployment-controlled limits for PostgreSQL load operations.

No storage reserve or completion SLA is invented here. Operators must supply
approved values through the named environment variables; a live free-space
measurement must come from the hosting platform or DBA tooling.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Mapping


@dataclass(frozen=True)
class LoadPolicy:
    storage_threshold_bytes: int | None
    max_duration_seconds: Decimal | None
    operational_policy_status: str


def load_policy(environ: Mapping[str, str] | None = None) -> LoadPolicy:
    """Parse approved operator limits without supplying guessed defaults."""
    import os

    env = os.environ if environ is None else environ
    storage_text = str(env.get("PIPELINE_LOAD_STORAGE_RESERVE_BYTES", "")).strip()
    duration_text = str(env.get("PIPELINE_LOAD_MAX_DURATION_SECONDS", "")).strip()

    storage = None
    if storage_text:
        try:
            storage = int(storage_text)
        except ValueError as exc:
            raise ValueError("PIPELINE_LOAD_STORAGE_RESERVE_BYTES must be a positive integer") from exc
        if storage <= 0:
            raise ValueError("PIPELINE_LOAD_STORAGE_RESERVE_BYTES must be a positive integer")

    duration = None
    if duration_text:
        try:
            duration = Decimal(duration_text)
        except InvalidOperation as exc:
            raise ValueError("PIPELINE_LOAD_MAX_DURATION_SECONDS must be a positive number") from exc
        if not duration.is_finite() or duration <= 0:
            raise ValueError("PIPELINE_LOAD_MAX_DURATION_SECONDS must be a positive number")

    configured = sum(value is not None for value in (storage, duration))
    status = "CONFIGURED" if configured == 2 else "PARTIALLY_CONFIGURED" if configured == 1 else "NOT_CONFIGURED"
    return LoadPolicy(storage, duration, status)


def check_storage_capacity(*, available_bytes: int, estimated_required_bytes: int, reserve_bytes: int) -> None:
    """Fail closed when a deployment-provided capacity measurement is inadequate."""
    if min(available_bytes, estimated_required_bytes, reserve_bytes) < 0:
        raise ValueError("Storage capacity values cannot be negative")
    if available_bytes < estimated_required_bytes + reserve_bytes:
        raise ValueError("Insufficient destination storage for the approved load and configured reserve")


def check_duration(*, elapsed_seconds: Decimal, max_duration_seconds: Decimal | None) -> None:
    """Enforce a configured completion SLA; no threshold is assumed by default."""
    if max_duration_seconds is not None and elapsed_seconds > max_duration_seconds:
        raise TimeoutError("Configured PostgreSQL load duration limit was exceeded")
