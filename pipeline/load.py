"""Runnable entry point for the approved Supabase REST/RPC loading stage."""
from __future__ import annotations

from .loading.orchestrate import main


if __name__ == "__main__":
    raise SystemExit(main())
