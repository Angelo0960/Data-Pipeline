"""Compatibility import path for the migrated Loading stage.

Use ``python -m pipeline.load`` for the public command. The implementation now
lives in ``pipeline.loading`` and has no Psycopg dependency.
"""
from ..loading.loader import *
