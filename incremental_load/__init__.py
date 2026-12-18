"""Incremental (high-watermark) loading from a source table into a warehouse table."""
from .pipeline import RunResult, TableConfig, connect, reconcile, repair_buckets, run_incremental  # noqa: F401
