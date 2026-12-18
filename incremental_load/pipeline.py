"""Incremental load with a high watermark, a lookback window and an idempotent upsert.

Design in one paragraph
-----------------------
Each run asks the source for rows whose cursor column (``updated_at``) is >= watermark - lookback,
upserts them into the target in ONE transaction together with the new watermark and a run-log row,
and commits. Because the watermark moves in the same transaction as the data, a crash can never
leave the watermark ahead of the data (which would silently lose rows). Because the read window
overlaps the previous run (lookback) and the upsert is idempotent, re-delivered rows and
late-arriving rows inside the window are harmless. Rows that arrive later than the lookback are
caught by ``reconcile`` (per-day count + checksum) and fixed by ``repair_buckets``.
"""
from __future__ import annotations

import datetime as dt
import sqlite3
from dataclasses import dataclass
from typing import Callable, Optional

EPOCH = "1970-01-01T00:00:00"
TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


@dataclass(frozen=True)
class TableConfig:
    """Describes one source -> target table pair (identifiers come from trusted config, not user input)."""

    name: str                         # pipeline name, key of the watermark in etl_state
    source_table: str
    target_table: str
    key: str                          # primary key column
    cursor: str                       # ISO-8601 text column that increases whenever a row changes
    columns: tuple[str, ...]          # every column to copy, including key and cursor
    checksum_column: Optional[str] = None   # numeric column summed per day by reconcile()
    lookback: dt.timedelta = dt.timedelta(hours=2)
    batch_size: int = 500


@dataclass
class RunResult:
    run_id: Optional[int]
    watermark_before: str
    watermark_after: str
    extracted: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    status: str = "success"


def connect(path: str) -> sqlite3.Connection:
    """Autocommit connection: transactions are opened explicitly with BEGIN."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def ensure_meta_tables(target: sqlite3.Connection) -> None:
    target.executescript(
        """
        CREATE TABLE IF NOT EXISTS etl_state (
            pipeline  TEXT PRIMARY KEY,
            watermark TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS etl_runs (
            run_id           INTEGER PRIMARY KEY AUTOINCREMENT,
            pipeline         TEXT NOT NULL,
            started_at       TEXT NOT NULL,
            finished_at      TEXT,
            watermark_before TEXT NOT NULL,
            watermark_after  TEXT,
            rows_extracted   INTEGER,
            rows_inserted    INTEGER,
            rows_updated     INTEGER,
            rows_unchanged   INTEGER,
            status           TEXT NOT NULL,
            error            TEXT
        );
        """
    )


def ensure_target_table(target: sqlite3.Connection, cfg: TableConfig, ddl: str) -> None:
    target.execute(ddl)


def get_watermark(target: sqlite3.Connection, pipeline: str) -> str:
    row = target.execute("SELECT watermark FROM etl_state WHERE pipeline = ?", (pipeline,)).fetchone()
    return row[0] if row else EPOCH


def _shift(ts: str, delta: dt.timedelta) -> str:
    return (dt.datetime.strptime(ts, TS_FORMAT) + delta).strftime(TS_FORMAT)


def _utcnow() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime(TS_FORMAT)


def run_incremental(
    source: sqlite3.Connection,
    target: sqlite3.Connection,
    cfg: TableConfig,
    before_commit: Optional[Callable[[RunResult], None]] = None,
) -> RunResult:
    """Run one incremental load. ``before_commit`` lets tests/demos simulate a crash before COMMIT."""
    ensure_meta_tables(target)
    wm_before = get_watermark(target, cfg.name)
    since = _shift(wm_before, -cfg.lookback) if wm_before != EPOCH else EPOCH
    cols = list(cfg.columns)
    k_idx, c_idx = cols.index(cfg.key), cols.index(cfg.cursor)
    col_list = ", ".join(cols)
    placeholders = ", ".join("?" for _ in cols)
    set_clause = ", ".join(f"{c} = excluded.{c}" for c in cols if c != cfg.key)
    upsert = (
        f"INSERT INTO {cfg.target_table} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT({cfg.key}) DO UPDATE SET {set_clause} "
        f"WHERE excluded.{cfg.cursor} >= {cfg.target_table}.{cfg.cursor}"   # never overwrite a newer version
    )
    started = _utcnow()
    result = RunResult(run_id=None, watermark_before=wm_before, watermark_after=wm_before)
    max_cursor = wm_before
    cursor = source.execute(
        f"SELECT {col_list} FROM {cfg.source_table} WHERE {cfg.cursor} >= ? ORDER BY {cfg.cursor}, {cfg.key}",
        (since,),
    )
    target.execute("BEGIN")
    try:
        while True:
            rows = cursor.fetchmany(cfg.batch_size)
            if not rows:
                break
            ids = [r[k_idx] for r in rows]
            marks = ", ".join("?" for _ in ids)
            existing = dict(
                target.execute(
                    f"SELECT {cfg.key}, {cfg.cursor} FROM {cfg.target_table} WHERE {cfg.key} IN ({marks})", ids
                ).fetchall()
            )
            for r in rows:
                old = existing.get(r[k_idx])
                if old is None:
                    result.inserted += 1
                elif r[c_idx] > old:
                    result.updated += 1
                else:
                    result.unchanged += 1
                max_cursor = max(max_cursor, r[c_idx])
            target.executemany(upsert, rows)
            result.extracted += len(rows)

        result.watermark_after = max_cursor
        if max_cursor > wm_before:
            target.execute(
                "INSERT INTO etl_state (pipeline, watermark) VALUES (?, ?) "
                "ON CONFLICT(pipeline) DO UPDATE SET watermark = excluded.watermark",
                (cfg.name, max_cursor),
            )
        cur = target.execute(
            "INSERT INTO etl_runs (pipeline, started_at, finished_at, watermark_before, watermark_after, "
            "rows_extracted, rows_inserted, rows_updated, rows_unchanged, status) VALUES (?,?,?,?,?,?,?,?,?, 'success')",
            (cfg.name, started, _utcnow(), wm_before, max_cursor, result.extracted, result.inserted,
             result.updated, result.unchanged),
        )
        result.run_id = cur.lastrowid
        if before_commit is not None:
            before_commit(result)
        target.execute("COMMIT")
    except Exception as exc:
        target.execute("ROLLBACK")
        target.execute(
            "INSERT INTO etl_runs (pipeline, started_at, finished_at, watermark_before, status, error) "
            "VALUES (?,?,?,?, 'failed', ?)",
            (cfg.name, started, _utcnow(), wm_before, f"{type(exc).__name__}: {exc}"),
        )
        raise
    return result


# ----------------------------------------------------------------------------- reconciliation

def _bucket_stats(conn: sqlite3.Connection, table: str, cfg: TableConfig) -> dict[str, tuple[int, float]]:
    total = f"ROUND(SUM({cfg.checksum_column}), 2)" if cfg.checksum_column else "0"
    rows = conn.execute(
        f"SELECT substr({cfg.cursor}, 1, 10) AS day, COUNT(*), {total} FROM {table} GROUP BY day"
    ).fetchall()
    return {day: (n, float(s or 0)) for day, n, s in rows}


def reconcile(source: sqlite3.Connection, target: sqlite3.Connection, cfg: TableConfig) -> list[dict]:
    """Compare per-day row counts and checksums. Returns one dict per day that differs."""
    src, tgt = _bucket_stats(source, cfg.source_table, cfg), _bucket_stats(target, cfg.target_table, cfg)
    out = []
    for day in sorted(set(src) | set(tgt)):
        s, t = src.get(day, (0, 0.0)), tgt.get(day, (0, 0.0))
        if s[0] != t[0] or abs(s[1] - t[1]) > 0.005:
            out.append({"day": day, "source_rows": s[0], "target_rows": t[0],
                        "source_sum": s[1], "target_sum": t[1]})
    return out


def repair_buckets(source: sqlite3.Connection, target: sqlite3.Connection, cfg: TableConfig, days: list[str]) -> int:
    """Replace whole day buckets in the target with the source's version (handles misses and hard deletes)."""
    cols = ", ".join(cfg.columns)
    marks = ", ".join("?" for _ in cfg.columns)
    repaired = 0
    target.execute("BEGIN")
    try:
        for day in days:
            target.execute(f"DELETE FROM {cfg.target_table} WHERE substr({cfg.cursor}, 1, 10) = ?", (day,))
            rows = source.execute(
                f"SELECT {cols} FROM {cfg.source_table} WHERE substr({cfg.cursor}, 1, 10) = ?", (day,)
            ).fetchall()
            target.executemany(f"INSERT OR REPLACE INTO {cfg.target_table} ({cols}) VALUES ({marks})", rows)
            repaired += len(rows)
        target.execute("COMMIT")
    except Exception:
        target.execute("ROLLBACK")
        raise
    return repaired
