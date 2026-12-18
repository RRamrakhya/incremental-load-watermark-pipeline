"""Walk-through of the pipeline's behaviour. Run: python -m incremental_load.demo"""
from __future__ import annotations

import datetime as dt
import random
import tempfile
from pathlib import Path

from . import generate as g
from .pipeline import connect, reconcile, repair_buckets, run_incremental, get_watermark, _shift

CFG = g.ORDERS_CONFIG


def line(title: str, r) -> None:
    print(f"{title:<46} extracted={r.extracted:>6} inserted={r.inserted:>6} updated={r.updated:>5} "
          f"unchanged={r.unchanged:>5}  watermark={r.watermark_after}")


def count(conn, table: str) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def main() -> None:
    rng = random.Random(7)
    with tempfile.TemporaryDirectory() as tmp:
        source, target = connect(str(Path(tmp, "source.db"))), connect(str(Path(tmp, "warehouse.db")))
        g.create_schemas(source, target)
        day = lambda n: dt.date(2026, 1, n)  # noqa: E731

        print("== 1. Initial load (watermark starts at the epoch)")
        g.seed_orders(source, 10_000, day(1), rng)
        line("run 1  initial load", run_incremental(source, target, CFG))

        print("\n== 2. Next day: 500 updates + 200 new orders")
        g.apply_changes(source, day(2), 500, 200, rng)
        line("run 2  incremental", run_incremental(source, target, CFG))
        print("   (extracted > 700 because the lookback window re-reads the last 2 hours of day 1;")
        print("    those rows show up as 'unchanged', which is the price of a safe overlap)")

        print("\n== 3. Idempotency: run again with no new source changes")
        line("run 3  re-run, nothing new", run_incremental(source, target, CFG))

        print("\n== 4. Crash before COMMIT: data AND watermark roll back together")
        g.apply_changes(source, day(3), 300, 100, rng)
        wm = get_watermark(target, CFG.name)
        rows_before = count(target, "dw_orders")

        def boom(_):
            raise RuntimeError("simulated crash before commit")

        try:
            run_incremental(source, target, CFG, before_commit=boom)
        except RuntimeError as exc:
            print(f"   run failed: {exc}")
        print(f"   watermark unchanged: {get_watermark(target, CFG.name) == wm};  target rows unchanged: "
              f"{count(target, 'dw_orders') == rows_before}")
        line("run 4  retry after crash", run_incremental(source, target, CFG))

        print("\n== 5. Late-arriving rows")
        wm = get_watermark(target, CFG.name)
        inside = g.insert_late_row(source, _shift(wm, dt.timedelta(minutes=-30)), 111.0)
        outside = g.insert_late_row(source, _shift(wm, dt.timedelta(hours=-6)), 222.0)
        g.apply_changes(source, day(4), 200, 50, rng)
        line("run 5  incremental with 2 late rows", run_incremental(source, target, CFG))
        has = lambda oid: target.execute("SELECT 1 FROM dw_orders WHERE order_id=?", (oid,)).fetchone() is not None  # noqa: E731
        print(f"   late row 30 min behind watermark (inside lookback)  loaded: {has(inside)}")
        print(f"   late row  6 h  behind watermark (outside lookback)  loaded: {has(outside)}   <- silently missed")

        print("\n== 6. Source hard-deletes 3 rows (an incremental load can never see a delete)")
        source.execute("DELETE FROM orders WHERE order_id IN (5, 6, 7)")

        print("\n== 7. Reconciliation finds both problems; repair fixes them")
        diffs = reconcile(source, target, CFG)
        for d in diffs:
            print(f"   {d['day']}: source={d['source_rows']} target={d['target_rows']} "
                  f"(sum {d['source_sum']} vs {d['target_sum']})")
        n = repair_buckets(source, target, CFG, [d["day"] for d in diffs])
        print(f"   repaired {n} rows; remaining differences: {len(reconcile(source, target, CFG))}")
        print(f"   final row counts  source={count(source, 'orders')}  target={count(target, 'dw_orders')}")

        print("\n== Run log (etl_runs)")
        for row in target.execute("SELECT run_id, status, rows_extracted, rows_inserted, rows_updated FROM etl_runs"):
            print("  ", row)


if __name__ == "__main__":
    main()
