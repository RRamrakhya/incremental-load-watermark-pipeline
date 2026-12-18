import datetime as dt
import random

import pytest

from incremental_load import connect, reconcile, repair_buckets, run_incremental
from incremental_load import generate as g
from incremental_load.pipeline import _shift, get_watermark

CFG = g.ORDERS_CONFIG


@pytest.fixture()
def dbs(tmp_path):
    source, target = connect(str(tmp_path / "s.db")), connect(str(tmp_path / "t.db"))
    g.create_schemas(source, target)
    rng = random.Random(1)
    g.seed_orders(source, 1_000, dt.date(2026, 1, 1), rng)
    return source, target, rng


def rows(conn, table):
    return conn.execute(f"SELECT * FROM {table} ORDER BY order_id").fetchall()


def test_initial_load_copies_everything(dbs):
    source, target, _ = dbs
    r = run_incremental(source, target, CFG)
    assert (r.extracted, r.inserted, r.updated) == (1_000, 1_000, 0)
    assert rows(source, "orders") == rows(target, "dw_orders")


def test_rerun_is_idempotent(dbs):
    source, target, rng = dbs
    run_incremental(source, target, CFG)
    g.apply_changes(source, dt.date(2026, 1, 2), 100, 30, rng)
    run_incremental(source, target, CFG)
    snapshot = rows(target, "dw_orders")
    again = run_incremental(source, target, CFG)
    assert (again.inserted, again.updated) == (0, 0)
    assert rows(target, "dw_orders") == snapshot


def test_incremental_picks_up_updates_and_inserts(dbs):
    source, target, rng = dbs
    run_incremental(source, target, CFG)
    g.apply_changes(source, dt.date(2026, 1, 2), 100, 30, rng)
    r = run_incremental(source, target, CFG)
    assert (r.inserted, r.updated) == (30, 100)
    assert rows(source, "orders") == rows(target, "dw_orders")


def test_crash_before_commit_rolls_back_data_and_watermark(dbs):
    source, target, rng = dbs
    run_incremental(source, target, CFG)
    g.apply_changes(source, dt.date(2026, 1, 2), 50, 10, rng)
    wm, before = get_watermark(target, CFG.name), rows(target, "dw_orders")

    def boom(_):
        raise RuntimeError("crash")

    with pytest.raises(RuntimeError):
        run_incremental(source, target, CFG, before_commit=boom)
    assert get_watermark(target, CFG.name) == wm
    assert rows(target, "dw_orders") == before
    failed = target.execute("SELECT status, error FROM etl_runs WHERE status='failed'").fetchall()
    assert len(failed) == 1 and "crash" in failed[0][1]
    run_incremental(source, target, CFG)                      # retry succeeds
    assert rows(source, "orders") == rows(target, "dw_orders")


def test_late_row_inside_lookback_is_loaded_outside_is_missed_then_repaired(dbs):
    source, target, rng = dbs
    run_incremental(source, target, CFG)
    g.apply_changes(source, dt.date(2026, 1, 2), 50, 10, rng)
    run_incremental(source, target, CFG)
    wm = get_watermark(target, CFG.name)
    inside = g.insert_late_row(source, _shift(wm, dt.timedelta(minutes=-30)))
    outside = g.insert_late_row(source, _shift(wm, dt.timedelta(hours=-6)))
    run_incremental(source, target, CFG)
    present = {r[0] for r in target.execute("SELECT order_id FROM dw_orders")}
    assert inside in present and outside not in present
    diffs = reconcile(source, target, CFG)
    assert len(diffs) >= 1
    repair_buckets(source, target, CFG, [d["day"] for d in diffs])
    assert reconcile(source, target, CFG) == []
    assert outside in {r[0] for r in target.execute("SELECT order_id FROM dw_orders")}


def test_hard_delete_detected_and_repaired(dbs):
    source, target, _ = dbs
    run_incremental(source, target, CFG)
    source.execute("DELETE FROM orders WHERE order_id IN (1, 2, 3)")
    diffs = reconcile(source, target, CFG)
    assert diffs and sum(d["target_rows"] - d["source_rows"] for d in diffs) == 3
    repair_buckets(source, target, CFG, [d["day"] for d in diffs])
    assert rows(source, "orders") == rows(target, "dw_orders")


def test_stale_version_never_overwrites_newer_target_row(dbs):
    source, target, _ = dbs
    run_incremental(source, target, CFG)
    target.execute("UPDATE dw_orders SET status='delivered', updated_at='2099-01-01T00:00:00' WHERE order_id=1")
    source.execute("UPDATE orders SET status='paid', updated_at='2026-01-01T23:59:59' WHERE order_id=1")
    run_incremental(source, target, CFG)
    assert target.execute("SELECT status FROM dw_orders WHERE order_id=1").fetchone()[0] == "delivered"


def test_watermark_never_moves_backwards(dbs):
    source, target, _ = dbs
    run_incremental(source, target, CFG)
    wm = get_watermark(target, CFG.name)
    g.insert_late_row(source, _shift(wm, dt.timedelta(minutes=-10)))
    run_incremental(source, target, CFG)
    assert get_watermark(target, CFG.name) >= wm


def test_reconcile_is_clean_after_normal_operation(dbs):
    source, target, rng = dbs
    for d in range(2, 5):
        run_incremental(source, target, CFG)
        g.apply_changes(source, dt.date(2026, 1, d), 40, 10, rng)
    run_incremental(source, target, CFG)
    assert reconcile(source, target, CFG) == []
