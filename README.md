# Incremental Load with a Watermark

Load only what changed since the last run, without losing rows, duplicating rows, or corrupting state when a run crashes, and know when the technique is *not* enough.

[![CI](https://github.com/RRamrakhya/incremental-load-watermark-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/RRamrakhya/incremental-load-watermark-pipeline/actions/workflows/ci.yml)

**Author:** Kareena Ramrakhya · [github.com/RRamrakhya](https://github.com/RRamrakhya)

## The production problem

Re-copying a whole table every night is slow and expensive; at some size it is impossible. The standard answer is an **incremental load**: remember how far you got (a *watermark*, usually the newest `updated_at` you have loaded) and next time fetch only rows newer than that.

It sounds trivial and is a classic source of silent data bugs:

| Naive approach | What goes wrong |
|---|---|
| `WHERE updated_at > :last_run_time` | Rows that were committed late (their `updated_at` is older than the watermark by the time they become visible) are skipped forever. |
| Insert the fetched rows | Re-running after a failure creates duplicates. |
| Save the watermark in a config file | A crash between "write data" and "save watermark" either loses a batch or re-loads it. |
| Trust the incremental load | Rows **deleted** at the source are never noticed; the target drifts. |

This repo implements the pattern properly and then *demonstrates each failure* so you can see what the safeguards are for.

## What is in here

```
 source DB                     pipeline (run_incremental)                    target DB
┌──────────┐  cursor >=       ┌───────────────────────────────┐            ┌─────────────────┐
│ orders   │  watermark       │ 1. read watermark              │            │ orders          │
│ (updated │  - lookback ───▶ │ 2. extract changed rows        │  ONE       │ etl_state       │
│  _at)    │                  │ 3. upsert (only if not older)  │ ─────────▶ │  (watermark)    │
└──────────┘                  │ 4. advance watermark + log run │ transaction│ etl_runs (log)  │
      ▲                       └───────────────────────────────┘            └─────────────────┘
      └──────────── reconcile() compares per-day count + checksum; repair_buckets() re-copies bad days ─────────┘
```

Both databases are SQLite so the repo runs anywhere with zero setup. The code uses only the Python standard library; the ideas transfer one-to-one to Postgres, MySQL or a warehouse.

## How it works

* **Watermark** (`etl_state`): the highest cursor value (`updated_at`) loaded so far, stored *in the target database*.
* **Lookback window** (`lookback`, 2 hours in the demo): each run re-reads rows from `watermark − lookback`. Rows that become visible a little late are still picked up. The cost is that some rows are read twice; the **upsert** makes that harmless and they are reported as `unchanged`.
* **Idempotent upsert**: `INSERT … ON CONFLICT DO UPDATE … WHERE excluded.cursor >= target.cursor`. Running the same extract twice changes nothing, and an older copy of a row can never overwrite a newer one.
* **One transaction**: the data, the new watermark and the run-log row commit together or not at all. After a crash the pipeline is exactly where it was and the retry simply does the work again.
* **Run log** (`etl_runs`): one row per run with rows extracted/inserted/updated, status and error. Failed runs are logged too (after rollback).
* **Reconciliation** (`reconcile`): compares per-day row counts and a checksum (sum of a numeric column) between source and target. This is the safety net for everything an incremental load structurally *cannot* see.
* **Repair** (`repair_buckets`): replaces the affected day-buckets in the target with the source's version, which fixes missed late rows *and* hard deletes.

## Architecture

```mermaid
flowchart LR
  SRC[("Source DB<br/>orders + updated_at")] -->|"1 read watermark W"| META[("etl_watermark<br/>control table")]
  SRC -->|"2 SELECT updated_at > W - overlap"| PIPE["run_incremental()"]
  PIPE -->|"3 upsert by key, one transaction"| TGT[("Target table")]
  PIPE -->|"4 advance W, same transaction"| META
  TGT --> REC["reconcile()<br/>count + checksum vs source"]
  SRC --> REC
```

The diagram above is Mermaid, which GitHub renders directly. The same diagram is exported as an image at `docs/architecture.png` (source: `docs/architecture.mmd`).

![Architecture diagram](docs/architecture.png)

### How this maps to Azure, Snowflake, Databricks and SQL Server

| Piece in this repo | Azure / SQL Server equivalent |
|---|---|
| Source table with `updated_at` | Azure SQL Database / SQL Server table (or a table in an on-prem SQL Server reached through a self-hosted integration runtime) |
| `etl_watermark` control table | A control table in Azure SQL, read by an ADF **Lookup** activity and updated by a **Stored Procedure** activity after the copy succeeds |
| `run_incremental()` | ADF **Copy** activity whose source query is `WHERE updated_at > @{activity('GetWatermark').output.firstRow.w}`; the sink uses an upsert / stored-procedure merge |
| Scheduling | ADF schedule or tumbling-window trigger; Databricks Workflows or a SQL Server Agent job are the alternatives |
| `reconcile()` | A scheduled SQL check (SSMS-authored) whose result feeds an ADF alert or a Power BI data-quality tile |

This is the standard "high watermark" pattern from the ADF documentation. The reference mapping is descriptive; no ADF or Azure resources are created or called by this repo.

## Data

Fully **synthetic**, generated deterministically by `incremental_load/generate.py` (seeded): an `orders` table with 10,000 rows on day 1, then daily batches of new and updated orders. Nothing is downloaded and nothing real is involved.

## Real output

This is the unedited output of `python -m incremental_load.demo` (captured from an actual run and saved in `docs/demo_output.txt`).

```text
== 1. Initial load (watermark starts at the epoch)
run 1  initial load                            extracted= 10000 inserted= 10000 updated=    0 unchanged=    0  watermark=2026-01-01T23:59:44

== 2. Next day: 500 updates + 200 new orders
run 2  incremental                             extracted=  1471 inserted=   200 updated=  500 unchanged=  771  watermark=2026-01-02T23:58:54
   (extracted > 700 because the lookback window re-reads the last 2 hours of day 1;
    those rows show up as 'unchanged', which is the price of a safe overlap)

== 3. Idempotency: run again with no new source changes
run 3  re-run, nothing new                     extracted=    63 inserted=     0 updated=    0 unchanged=   63  watermark=2026-01-02T23:58:54

== 4. Crash before COMMIT: data AND watermark roll back together
   run failed: simulated crash before commit
   watermark unchanged: True;  target rows unchanged: True
run 4  retry after crash                       extracted=   463 inserted=   100 updated=  300 unchanged=   63  watermark=2026-01-03T23:58:45

== 5. Late-arriving rows
run 5  incremental with 2 late rows            extracted=   286 inserted=    51 updated=  200 unchanged=   35  watermark=2026-01-04T23:58:51
   late row 30 min behind watermark (inside lookback)  loaded: True
   late row  6 h  behind watermark (outside lookback)  loaded: False   <- silently missed

== 6. Source hard-deletes 3 rows (an incremental load can never see a delete)

== 7. Reconciliation finds both problems; repair fixes them
   2026-01-01: source=9034 target=9037 (sum 2292252.47 vs 2292936.31)
   2026-01-03: source=396 target=395 (sum 101880.29 vs 101658.29)
   repaired 9430 rows; remaining differences: 0
   final row counts  source=10349  target=10349

== Run log (etl_runs)
   (1, 'success', 10000, 10000, 0)
   (2, 'success', 1471, 200, 500)
   (3, 'success', 63, 0, 0)
   (4, 'failed', None, None, None)
   (5, 'success', 463, 100, 300)
   (6, 'success', 286, 51, 200)
```

### Reading the output

* **Run 2** extracted 1,471 rows but only 700 were real changes (200 new + 500 updates). The other 771 came from the lookback overlap and were classified `unchanged`. That is the deliberate price of safety.
* **Run 3** (nothing new) writes nothing: the pipeline is idempotent.
* **Run 4** crashes right before `COMMIT`. Both the data and the watermark are unchanged afterwards (`True`/`True`), and the retry loads exactly the rows the crashed run was going to.
* **Run 5** shows the *limit* of the lookback: a row 30 minutes late is loaded, a row 6 hours late is **silently missed**. A bigger lookback only moves that boundary.
* **Step 7** shows why reconciliation exists: it catches the missed late row (day 3: source 396 vs target 395) and the 3 hard deletes (day 1: source 9,034 vs target 9,037), and the repair brings the tables back to identical (10,349 rows each).

## Design decisions and trade-offs

* **Cursor column must be reliable.** An `updated_at` that is not maintained on every write (for example a bulk SQL update that bypasses the application) breaks every incremental strategy. If you cannot trust it, use change data capture instead (see the sibling repo `cdc-merge-upsert-pipeline`).
* **`>=` and a lookback instead of `>`.** Strict `>` loses rows that share the watermark timestamp with the last loaded row; the overlap is cheap insurance.
* **Watermark lives next to the data.** Storing it anywhere else makes an atomic commit impossible.
* **Reconciliation is part of the design, not an afterthought.** A pipeline that cannot show it equals its source is only *probably* right.

## Tests

`python -m pytest -q` runs 9 tests covering: initial load, idempotent re-runs, update vs insert counts, atomic rollback of data and watermark on a simulated crash, late rows inside and outside the lookback window, older-copy-never-overwrites-newer, reconciliation detection of mismatches and deletes, and repair convergence.

## Limitations

* SQLite stands in for real databases; a production version would use a connection pool, batching of the upsert and a server-side cursor for very large extracts.
* One table and one cursor column. Multi-table pipelines need one watermark per table (the `etl_state` table is already keyed by pipeline name).
* The checksum is a simple numeric sum; production reconciliation often adds hash-per-bucket comparisons.

## Further reading (search by title)

* Martin Kleppmann, *Designing Data-Intensive Applications*, chapters on batch processing and change data capture.
* Microsoft documentation: "Incrementally load data from a source table" (Azure Data Factory, watermark pattern).

## Run it yourself

Requires Python 3.12 or newer (CI uses 3.12). Everything runs locally and offline; no accounts, keys or downloads are needed.

```bash
git clone https://github.com/RRamrakhya/incremental-load-watermark-pipeline.git
cd incremental-load-watermark-pipeline
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                # 9 tests
python -m incremental_load.demo
```

## Project layout

```text
incremental-load-watermark-pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml
├── docs/
│   ├── architecture.mmd
│   ├── architecture.png
│   └── demo_output.txt
├── incremental_load/
│   ├── __init__.py
│   ├── demo.py
│   ├── generate.py
│   └── pipeline.py
├── tests/
│   └── test_pipeline.py
├── .gitignore
├── README.md
└── requirements.txt
```

A GitHub Actions workflow (`.github/workflows/ci.yml`) installs the pinned requirements, runs the tests and the demo on every push.

