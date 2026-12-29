# shopelt

**An incremental ELT pipeline that can prove its numbers are right.** It pulls changing
records from an API, loads every version into DuckDB, transforms them with dbt, and is run,
retried and checked by Dagster. The source is a simulated shop whose true revenue is known
exactly, so the pipeline's output is reconciled against it, to the cent, rather than merely
tested for "looks plausible".

The project is about the parts of a pipeline that go wrong quietly: changes that appear in an
API *after* their timestamp, records that arrive twice, malformed rows, fields that appear
without notice, an API that fails halfway through a batch.

![Terminal output of shopelt demo](docs/img/shopelt-demo.png)

*Output of `shopelt demo --days 14`: one pipeline run per simulated day, offline, reconciled against the simulator's known revenue.*

```text
$ shopelt demo --days 14      # one pipeline run per simulated day, offline; output condensed
   api clock   new order versions   re-read (lookback)   quarantined   dbt
  2026-01-02                   26                    0             0  pass
  2026-01-03                   36                   15             0  pass
  2026-01-08                   57                   60             0  pass
  ...
  2026-01-17                    0                  106             0  pass

Reconciling the revenue mart against the source's ground truth
All 14 days match the source to the cent (total $108,971.48).
```

> **Status, stated plainly.** Verified: ingestion, the dbt models and their tests, the
> orchestration (the Dagster job runs in-process against the API, checks and all), and the
> reconciliation, by 54 tests (50 in the fast loop) plus the demo above.
> **Not verified:** the Dagster web UI has never been opened (the job is executed in-process and
> the code location passes `dagster definitions validate`); the Dockerfile and
> `docker-compose.yml` have never been built or run (no daemon was available); nothing has run
> against a real API or a warehouse other than DuckDB. Every number below describes the
> **simulated** source and says nothing about any real system.

## Quick start

```bash
uv venv --python 3.12 && VIRTUAL_ENV=.venv uv pip install -e ".[dev]"

.venv/bin/shopelt demo --days 14        # fully offline; ~3 minutes (dbt adds ~6 s per run)
```

Or run the pieces yourself:

```bash
make serve     # terminal 1: simulated shop API on :8750
make run       # terminal 2: ingest, then dbt build + test
make ui        # Dagster at http://localhost:3000: assets, checks, runs, the daily schedule
curl -X POST 'http://127.0.0.1:8750/_sim/advance?hours=24' && make run   # next day's data
shopelt status      # watermarks and recent batches
shopelt reconcile   # warehouse vs. the source's ground truth
```

## What it handles, and where it is proven

| Problem | How it is handled | Proven by |
|---|---|---|
| A change appears in the API hours **after** its `updated_at` | Re-read a 36 h lookback every run; dedupe on `(id, updated_at, payload hash)` | `test_without_a_lookback_late_visible_changes_are_lost`, `test_daily_runs_with_a_lookback_end_up_with_exactly_the_source_state` |
| Same data delivered twice, or a run repeated | Idempotent keyed inserts | `test_running_again_with_no_new_data_inserts_nothing` |
| API fails halfway through a batch | One transaction per batch: rolls back, watermark unmoved, failure logged; dbt does **not** run | `test_a_failure_midway_rolls_back_everything_and_the_rerun_recovers`, `test_when_ingestion_fails_dbt_does_not_run...` |
| 429 / 5xx / timeouts | Backoff with jitter, honours `Retry-After`; 4xx fails fast with a useful message | `tests/test_client.py` |
| A "200 OK" that is not valid data | Raises instead of treating it as an empty page (which would advance the watermark past unread data) | `test_non_json_and_wrong_shape_are_errors...` |
| New fields appear in the API | Raw layer stores the full JSON; staging extracts by name | `test_fields_added_by_schema_drift_flow_through...` |
| Malformed records | Unkeyable ones quarantined; invalid orders rejected with a reason, kept out of every mart, listed in `orders_rejected` | `test_every_malformed_order_is_rejected...` |
| Wrong money | Exact `DECIMAL` arithmetic end to end; daily revenue equals ground truth to the cent | `test_daily_revenue_reconciles_with_the_sources_ground_truth_to_the_cent` |
| An incremental model that drifts from the truth | Day-by-day incremental build compared with one full refresh | `test_incremental_staging_gives_the_same_result_as_a_full_refresh` |
| A data test failing | Reported by name; Dagster run fails; downstream models skipped | `test_a_failing_data_test_is_reported_by_name` |

## Measured: why the lookback exists

Run once a day over a 45-day simulated history in which ~3% of changes become visible 4 to 30
hours late, then compared record by record with the source ([details](docs/incremental-loading.md)):

| Lookback | Orders left stale | Rows re-read |
|---|---|---|
| 0 h (the naive approach) | **26** | 243 |
| 12 h | 9 | 1,572 |
| 24 h | 1 | 2,669 |
| **36 h** | **0** | 3,760 |

The right lookback for a real source depends on that source's actual lag; these are the
simulator's numbers.

## How it fits together

```mermaid
flowchart LR
    API["Shop API"] -->|"since watermark - lookback"| RAW["raw.*<br/>every version, as JSON"]
    RAW --> STG["staging<br/>latest, typed"] --> INT["intermediate<br/>validity checks"] --> MARTS["marts<br/>facts, dims, daily revenue"]
    INT --> REJ["orders_rejected<br/>with reasons"]
    DAG["Dagster: schedule, retries,<br/>asset checks"] -.-> RAW
    DAG -.-> STG
```

* **Extract/load** (Python): `client.py`, `ingest.py`, `warehouse.py`
* **Transform** (dbt, 12 models and seeds, 36 tests): `dbt/`
* **Orchestrate** (Dagster): `orchestration.py`: 15 assets, 36 asset checks (the 32
  single-model dbt tests plus quarantine-rate and reject-rate checks), a job, a 02:00 UTC
  schedule, retries on ingestion. The 4 multi-model dbt tests are not asset checks, but a
  failure still fails the run (tested)
* **Source** (simulated): `sim/`

More in [docs/architecture.md](docs/architecture.md), [docs/data-quality.md](docs/data-quality.md)
and [docs/operations.md](docs/operations.md) (failure handling, reprocessing, scaling notes).

## Commands

| Command | What it does |
|---|---|
| `shopelt run [--full-refresh] [--lookback-hours N] [--skip-dbt]` | Ingest, then `dbt build` |
| `shopelt status` | Watermarks, last batches, raw row counts |
| `shopelt serve` | The simulated API (clock advances with `POST /_sim/advance`) |
| `shopelt reconcile` | Compare the revenue mart with ground truth |
| `shopelt demo [--days N]` | The whole thing offline, a simulated day at a time |
| `make test` / `make test-all` | Fast loop (50 tests) / everything as CI runs it (54) |

## Limits

* **Simulated source, DuckDB only.** The dbt SQL is mostly portable, but the load step
  (row-by-row inserts) is sized for thousands of records, not millions; see the scaling notes.
* **One writer.** DuckDB allows one writing process, so ingestion is sequential and a run
  cannot overlap another.
* **No deletes, no renamed fields.** Additive schema drift is handled; a field changing name or
  meaning is only caught indirectly. No freshness monitoring. See
  [docs/data-quality.md](docs/data-quality.md#gaps-to-know-about).
* **dbt overhead.** Each run pays ~6 s of dbt start-up and parsing, whatever the data size.

MIT licensed.
