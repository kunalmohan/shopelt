# Operating the pipeline

## Running it

```bash
make serve        # terminal 1: the simulated shop API on :8750 (clock 10 days into the history)
make run          # terminal 2: ingest, then dbt build + test
shopelt status    # watermarks, recent batches, raw row counts
shopelt reconcile # compare the revenue mart with the simulator's ground truth
make ui           # Dagster at http://localhost:3000 (assets, checks, runs, the daily schedule)
```

Advance the simulated source to see an incremental run:
`curl -X POST 'http://127.0.0.1:8750/_sim/advance?hours=24'`, then `make run` again.

## What happens when things go wrong

| Situation | What the pipeline does | What you do |
|---|---|---|
| API returns 429 / 5xx / times out | Retries with exponential backoff and jitter (honours `Retry-After`), up to 5 times | Nothing, unless it gives up |
| API still failing after retries | That entity's batch rolls back and is logged as `failed`; the other entities still load; dbt is **not** run; the run fails | Fix the API or wait. The next run starts from the same watermark; nothing is lost or duplicated |
| Token rejected (401/403) | Fails immediately, no retries, message names `SHOP_API_TOKEN` | Fix the token |
| Response is 200 but not the expected JSON | Raises (an empty page would silently end the extraction and advance the watermark) | Look at the API |
| A record has no id or no usable `updated_at` | Quarantined with the reason in `raw.quarantine`; the rest of the batch loads | Check `quarantine_rate_is_low`; if it spikes, the API changed |
| An order fails business rules | Excluded from marts, listed in `marts.orders_rejected` with the reason; `rejected_rate_is_low` warns above 2% | Tell the source team; fix or extend the rule |
| A dbt test fails | `dbt build` skips the models downstream of it; the Dagster run fails and names the test | Look at the failing test's rows, fix data or rule |
| The process dies mid-batch | The batch's transaction never committed: no partial data, watermark unchanged | Re-run |
| The same data is delivered twice | Skipped by the (id, updated_at, payload hash) key; counted as `duplicates` | Nothing |

## Reprocessing

* **Rebuild all models from raw:** `shopelt run --full-refresh` (re-reads the API from the
  beginning, which is idempotent, and rebuilds the incremental model).
* **Rebuild models only:** `dbt build --full-refresh` with `SHOPELT_DB` set, since raw is complete.
  This is the cheap, common fix after changing SQL.
* **Widen the lookback** for a run if the source is known to have been lagging:
  `shopelt run --lookback-hours 96`.

## Adopting a new field from the API

It is already in `raw.*.payload` the moment the API sends it. To use it: add one line to the
staging model (`json_extract_string(payload, '$.new_field') as new_field`), add a test, run
`dbt build --full-refresh --select stg_orders+`. The rebuild reads the raw JSON again, so every
row received since the field appeared is filled in; earlier rows never had it and stay `NULL`.

## Scheduling

The Dagster job `shop_pipeline` is scheduled daily at 02:00 UTC (`daily_schedule` in
`orchestration.py`). Dagster retries the ingestion step up to twice with exponential backoff starting at
30 s (`SHOPELT_RETRY_DELAY` changes the base). Because ingestion is idempotent, a retry or a
manual re-run can never duplicate rows.

Each dbt run adds roughly 6 seconds of fixed overhead (interpreter start-up and parsing,
about 2.5 s of it just importing dbt) regardless of data size; that is why the demo takes
seconds per simulated day and why this design suits a nightly batch rather than a
minute-by-minute one.

## Scaling notes (not measured; this project runs on a few thousand rows)

* **Row-by-row inserts** in `ingest.py` are fine for thousands of records per run and wrong for
  millions. The replacement is staging each page into a temporary table and one
  `INSERT ... SELECT ... WHERE NOT EXISTS` (or `MERGE`), or writing Parquet and loading in bulk.
  The dedupe key and the transaction boundary stay the same.
* **The lookback re-reads recent history every run.** Its cost grows with the daily volume; the
  demo shows it (the "re-read" column). If that becomes expensive, shorten the lookback only if
  the source's real worst-case lag allows it.
* **`stg_orders` is incremental; the rest are tables rebuilt each run.** That is right while
  rebuilds take seconds. At scale, `stg_order_items` and the marts become incremental too, using
  the same pattern and the same "incremental equals full-refresh" test.
* **A different warehouse** removes the single-writer constraint, so Dagster could ingest the
  entities in parallel and the multi-asset would split into three.
