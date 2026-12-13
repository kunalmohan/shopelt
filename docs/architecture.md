# Architecture

```mermaid
flowchart LR
    API["Shop API<br/>(simulated, over HTTP)"] -->|"pages since watermark - lookback"| IN
    subgraph DW["DuckDB warehouse"]
        direction LR
        RAW["raw.*<br/>every version, as JSON<br/>+ quarantine + batch log"] --> STG["staging<br/>latest version, typed"]
        STG --> INT["intermediate<br/>validity checks"]
        INT --> MARTS["marts<br/>facts, dims, daily revenue,<br/>orders_rejected"]
    end
    IN["ingest.py<br/>incremental, idempotent,<br/>atomic per batch"] --> RAW
    DAG["Dagster<br/>asset graph, checks,<br/>schedule, retries"] -. runs .-> IN
    DAG -. runs .-> DBT["dbt build<br/>(subprocess)"]
    DBT --> STG
```

Extract and load are Python; transform is dbt SQL; Dagster owns when things run and what
"healthy" means. Each layer can be understood and replaced on its own.

## Modules

```text
src/shopelt/
  sim/world.py     the simulated shop: records over time, with ground truth
  sim/server.py    the same shop as a real HTTP API (paging, auth, faults, a clock)
  client.py        HTTP client: retries, backoff, pagination guards
  warehouse.py     DuckDB connection and the raw layer's tables
  ingest.py        watermark + lookback, idempotent keyed inserts, atomic batches
  transform.py     run dbt in a subprocess, return its results as data
  pipeline.py      ingest then transform, as plain Python
  orchestration.py the Dagster project
  cli.py           run, status, serve, reconcile, demo
dbt/
  models/staging         latest version of each record, typed (stg_orders is incremental)
  models/intermediate    int_orders_checked: validity checks with a reject reason
  models/marts           fct_orders, fct_order_items, dim_*, mart_daily_revenue, orders_rejected
  seeds/fx_rates.csv     fixed rates, so revenue is reproducible
  tests/ and schema.yml  36 data tests (32 schema tests, 4 multi-model invariants)
```

## Decisions

**The raw layer keeps everything, untouched.** `raw.orders` has one row per version of an
order ever received, with the original JSON. Cleaning happens in dbt. When a transformation
bug is found, the fix is to correct SQL and rebuild; nothing has to be re-fetched, and nothing
the source later overwrites is lost. The cost is storage, which is cheap compared with being
unable to explain a number.

**Parse JSON by name, so drift cannot break the pipeline.** Staging extracts fields with
`json_extract_string(payload, '$.field')`. A field the API starts sending (the simulation adds
`coupon_code` and `marketing_opt_in` mid-history) lands in raw immediately and is ignored by
staging until someone adds a line; a missing field becomes `NULL`, not an error. The trade-off
is real: a *renamed* field silently becomes `NULL` too, which is why validation checks (not
null, accepted values, the reject rate) sit downstream. See [data-quality.md](data-quality.md).

**Invalid data is rejected visibly, not dropped.** Orders that fail business rules (unknown
customer, non-positive quantity, missing currency, unrecognised status) get a `reject_reason`
in `int_orders_checked`, stay out of every mart, and are listed in `orders_rejected`.
`assert_every_order_is_accounted_for` proves nothing falls between the two.

**Money is exact.** Cents are integers; FX rates are `DECIMAL(10,4)`; conversion is
`cents * rate * 0.01` (all decimal); the daily figure is rounded once, after summing. The
Python ground truth uses the same arithmetic, which is why the reconciliation can demand an
exact match instead of "within a tolerance".

**dbt runs in a subprocess.** dbt-duckdb keeps its connection open after an in-process run,
and DuckDB then refuses a second connection to the file from the same process with different
settings. A child process releases the file when it exits. Results are read from dbt's own
`run_results.json`.

**One Dagster asset for all raw tables.** Dagster would otherwise run three ingestion assets in
parallel and DuckDB allows one writer. The multi-asset loads the entities in turn, over one
connection, and still shows three assets, each with its own row counts. Its asset keys
(`raw/orders`...) are the ones dbt's sources use, which is what joins the two halves into one
lineage graph. dbt's models and their tests come from dbt's manifest, so none of it is declared
twice.

**If ingestion fails, dbt does not run.** Building marts on a half-loaded raw layer would
publish numbers that look fine and are wrong. Each batch is atomic, so the raw layer is always
consistent, and the next run resumes from the same watermark.

## What is deliberately not here

* **A real warehouse.** DuckDB stands in for Snowflake, BigQuery or Postgres. The dbt SQL is
  portable apart from DuckDB's JSON functions and `QUALIFY`/`GROUP BY ALL` conveniences, which
  most warehouses also support. Moving would mean a different adapter and a different load step
  (a bulk `COPY`, not row inserts).
* **Concurrency.** One run at a time, by design (single writer). That is fine for a nightly
  batch of this size; see [operations.md](operations.md) for what changes at scale.
* **Deletes.** The simulated API has no tombstones. Hard deletes in a source need a separate
  mechanism (soft-delete flags, periodic key reconciliation) that this project does not model.
* **Renamed or retyped fields.** Additive drift is handled and tested; a field changing meaning
  is caught only by the tests and checks, not repaired.
* **Streaming / CDC.** This is batch, pull-based, and incremental by `updated_at`.
