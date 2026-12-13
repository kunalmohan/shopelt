# Incremental loading and the late-data problem

## The naive approach and why it loses data

The obvious incremental load remembers the highest `updated_at` it has seen and next time
asks for "everything after that". It is correct only if a change becomes visible to API
clients at the moment of its `updated_at`. Real sources break this constantly: replication
lag, a long transaction that commits later, a delayed event. A change stamped 10:00 that
appears at 14:00 is *behind* a watermark already advanced past 10:00. The pipeline never asks
for it again, and nothing errors.

The simulated source reproduces this: about 3% of record versions (137 of 4,047 in the 45-day
history) become visible 4 to 30 hours after their `updated_at`.

## The approach: re-read a lookback window, deduplicate

Each run asks for everything since `watermark - lookback`. Rows already loaded are recognised
by their key `(id, updated_at, payload hash)` and skipped, so re-reading the recent past is
harmless to the data and costs only read volume.

```text
run N     asks for [watermark - 36h, now)   -> new rows loaded, old rows counted as duplicates
watermark = highest updated_at actually received   (never the run time)
```

## Measured effect

The pipeline run once a day over the 45-day simulated history (seed 11), while the source's
clock advances a day at a time, then compared record by record with the source's final state
(`tests/test_ingest.py` asserts that 36 h reproduces the source exactly and that 0 h does
not; the other rows were measured with the same procedure):

| Lookback | Records left stale (orders / customers) | Rows re-read over the whole run |
|---|---|---|
| 0 h | **26** / 4 | 243 |
| 12 h | 9 / 1 | 1,572 |
| 24 h | 1 / 0 | 2,669 |
| **36 h** | **0 / 0** | 3,760 |

A stale record is one whose newest version never reached the warehouse: for example an order
the warehouse still shows as `paid` that the source already shows as `shipped`, which misreports
status counts. The simulation's worst lag is 30 hours, so 36 hours is the first setting that
is exactly right; 24 hours is almost right, which is the dangerous kind of wrong.

**What this does not tell you.** The right lookback for a real source is a property of that
source and has to be measured or asked for. The numbers above are for the simulator's lag
distribution, not a general rule.

## Why the other pieces are shaped the way they are

* **The watermark is the highest `updated_at` received**, not the time the run happened.
  If a run reads a partial result, it cannot advance past data it did not see.
* **One transaction per batch.** The inserts, quarantined records, batch log row and the
  watermark commit together. A crash or an exhausted retry rolls everything back, so there is
  no state in which the watermark has moved but the data has not.
* **Keyset pagination** (cursor = `updated_at|id`) so records changing while the client pages
  cannot make it skip or repeat rows, which offset pagination does.
* **Same timestamp, different content is kept.** Timestamps have limited resolution; two edits
  in one second would collide on `(id, updated_at)` alone, so the payload hash is part of the key.
  Staging breaks ties by load time.
* **`_loaded_at` must not go backwards.** The incremental dbt model reads raw rows with
  `_loaded_at >=` the newest one it has staged. A clock that moves backwards between runs could
  hide rows. The `>=` (re-reading the boundary, protected by an `updated_at` guard) tolerates
  batches that share a timestamp, but not a rewound clock.

## Incremental models: proving they are right

`stg_orders` is an incremental dbt model. An incremental model can be wrong in a way a table
cannot: its result depends on history. The test that guards it
(`test_incremental_staging_gives_the_same_result_as_a_full_refresh`) runs the pipeline day by
day, building after every day, and compares the staged orders, the order facts, the daily
revenue and the rejected orders with a single full build of the same data. They must be
identical. That check is the definition of a correct incremental model.
