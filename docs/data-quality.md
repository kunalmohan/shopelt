# Data quality

Quality is enforced in layers, each catching a different kind of problem. None is enough alone.

| Layer | Where | Catches | Does not catch |
|---|---|---|---|
| Transport | `client.py` | Non-JSON or wrong-shaped 200 responses, a cursor that never advances, runaway pagination, rejected tokens | Anything about content |
| Ingest contract | `ingest.py` | Records with no id or no parseable `updated_at` (quarantined with a reason) | Anything that has an id and a timestamp |
| Typed staging | dbt staging | Wrong types become `NULL` (`try_cast`) instead of failing the run | A value that is the right type and wrong |
| Business rules | `int_orders_checked` | Unknown customer, non-positive quantity, invalid price, missing currency, unrecognised status, no lines | Plausible nonsense (a price ten times too high) |
| Data tests | dbt `schema.yml` | Duplicate or null keys, broken foreign keys, values outside the allowed set, non-positive revenue | Anything not stated as a test |
| Invariants | `dbt/tests/*.sql` | Order totals that differ from their lines; orders that vanish between staging and marts; rejected orders reaching marts; daily revenue disagreeing with order facts | Errors that preserve those invariants |
| Rate checks | Dagster asset checks | A sudden rise in quarantined or rejected records (the signature of a changed source) | A slow drift below the thresholds |
| Reconciliation | `shopelt reconcile`, tests | Any difference from an independent computation of the same number | Only possible where one exists |

## Rejection is visible

A rejected order is not deleted. `marts.orders_rejected` lists it with a reason, and a test
proves every staged order is either a fact or a rejection (`assert_every_order_is_accounted_for`).
`rejected_rate_is_low` warns above 2%. In the simulated history 4 of 983 orders (0.4%) are
malformed; all 4 are rejected and none reach the revenue totals, which the reconciliation
verifies against the source's own list of bad orders.

## Reconciliation, and its limit

The strongest check here is not a dbt test: the daily revenue mart is compared with a number
computed independently from the source's ground truth, to the cent. All 45 days match
(`tests/test_transform.py`, `shopelt reconcile`, and `shopelt demo`).

That is only possible because the source is simulated and its truth is known. A real project
rarely has a reference, so the same idea has to be approximated: compare a mart total with the
finance system's report for the same period, or with a count from the source database. The
value of the exercise here is that it shows what such a check can find that unit-level tests
cannot.

## Gaps to know about

* **No freshness monitoring.** Nothing alerts if the pipeline stops running, because the
  simulated source's clock is not the wall clock. In production add dbt source freshness or a
  Dagster freshness policy on the raw assets.
* **A renamed source field becomes `NULL`**, not an error. It is caught only indirectly: for a
  key field such as `customer_id`, orders become "unknown customer", the reject rate jumps, and
  `rejected_rate_is_low` warns. A renamed optional field would pass unnoticed.
* **Thresholds are guesses.** 1% quarantine and 2% reject are reasonable defaults for this
  data, not derived from anything.
* **No row-level lineage of corrections.** If a record is corrected at the source, the new
  version replaces the old in staging; the raw layer keeps both.
