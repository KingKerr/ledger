# Bitemporal model

People data changes, and it is also reported late and corrected afterwards. Ledger tracks two
timelines so a report can be reproduced exactly as it looked on any past date.

- **Valid time** is when something was true in the real world (the effective date).
- **Recorded time** is when our systems learned it (the recorded date).

Every silver history row carries `valid_from`, `valid_to`, `recorded_from`, and `recorded_to`.
Intervals are half-open (`from <= date < to`), and an open end is `9999-12-31`.

## The query rule

A row applies at valid date `v` and known date `k` when:
valid_from <= v < valid_to AND recorded_from <= k < recorded_to


Example: "headcount on March 31, as known on April 5" is `as_of(valid=2026-03-31, known=2026-04-05)`.

## How history is built

Silver treats the cleaned event log as the source of truth and derives the history from it:

1. Each distinct `recorded_date` for an employee starts a **knowledge epoch**.
2. For each epoch, take every event recorded on or before it and order them by effective date,
   then recorded date, then event id.
3. Carry attributes forward in that order. A later event overrides an earlier one, and attributes
   it does not mention are kept.
4. Each event starts a valid-time segment, which ends where the next one begins.
5. An epoch runs until the employee's next epoch starts.

Nothing is ever overwritten. New information adds an epoch.

## Worked example: a backdated promotion

Employee EMP00001 is hired January 5 at level 3. A promotion effective March 15 is only recorded
on June 20.

| valid_from | valid_to | recorded_from | recorded_to | level |
|---|---|---|---|---|
| 2026-01-05 | 9999-12-31 | 2026-01-05 | 2026-06-20 | 3 |
| 2026-01-05 | 2026-03-15 | 2026-06-20 | 9999-12-31 | 3 |
| 2026-03-15 | 9999-12-31 | 2026-06-20 | 9999-12-31 | 4 |

For valid date April 1:

- Known May 1 matches row 1, so the level is 3.
- Known July 1 matches row 3, so the level is 4.

A report run in May stays reproducible, and the later view shows the restatement.

## Worked example: a late termination

EMP00002 is terminated effective April 30 but recorded on June 15.

| valid_from | valid_to | recorded_from | recorded_to | status |
|---|---|---|---|---|
| 2026-01-05 | 9999-12-31 | 2026-01-05 | 2026-06-15 | active |
| 2026-01-05 | 2026-04-30 | 2026-06-15 | 9999-12-31 | active |
| 2026-04-30 | 9999-12-31 | 2026-06-15 | 9999-12-31 | terminated |

Headcount for May 31 is one higher when known on June 1 than when known on June 30. The
`ledger restate` command reports exactly that difference.

## Corrections

A correction event points at the event it fixes. Silver applies two rules:

- It takes the original's **effective date**, so the fix lands on the same valid-time segment.
- Its **recorded date** is the later of its own and the original's. Otherwise a correction known
  before the thing it corrects could lose to the original on the ordering rule.

For a merit increase recorded March 16 (103,000) and corrected on May 1 (105,000), a query known
on April 1 returns 103,000, and one known on May 2 returns 105,000.

## Cleaning rules that protect the model

- Retried duplicates collapse on (employee, event type, effective date), keeping the earliest
  recorded copy, so retries do not create fake knowledge epochs.
- Comp events for employees with no hire record go to `silver/rejects_comp` with
  `orphan_employee`.
- Corrections whose target cannot be found go there with `correction_target_missing`.

## Verification

A test compares silver headcount at every month-end, for employees and for employees plus
contractors, against the generator's independently computed truth table. Fixture tests cover
backdated changes, late terminations, duplicates, corrections, and orphans.

## Limits and trade-offs

- Epochs are not compressed, so an employee with `n` events produces on the order of `n^2 / 2`
  rows. That is fine at this scale. Merging consecutive epochs with identical segments is the
  obvious optimisation.
- Dates have day granularity, so same-day knowledge changes are indistinguishable.
- The history is rebuilt in full on each run. Incremental builds would require handling epoch
  boundaries carefully.