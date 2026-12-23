# Metrics catalog

All metrics are defined in [`metrics/metrics.yaml`](../metrics/metrics.yaml), and the gold build
reads its parameters from that file. Each metric has one or more numbered versions and one
current version. Old versions stay computable, so a report that used an older definition can be
reproduced and explained.

## Definitions

| Metric | Version | Formula | Why this version exists |
|---|---|---|---|
| `headcount` | 1 | Count of workers with status `active` at month end, employees and contractors | Counts everyone who works for the company. Useful for capacity and cost views. |
| `headcount` | 2 (current) | Count of workers with status `active` at month end, `worker_type = employee` only | Matches how People Analytics usually reports headcount. Contractors are not employees and are not part of attrition, so this keeps headcount and attrition on the same population. |
| `attrition_rate` | 1 | Employee terminations in the month / month-end headcount (v2 headcount definition) | Simple to compute and explain. It understates attrition when the workforce is growing and overstates it when shrinking, because the denominator is the end-of-month population. |
| `attrition_rate` | 2 (current) | Employee terminations in the month / average of start-of-month and end-of-month headcount | The standard convention. The average denominator reflects the population that was actually exposed to leaving during the month. |
| `time_to_hire_days` | 1 | Mean days from application date to offer date, grouped by the month of the start date | Measures recruiting speed up to the offer. It excludes notice periods and start-date scheduling. |
| `time_to_hire_days` | 2 (current) | Mean days from application date to start date, grouped by the month of the start date | Measures the full wait from applying to starting, which is what a candidate experiences. It is longer than v1 by the offer-to-start gap. |

## Computation details

**Headcount**
- A worker is counted if, at the month-end date, the employee's valid-time segment has status
  `active`. Terminated workers are excluded from the effective termination date onward.
- Each metric is also sliced by department, plus an `ALL` row. The department slices sum to
  `ALL`.

**Attrition rate**
- A termination counts in the month containing its effective date, so a termination recorded late
  still lands in the month it took effect (see the bases below).
- Only employees count, in both versions. Contractors are excluded.
- A person hired and terminated in the same month counts as a termination but appears in neither
  the start nor the end headcount.
- The value is a monthly rate, not annualized. When the denominator is zero, the value is null.

**Time to hire**
- Source is the ATS feed, deduplicated by application id and joined to the HRIS hire event for
  the start date. Only applications with status `hired` are included.
- The numerator and denominator (total days and number of hires) are stored with each value, so
  every average can be audited.

## Knowledge bases

Every headcount and attrition value is computed twice, because the data is bitemporal (see
[bitemporal.md](bitemporal.md)).

| Basis | Knowledge date used | What it answers |
|---|---|---|
| `latest` | The most recent data available | What do we now believe happened in that month? |
| `as_reported` | Month end plus 5 days | What would the report have said when it was first published? |

The gap between the two is the restatement caused by late terminations and corrections. For
`attrition_rate` on the `as_reported` basis, the start-of-month headcount is the previous month's
as-reported figure, as published at that time. Time to hire has only the `latest` basis, because
the ATS feed is not bitemporal.

## Output tables

| Table | Grain | Key columns |
|---|---|---|
| `gold/metrics_monthly` | month x metric x version x basis x department | `month_end`, `metric`, `metric_version`, `basis`, `dept`, `value`, `numerator`, `denominator` |
| `gold/metric_definitions` | metric x version | `metric`, `version`, `is_current`, `description`, `params` |

## Checks that back these numbers

- Headcount v1 and v2 equal the generator's ground-truth totals at every month end.
- Department slices sum to the `ALL` row.
- Attrition numerators equal an independent recount of terminations from the raw feed.
- Attrition rates fall between 0 and 1, and v1 differs from v2.
- As-reported headcount is never below the latest figure, because late terminations only add people
  to earlier months.
- Time-to-hire values fall inside the ranges the generator produces.

## Known limitations

- Department is the department at hire. The synthetic data has no transfers.
- The 5-day reporting lag is a constant (`REPORT_LAG_DAYS` in `gold.py`).
- Attrition is not split into voluntary and involuntary, since the source has no termination
  reason.
- Metrics are monthly. Quarterly and annual rollups are not built.

## Changing a definition

1. Add a new version block to `metrics/metrics.yaml` with a plain-language description and its
   parameters.
2. Update the computation in `gold.py` only if the new version needs a new parameter.
3. Move `current_version` once downstream consumers are ready.
4. Add or update tests, and record the reason in a decision record under `docs/decisions/`.