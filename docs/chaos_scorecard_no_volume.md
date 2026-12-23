# Chaos scorecard

Generated 2026-12-23 01:23. Batch-volume check: disabled.

Each scenario injects a fault into the latest delivery, runs the pipeline with its gates, and
classifies the outcome:

- **contained**: stopped before silver was rebuilt (contract rejection or a blocking gate).
- **caught_late**: a check failed only after silver and gold had been rebuilt.
- **warned**: flagged at warning level, pipeline continued.
- **absorbed**: nothing flagged and downstream tables are identical to a clean run.
- **missed**: nothing flagged but downstream tables differ from a clean run.
- **restatement_ok**: a legitimate late record changed history exactly as the bitemporal model
  says it should (the as-reported view is unchanged, the latest view is restated).

"Rows affected" counts rows in silver and gold that differ from a clean run. Recovery time is the
time from detection until the recovered tables match the clean run and all checks pass.

| Scenario | Fault | Expected | Actual | Match | Detected by | Detect (s) | Recovery (s) | Rows affected |
|---|---|---|---|---|---|---|---|---|
| missing_column | Delivery drops a required column (schema drift) | contained | contained | yes | hris_batch_rejected_by_contract | 8.2 | 12.1 | 0 |
| extra_column | Delivery adds an unexpected column | warned | warned | yes | hris_contract_warning | 3.8 | 17.4 | 0 |
| null_spike | Department is null on every hire row | contained | contained | yes | hris_quarantine_rate | 3.7 | 10.4 | 0 |
| duplicate_rows | 25% of rows delivered twice (retry storm) | absorbed | absorbed | yes | nothing | n/a | n/a | 0 |
| truncated_delivery | Only 25% of HRIS rows arrive (valid but incomplete) | caught_late | caught_late | yes | ats_hired_employees_exist | 10.7 | 9.3 | 480 |
| silent_salary_scaling | 15% of salaries inflated 1.8x (plausible values) | missed | missed | yes | nothing | n/a | n/a | 22 |
| late_terminations | 30 terminations recorded months after they took effect | restatement_ok | restatement_ok | yes | nothing | n/a | n/a | 1291 |
| backdated_promotions | 25 promotions recorded months after they took effect | restatement_ok | restatement_ok | yes | nothing | n/a | n/a | 184 |

## Summary

8 of 8 scenarios matched expectations. 1 absorbed, 1 caught_late, 2 contained, 1 missed, 2 restatement_ok, 1 warned.

## Known gaps

- **silent_salary_scaling**: 15% of salaries inflated 1.8x (plausible values). No current check detects it.
