# Chaos scorecard

Generated 2026-12-23 01:03. Batch-volume check: enabled.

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
| missing_column | Delivery drops a required column (schema drift) | contained | contained | yes | hris_batch_rejected_by_contract | 11.8 | 21.3 | 0 |

## Summary

1 of 1 scenarios matched expectations. 1 contained.

