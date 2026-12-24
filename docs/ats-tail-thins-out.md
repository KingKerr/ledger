# ATS tail thins out (known data artifact)

The generator writes ATS applications only for people hired by the dataset end date, so
applications from roughly the last 120 days that would lead to later hires are missing.
Monthly ATS volume therefore drops in the final two months (about 300 rows a month, then
215 and 73). `ats_batch_volume` flags the latest batch in the chaos baseline.

A real ATS holds open applications in that window. Fix: generate open applications for the
final months. Not done, because it changes the dataset and every downstream result.

Batch-volume checks run per delivery, in Dagster asset checks and the chaos harness.
`ledger check` covers whole-lake health and does not include them.