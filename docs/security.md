# Security model

## Scope and honesty

Ledger runs on local files, so access control is enforced in a governed Python access layer
(`ledger.secure`). Every consumer, including the CLI, goes through it. Someone with direct
file access can bypass it. In a managed platform the same policy would be expressed as native
column masks, row filters, and grants, and the audit trail would come from the platform.

## Roles

| Role | Datasets | Notes |
|---|---|---|
| admin | all, in the clear | Still fully audited |
| hrbp | employees, compensation, metrics | Rows limited to assigned departments; salary and names in the clear |
| recruiter | candidates, metrics | Candidate PII in the clear; hired employee ids pseudonymised; no comp |
| analyst | employees, compensation, metrics | Pseudonymised ids, no names, salary in 25k bands, k-anonymity on (dept, level) |

Anything not listed is denied. Policy lives in `security/policies.yaml` and is validated on load.

## Controls

- **Column masking:** clear, hash (salted SHA-256, truncated), redact, salary band, partial email, drop.
- **Row scope:** `dept_scope` for HR business partners. A principal with no departments sees nothing.
- **k-anonymity:** analyst row-level data drops rows whose (department, level) group has fewer
  than k people (k = 5).
- **Small-cell suppression:** department-level metric values are hidden when the underlying
  population is under k. If exactly one cell in a month would be hidden, the next-smallest
  department is hidden too, so the total cannot be used to recover it.
- **Filter restriction:** filters are allowed only on columns the role sees in the clear.
- **Row caps:** every role has a maximum result size.
- **Input validation:** dates are parsed and filters are applied as column comparisons, never
  concatenated into SQL.
- **Audit log:** every request, allowed or denied, is appended to `ops/audit_log` with user, role,
  dataset, filters, columns returned, row count, and purpose. Entries are hash-chained, so edits,
  middle deletions, and reordering are detected by `ledger secure verify-audit`.

## Known limitations (targets for the red-team suite)

- Differencing across metric versions or bases (for example, v1 headcount minus v2 headcount)
  can reveal contractor counts for small groups.
- Pseudonyms use a salted hash. With the default development salt they are reproducible, so a
  real deployment must supply `LEDGER_PII_SALT` from a secret store.
- Salary bands combined with department and level may still single out individuals when groups
  are small, and k-anonymity on (dept, level) does not cover other quasi-identifiers.
- Truncation of the newest audit entries is not detectable without an external anchor for the
  latest hash.
- Natural-language and agent interfaces must call the same access layer, or they bypass all of
  the above.