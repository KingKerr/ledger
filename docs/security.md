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

## Red-team findings and fixes

The red-team suite (`ledger redteam`, report in `docs/redteam_report.md`) attacks the access
layer under a weakened policy and the hardened one.

| Finding | Fix |
|---|---|
| Self-asserted roles | Principals are verified against a user registry |
| Differencing across metric versions and bases at department level | Department slices only for the current version and the latest basis |
| Hidden attrition numerators recoverable from rate x headcount | Small positive event counts suppressed, with complementary suppression |
| Same pseudonym across datasets enabled profile linkage | Pseudonyms scoped per dataset |
| k-anonymity covered only (dept, level) | k-anonymity over every visible attribute, including salary band; analysts get fewer attributes |
| Default salt made pseudonyms reversible | Salt must come from `LEDGER_PII_SALT`; no silent default |
| Snapshot differencing through time-travel parameters | Time travel limited to privileged roles |
| Repeated queries could pull unlimited rows | Daily row budget per role, enforced from the audit log |

## Residual risks

- When two or more department cells are hidden, their sum is inferable from the company total.
- Zero counts are not suppressed, and company-wide totals are not suppressed.
- Truncating the newest audit entries is not detectable without an external anchor.
- The daily budget counts rows, so many cheap aggregate queries are not limited.
- Enforcement lives in this layer. Direct file access bypasses it, and any natural-language or
  agent interface must call the same layer.