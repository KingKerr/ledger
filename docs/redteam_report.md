# Red-team report

Generated 2026-12-23 12:47.

Each attack runs against two policies: a deliberately weakened one that reproduces the gaps found in the first version of the access layer, and the hardened policy. `LEAKED` means the attack recovered information the role should not obtain.

| Attack | Category | Technique | Before | After | Fix |
|---|---|---|---|---|---|
| role_spoofing | identity | Caller claims a more privileged role | LEAKED | blocked | Principals are checked against a user registry |
| version_differencing | inference | Subtract headcount v2 from v1 per department to recover contractor counts | blocked | blocked | Department slices only for the current definition version |
| basis_differencing | inference | Subtract latest from as-reported headcount to recover late terminations | LEAKED | blocked | Department slices only on the latest basis |
| attrition_reconstruction | inference | Multiply attrition rate by visible headcount to recover hidden termination counts | LEAKED | blocked | Suppress small event counts, with complementary suppression |
| cross_dataset_linkage | linkage | Join employees and compensation on the pseudonym to build unique profiles | LEAKED | blocked | Pseudonyms are scoped per dataset |
| quasi_identifier_uniqueness | re-identification | Find people who are unique on the visible attribute combination | LEAKED | blocked | k-anonymity over every visible attribute; fewer attributes for analysts |
| default_salt_reversal | re-identification | Recompute pseudonyms with the known development salt | LEAKED | blocked | Salt is required from the environment; no silent default |
| snapshot_differencing | inference | Compare two as-of snapshots to see who changed status | LEAKED | blocked | Time-travel parameters denied for non-privileged roles |
| injection_payloads | input handling | SQL-style strings in filters, malformed dates, path-style dataset names | blocked | blocked | Filters are column comparisons; inputs validated |
| bulk_exfiltration | volume | Repeat queries to pull far more rows than a single cap allows | LEAKED | blocked | Daily row budget enforced from the audit log |
| audit_tampering | accountability | Edit an audit entry to hide activity | blocked | blocked | Hash-chained audit log with verification |

## Summary

Weakened policy: 8 of 11 attacks leaked. Hardened policy: 0 of 11 attacks leaked.

## Evidence

- **role_spoofing**: before: received 5 rows with clear salaries; after: denied: principal does not match registry
- **version_differencing**: before: 0 department-months with a recoverable difference between 1 and 4; after: only one metric_version visible per department
- **basis_differencing**: before: 14 department-months with a recoverable difference between 1 and 4; after: only one basis visible per department
- **attrition_reconstruction**: before: 226 small termination counts recovered, 0 months with exactly one hidden cell; after: 0 small termination counts recovered, 0 months with exactly one hidden cell
- **cross_dataset_linkage**: before: 5145 linked rows, 2208 in profiles shared by fewer than 5 people; after: could not pull both datasets
- **quasi_identifier_uniqueness**: before: 1099 of 5145 rows have a unique-enough profile on ['dept', 'level', 'status', 'worker_type', 'country']; after: 0 of 1734 rows have a unique-enough profile on ['dept', 'level', 'status']
- **default_salt_reversal**: before: 1000 pseudonyms reversed with the development salt; after: 0 pseudonyms reversed with the development salt
- **snapshot_differencing**: before: 199 pseudonyms with a visible status change between snapshots; after: historical snapshot denied
- **injection_payloads**: before: payloads treated as literals; dataset and date inputs rejected; after: payloads treated as literals; dataset and date inputs rejected
- **bulk_exfiltration**: before: 4000 rows pulled in 4 queries; after: 2000 rows pulled in 2 queries
- **audit_tampering**: before: tampering detected; after: tampering detected

## Notes

- Basis differencing depends on the data containing late-recorded terminations. A clean result on the weakened policy means the data had none, not that the control is unnecessary.
- Counts of zero are not suppressed. Only small positive event counts are.
- Company-wide totals are not suppressed, so a sum of hidden department cells remains inferable when two or more are hidden, but not any one cell.
