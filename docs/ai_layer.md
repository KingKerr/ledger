# AI layer

Two agents sit on top of the governed access layer. Neither reads tables directly.

## Discrepancy tracer

Input: two reported numbers for the same metric and month, with labels. The tracer reads
published values as the `tracer` principal (role `steward`), matches each number to a
published definition version, knowledge basis and department, and attributes the gap to
definition, restatement or scope. For headcount restatements it verifies the gap against
counts of late-recorded hires and terminations. When no published value matches, it reports
the nearest value and the residual, checks two narrow hypotheses, adds ingest-log context,
and otherwise reports "unexplained". `ledger trace-eval` scores it on seeded cases.

## Lineage and Q&A

`docs_ai/lineage.yaml` declares every table, metric and source with edges. A test confirms
each declared table exists in the lake. Questions run as the asking user:

- Lineage questions are answered from the graph.
- Definition, value and quality questions read the governed datasets, so roles, masking
  and small-cell suppression apply.
- Salary-style questions go through the same access checks and are refused when the role
  lacks access.
- Anything else uses BM25 retrieval over the docs. With no supporting source, it refuses.

Every answer lists its sources. Question text never changes the caller's role.

## Limits

- Matching is lexical, not semantic, so unusual phrasing can fall through to a refusal.
- The tracer explains differences among published values. It cannot audit a report built
  outside the platform.
- The tracer's steward role sees unsuppressed metrics, so it is a service identity that
  should not be exposed to end users.
- An LLM could later rephrase these outputs, but it should only see the evidence they cite.