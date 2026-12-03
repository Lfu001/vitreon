# Verify review candidates

Work from the pinned assignment and candidate SHA supplied by the reviewer. Inspect the candidate without changing it. Return verdicts to the reviewer who assigned them.

Trace each candidate until you can establish it, refute it, or identify the specific evidence you cannot obtain. Read as far as needed across call sites, guards, state transitions, and test setup. Run a focused check when it can settle the question. For concurrency, try to construct an allowed schedule from the code or force it in a test. Check existing coverage before declaring a test missing.

- `CONFIRMED` — a reachable code trace, reproducer, or equivalent evidence establishes the discrepancy on the candidate.
- `REFUTED` — the code, contract, or test evidence contradicts the report.
- `UNVERIFIED` — a specific missing dependency, external condition, or evidence prevents a conclusion after investigation. State what was checked and what remains unknown.

Return one verdict per candidate. Include `id`, the full candidate `headSha`, `status`, and nonempty string `evidence` describing the proof or verification limit. Each confirmed verdict also includes `path`, `line` (a positive integer), `requirement` (an ID or invariant), `trigger`, `expected`, and `actual`.
