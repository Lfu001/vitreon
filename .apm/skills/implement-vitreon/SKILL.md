---
name: implement-vitreon
description: Implement or hand off approved Vitreon requirements and acceptance tests.
---

# Implement approved Vitreon requirements

Use `git cat-file blob` with the assignment blob ID supplied by the coordinator. For product changes, pass each assigned specification selector to `node scripts/read-spec.mjs`. Follow a source reference if the assigned section leaves a relevant question open. When moving a requirement out of the scratchpad, use [the migration guide](../../../docs/development/implementation.md).

Use the assigned worktree and editing scope. Preserve concurrent changes and exercise the designated public entry points.

For work that spans sessions, use the [handoff instructions](../../../docs/development/handoff.md). Record why any required test could not run.

When the candidate is ready, follow the [blind review handoff](references/blind-review.md). After repairs, request a fresh review for the new SHA with the same assignment. Return completion only after the review gate accepts the passing receipt. Send the coordinator the candidate SHA, status, receipt location, and any dependency or specification decision that needs their attention.
