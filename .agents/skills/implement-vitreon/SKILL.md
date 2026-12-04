---
name: implement-vitreon
description: Implement or hand off approved Vitreon requirements and acceptance tests.
---

# Implement approved Vitreon requirements

Use `git cat-file blob` with the assignment blob ID supplied by the coordinator. For product changes, pass each assigned specification selector to `node scripts/read-spec.mjs`. Follow a source reference if the assigned section leaves a relevant question open. When moving a requirement out of the scratchpad, use [the migration guide](../../../docs/development/implementation.md).

Use the assigned worktree and editing scope. Preserve concurrent changes and exercise the designated public entry points.

For work that spans sessions, use the [handoff instructions](../../../docs/development/handoff.md). Record why any required test could not run.

Open the pull request against `main` and keep it updated as you repair review findings or CI failures. Follow the [blind review handoff](references/blind-review.md). After repairs, request a fresh review for the new SHA with the same assignment and verify that PR CI passes on that SHA.

Once the review gate accepts the passing receipt and PR CI passes for the same PR head SHA, send the coordinator the PR number, candidate SHA, and receipt location. Raise dependency or specification decisions that need the coordinator before proceeding with the affected work.
