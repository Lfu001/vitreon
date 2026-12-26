---
name: implement-vitreon
description: Implement or hand off approved Vitreon requirements and acceptance tests.
---

# Implement approved Vitreon requirements

Use `git cat-file blob` with the assignment blob ID supplied by the coordinator. Read the assigned repository sections and use the [requirement index](../../../docs/development/requirements.md) to locate the affected contracts and tests. When changing a public contract, use [the maintenance guide](../../../docs/development/implementation.md).

Use the assigned worktree and editing scope. Preserve concurrent changes and exercise the designated public entry points.

For work that spans sessions, use the [handoff instructions](../../../docs/development/handoff.md). Record why any required test could not run.

Use a `codex/` branch in the library repository for ordinary changes. Open the pull request against `main` and keep it updated as you repair review findings or CI failures. Follow the [blind review handoff](references/blind-review.md). After repairs, request a fresh review for the new SHA with the same assignment and verify that PR CI passes on that SHA.

Once the review gate accepts the passing receipt and PR CI passes for the same PR head SHA, send the coordinator the PR number, candidate SHA, and receipt location. Leave queue submission to the coordinator. Keep the reviewed head unchanged when only `main` advances. Raise dependency or specification decisions that need the coordinator before proceeding with the affected work.
