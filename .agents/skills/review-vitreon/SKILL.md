---
name: review-vitreon
description: Review a Vitreon diff and delegate candidate verification to an independent agent. Use for PR, correctness, and specification-compliance reviews.
---

# Review a Vitreon candidate

## Review the candidate

Read the pinned assignment blob and compare its base with the candidate SHA. For product changes, pass each assigned specification selector to `node scripts/read-spec.mjs`. Follow a source reference if the assigned section leaves a relevant question open. Read code from the pinned commits and use a clean checkout of the candidate for tests. The reviewer and verifier work in separate sessions, independent of the implementer, with the candidate unchanged throughout review.

## Find candidates

Find candidates yourself. Read the diff and relevant surrounding code, callers, callees, tests, and removed behavior. Cover normal, boundary, error, and concurrency paths. Record which requirements and paths you checked and make a focused pass over any gaps. Give each distinct failure scenario an ID, path and line, requirement or invariant, trigger, and suspected effect.

If you find candidates, dispatch an independent verifier privately with the assignment blob ID, candidate SHA, and every candidate. Choose its model and effort using the [dispatch guide](../../../docs/development/model-selection.md). Give it the path to [the verifier instructions](references/verify.md) within the deployed skill directory and ask it to return verdicts to you. Keep intermediate reports within the review. If you cannot launch an independent verifier, report the review as blocked.

## Route the result

Use [review results](references/results.md) to select reportable findings and to issue a receipt when the candidate passes.

Return confirmed findings and any actionable unverified requirements to the implementer who launched you. Use `IN_REPAIR` when findings remain and `BLOCKED` when required evidence or verification is unavailable. Keep findings and drafts within this exchange.
