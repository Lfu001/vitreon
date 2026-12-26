---
name: coordinate-vitreon
description: Coordinate Vitreon work across agents. Use when asked to own task selection, delegation, progress, and integration.
---

# Coordinate Vitreon work

Use the [requirement index](../../../docs/development/requirements.md) for completed work and regression coverage. Select new tasks from current requests and dependencies. Ask workers to inspect the repository when a technical dependency or the implementation state is unclear. Give each task its requirement IDs, relevant repository paths and sections, prerequisites, editing scope, and observable acceptance criteria. Assign separate worktrees to independent changes and serialize edits to shared files.

For implementation, use a built-in subagent or a separate session. In the assignment, instruct the implementer to read `implement-vitreon` before starting.

## Stay in the coordination role

Manage task state, dependencies, assignments, handoffs, and merge decisions. Limit direct inspection to requirements, implementation handoffs, review status, candidate SHAs, and CI status. Delegate source and diff inspection, implementation, test execution, failure diagnosis, and conflict resolution.

Read [review assignment](references/assignment.md) when preparing an implementation dispatch. Give the implementer the pinned assignment blob ID. Receive the PR number, candidate SHA, and passing review receipt once independent review and PR CI pass for that SHA. Use the [merge gate](references/merge.md) to submit the reviewed head to Mergify and handle manual integrations. Follow up on CI for `main`.

## Receive worker results

At dispatch, ask for one completion report or a message when a blocker needs a decision. Rely on completion notifications when available. While workers run, advance independent coordination work or use the client's blocking wait. Group waits for tasks whose results are needed together. Skip routine status queries and avoid sending check-in messages. Query a worker only when a specific decision needs its result and no notification or blocking wait can supply it.

Record each result. Release dependent work once its prerequisites have reached the integration state that work requires. Send incomplete or ambiguous reports back with the specific evidence needed.

Use the [handoff instructions](../../../docs/development/handoff.md) when transferring work or preparing a specification decision.
