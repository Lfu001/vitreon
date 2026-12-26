---
description: Maintain Vitreon library contracts and acceptance tests.
applyTo: "**"
---

## Vitreon development

Use `coordinate-vitreon` when leading work across agents, `implement-vitreon` for implementation and `review-vitreon` for independent review. See `docs/development/harness.md` for APM sources and client setup.

Read current contracts in Rust types, Rustdoc and acceptance tests. Generate the API reference from Rustdoc. Use `docs/development/requirements.md` to trace completed requirements to tests and implementation PRs.

## Vitreon collaboration

Write maintained files, commit messages and GitHub discussions in English. Use the user's language in conversation. Pause affected work if an approved guarantee or operating condition must change. Give the coordinator the evidence, alternatives and impact for a user decision. Continue independent work.

- **Coordinator** — Pin the base, scope, dependencies and observable acceptance criteria. Assign separate worktrees for concurrent edits and serialize overlapping changes.
- **Implementer** — Run checks and inspect staged changes in this repository. Commit each independently reviewable change there after its checks pass. Preserve unrelated edits. Own the PR against main, repairs, independent review and CI follow-up. Return the PR, exact head SHA and passing review evidence.
- **Independent reviewer** — Start with a fresh context, the assignment and pinned candidate. Check the diff against each criterion and record evidence. Report confirmed defects and missing evidence. Pass only when every criterion is verified and no findings remain.
- **Coordinator** — Use the library review gate to queue independently approved PRs after CI passes on the reviewed SHA. Let Mergify test integration with main. A new PR head requires fresh review and CI. Handle release PRs manually. Check main CI after integration and stop further merges on failure until recovery.
