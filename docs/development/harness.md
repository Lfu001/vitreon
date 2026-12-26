# Maintain the agent harness

Open the repository root so the client reads [AGENTS.md](../../AGENTS.md).

## Edit the sources

Edit library instructions in `.apm/instructions/development.instructions.md`, skills in `.apm/skills/` and hooks in `.apm/hooks/`.

## Regenerate and check

Use Git, APM and [the CI version of Node.js](../../.github/workflows/ci.yml). Run these commands from the repository root.

```sh
apm install
apm compile
node --test scripts/*.test.mjs scripts/*.test.mts
git diff --check
```

Review and commit the sources, generated client files and lockfile together. In a fresh session, check that the skills appear and review the hooks before trusting them. If the Codex review hook is unavailable, follow the [manual review handoff](../../.agents/skills/implement-vitreon/references/blind-review.md).

## Configure the merge queue

Install the Mergify GitHub App for `Lfu001/vitreon` only. Land [the queue configuration](../../.mergify.yml) through the manual [merge gate](../../.agents/skills/coordinate-vitreon/references/merge.md) before enabling Merge Queue. Keep automatic queueing off and draft PRs for batches on.

The owner submits a reviewed `codex/` branch targeting `main`. Both queue commands require a successful `vitreon-review` status on the current head. Only trusted maintainers should be able to post commit statuses or change workflows. The gate checks local review evidence, so a repository writer who posts a status directly can bypass that local check.

Keep the [CI workflow](../../.github/workflows/ci.yml) running on draft PRs. Two parallel checks let Mergify test a change on top of its predecessors without updating the reviewed branch. Each queue entry contains one PR. Mergify can reuse passing checks when the PR already includes the latest base.

Where available, use classic protection on `main` with PRs and both GitHub Actions checks (`harness` and `rust`) required. Leave the up-to-date branch requirement off so [temporary integration PRs](https://docs.mergify.com/merge-queue/github-rulesets/) can supply the combined result. Keep squash merging enabled.

Before unattended use, verify that an unreviewed PR stays out and a push invalidates a pending request. Queue two approved, independent PRs and confirm integration CI uses unchanged source heads. Test failure recovery using the [coordinator procedure](../../.agents/skills/coordinate-vitreon/references/merge.md#recover-after-a-merge).
