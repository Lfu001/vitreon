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

1. Install Mergify for `Lfu001/vitreon` only. Enable Merge Queue and leave automatic queueing off. Keep the queue empty during setup.
2. Use the manual [merge gate](../../.agents/skills/coordinate-vitreon/references/merge.md) to land [the queue rules](../../.mergify.yml) and [the CI trigger](../../.github/workflows/ci.yml) on `main`. Confirm CI passes there.
3. In Mergify **Settings → Merge Queue Policies**, target this repository's `main` branch and set **Draft PRs for Batches** to **Off**. Verify that no other policy keeps drafts on. [Queue builds without drafts](https://docs.mergify.com/merge-queue/batches/ci/) use pushes to `mergify/merge-queue/**`. Turning drafts off before step 2 can leave checks waiting indefinitely.
4. Where available, use classic protection on `main` with PRs and both GitHub Actions checks (`harness` and `rust`) required. Leave the [up-to-date branch requirement](https://docs.mergify.com/merge-queue/github-rulesets/) off and keep squash merging enabled.

The owner submits a reviewed `codex/` branch targeting `main`. Both queue commands require a successful `vitreon-review` status on the current head. The queue rechecks approval at entry. Temporary integration commits use `queue-source` instead, which verifies that `mergify[bot]` pushed to the queue branch. Only trusted maintainers should be able to post commit statuses or change workflows. The gate checks local review evidence, so a repository writer who posts a status directly can bypass that local check.

Mergify tests up to two entries in parallel, one PR per entry. Checks are cumulative. If A precedes B, a passing build of A+B can also clear A even when A's own build is pending or has failed. A PR that already includes the latest base can reuse its passing CI.

Before unattended use, verify that an unreviewed PR stays out and a push invalidates a pending request. Queue two approved, independent PRs. Confirm that the combined build passes `queue-source`, `harness` and `rust` on a queue branch without creating a draft or changing either source head. Test failure recovery using the [coordinator procedure](../../.agents/skills/coordinate-vitreon/references/merge.md#recover-after-a-merge).
