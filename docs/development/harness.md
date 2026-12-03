# Maintain the agent harness

Open the repository root as the workspace so the client reads [AGENTS.md](../../AGENTS.md).

## Update the APM sources

Use Git and APM. To run the tests locally with the same Node.js version as CI, see the [CI workflow](../../.github/workflows/ci.yml).

Edit shared instructions in `.apm/instructions/`, skills in `.apm/skills/`, and hooks in `.apm/hooks/`. From the repository root, run:

```sh
apm install
apm compile
node --test scripts/*.test.mjs
git diff --check
```

Commit the source changes, generated files, and lockfile together. `apm install` deploys skills and hooks. `apm compile` generates the root `AGENTS.md`, which both current clients read.

## Current client configuration

Start `coordinate-vitreon` in the main session. Use **Codex** for coordination, core implementation, and independent review in separate sessions. Give **Antigravity** bounded tasks with acceptance criteria using `implement-vitreon`.

`apm.yml` selects the deployment targets. APM deploys the skills to `.agents/skills/`.

## Check client discovery

1. Review the project hook and complete any client-specific trust prompts. Use `/hooks` in Codex or the customization panel in Antigravity.
2. Put `.vitreon-handoff.md` in a test worktree and start a new session. The hook should report only that the file exists.
3. Check that both clients discover `coordinate-vitreon`, `dispatch-antigravity`, `implement-vitreon`, and `review-vitreon`.
4. In a Codex test session, dispatch a blind review with the repository hook trusted. Check that the reviewer receives the pinned assignment and candidate without the parent's history. Exercise the review gate with a missing or stale receipt before enabling unattended merges.
