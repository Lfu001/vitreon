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
