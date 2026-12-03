---
description: Shared development and collaboration rules for Vitreon.
applyTo: "**"
---

## Vitreon development

See `docs/development/requirements.md` when selecting product work. Use `coordinate-vitreon` when leading work across agents, `implement-vitreon` for implementation, and `review-vitreon` for independent review.

- When an approved behavior, guarantee, or important operating condition must change, pause the affected work and continue independent work. In delegated work, follow the skill's escalation path to the coordinator. The coordinator, or the agent working directly with the user, raises the decision with evidence and alternatives.
- Read migrated public contracts in Rust types, Rustdoc, and acceptance tests. Use the frozen design snapshot for requirements that are still being migrated. Generate the API reference from Rustdoc.
- Write maintained repository artifacts, commit messages, and GitHub issues and pull requests in English. Use the user's language in direct conversation.
- Commit each independently reviewable change after the relevant checks, unless directed otherwise. Inspect the staged diff and include only changes for that purpose.

See `docs/development/harness.md` for APM sources and client setup.
