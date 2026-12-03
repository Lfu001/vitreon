# Choose a model and effort

Choose per dispatch using the task's uncertainty, scope, and failure impact. Record the selected model and effort with the assignment. Start at the matching tier and raise effort or change models when evidence shows that the task needs deeper analysis.

| Task | Codex starting point | Antigravity starting point |
| --- | --- | --- |
| **Bounded** — a mechanical edit, fixture, or a test with specified inputs and outcomes | GPT-6 Luna `high`, or GPT-6.2 Sol `low` | Gemini 4 Hydrogen `Low` |
| **Routine** — a focused feature, regression fix, or review across a few files | GPT-6.2 Sol `medium` | Gemini 4 Hydrogen `Medium` |
| **Demanding** — concurrency, durability, compatibility, or behavior across boundaries | GPT-6.2 Sol `high` or GPT-6.2 Astra `low`. Raise effort if a specific uncertainty remains. | Gemini 4 Carbon or Neon `Medium`, then `High` when needed and available |

Tier the reviewer by the scope of the change, and the verifier by the complexity of establishing each claim. Use an available model with sufficient capacity for the chosen tier. Keep Codex at standard speed unless lower latency warrants the additional usage. Set `model` and `reasoning_effort` when Codex exposes per-agent overrides. In Antigravity, select the model and thinking level for the assigned session.

[Codex subagent guidance](https://learn.chatgpt.com/docs/agent-configuration/subagents#choosing-models-and-reasoning) · [Codex model selection](https://learn.chatgpt.com/docs/model-selection) · [Antigravity model selection](https://antigravity.google/docs/models)
