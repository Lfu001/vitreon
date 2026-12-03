---
name: dispatch-antigravity
description: Start or resume a headless Antigravity worker from another agent using the local agy CLI. Use when delegating a task to Antigravity or sending a follow-up to that worker.
---

# Dispatch an Antigravity worker

Run `agy` with the assigned worktree as its working directory. Use the local Antigravity sign-in. Keep one conversation per assignment so follow-ups retain the worker's context.

## Start a worker

Set `prompt` to the worker assignment, including its scope, acceptance criteria, and handoff instructions. Choose `model` and `effort` for that task using the [dispatch guide](../../../docs/development/model-selection.md). Use `agy models` to inspect available variants. Use a base model slug with `--effort`, or use an available variant slug by itself. Omit `--effort` for a fixed-effort model.

```sh
agy --model "$model" --effort "$effort" --output-format json -p "$prompt"
```

If the task calls for a custom primary agent, add `--agent "$agent_name"` using the `name` in its definition. Workspace agents live in `.agents/agents/<name>.md` or `.agents/agents/<name>/agent.md`. Choose a definition that allows `mainAgent`. Omit the flag to use the default agent with the skill named in the assignment.

Use `--output-format json` for routine dispatch. It emits one result after the turn, with the final response and metadata. Ask for the short completion or blocker report required by the calling workflow. Read `status` and `response`, and save the `conversation_id`, worktree, and selected agent, model, and effort in the task record. Use the worker's report and the workflow's acceptance checks to decide whether the assignment is complete.

## Send a follow-up

Wait for the previous turn to finish. From the same worktree, set `conversation_id` from the task record and `prompt` to the follow-up. Reuse the original model, effort, and custom-agent flags as applicable.

```sh
agy --conversation "$conversation_id" --model "$model" --effort "$effort" --output-format json -p "$prompt"
```

Check that the returned ID matches the saved ID. Use the explicit ID so parallel assignments cannot pick up each other's context. If the result is missing after a run that may have edited files, reconcile the worktree and conversation before retrying.

For a caller that needs to keep one process open across turns, use `--input-format stream-json --output-format stream-json`. Send user messages on stdin. Filter the output in the caller and forward only the `result` event for each turn to the coordinator. Intermediate events can include partial responses and tool output. Keep diagnostic output outside the coordinator's context and inspect it only when needed to resolve a specific failure. See the [headless CLI documentation](https://antigravity.google/docs/cli/headless/) for the event format.
