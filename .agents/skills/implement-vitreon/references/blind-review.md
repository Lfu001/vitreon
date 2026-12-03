# Launch a blind review

When the Codex project hook is trusted and enabled, call `spawn_agent` with a task name of the form `vitreon_review_<attempt-number>`, using a positive integer for the attempt. Pass a JSON string containing exactly two fields. Set `assignmentBlob` to the full ID the coordinator issued and `headSha` to the full SHA of the candidate commit.

The `PreToolUse` hook rewrites the launch for a fresh context and applies any reviewer overrides in the pinned assignment. Increment the task number for each attempt. When the hook is unavailable, open a fresh session without inherited conversation history and ask it to use `review-vitreon`. Give it the same two IDs as task inputs. Both routes require access to the pinned blob and commits in Git.

Retry a rejected launch with corrected input or report `BLOCKED` if review remains unavailable. Receive confirmed findings directly from the reviewer. Set `assignment_blob` and `head_sha` to the IDs used for the review and `receipt_path` to the returned receipt file. Check the receipt:

```sh
node scripts/review-gate.mjs check "$assignment_blob" "$head_sha" "$receipt_path"
```
