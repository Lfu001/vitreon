# Pin a review assignment

Write a JSON object for the task you are dispatching.

| Field | Value |
| --- | --- |
| `baseSha` | Full SHA of the comparison base commit. |
| `requirementIds` | Nonempty array of IDs for the assigned requirements. |
| `sections` | Array of assigned `source#section` selectors. Use an empty array when the task requires no frozen specification sections. |
| `acceptance` | Nonempty array of objects with a unique string `id` and an observable `expectation` for each check. |
| `codexReview` | Optional object with `model` and `effort` strings. Include it when setting a Codex reviewer override. Use the [dispatch guide](../../../../docs/development/model-selection.md) to choose values for the review scope and available models. |

Keep the file with the task records. Set `assignment_path` to that file and run `git hash-object -w -- "$assignment_path"`. Give the resulting blob ID to the implementer. Worktrees sharing the same Git object store can read the blob.
