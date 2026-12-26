# Use the merge gate

Run the gate from a trusted checkout that has the assignment blob and both commits. Use the issued blob ID as `assignment_blob`, the reviewed SHA as `head_sha`, the independent review receipt as `receipt_path` and the PR number as `pr_number`.

## Queue an ordinary change

Queue approved PRs targeting `main` from the same repository. Leave `release-plz-*` and `mergify/merge-queue/*` to their respective tools. Authenticate GitHub CLI as the repository owner with Actions read, commit status write and PR comment access.

```sh
node scripts/review-gate.mjs queue "$assignment_blob" "$head_sha" "$receipt_path" "$pr_number"
```

The gate checks the receipt, latest PR CI and both jobs for this PR and SHA. It posts `vitreon-review` to the reviewed commit and requests the queue on the PR. Confirm that Mergify accepted the request in the PR timeline. A posted comment alone confirms only delivery. If the status arrived late, check it on the current SHA before retrying.

Leave the branch untouched when only `main` advances. Mergify tests integration on temporary queue branches when needed. Use GitHub notifications for failures. If a conflict or code change requires a new head, get fresh independent review and CI before resubmitting. For a transient failure, retry on the same approved SHA.

## Merge manually

For queue bootstrap, recovery or an owner-authorized release PR, drain the queue first. Bring the PR up to date with `main`, then obtain review and CI for that head. Use the same gate with the direct squash command.

```sh
node scripts/review-gate.mjs merge "$assignment_blob" "$head_sha" "$receipt_path" "$pr_number"
```

The command also checks ancestry and pins the PR head at merge. Keep release-plz PRs outside the queue. Publishing still requires the owner's separate approval.

## Recover after a merge

Check CI on the resulting `main` commit. If it fails, stop submissions and dequeue outstanding PRs with `@mergifyio dequeue`. Retry transient failures or assign a fix or revert PR. Resume once `main` passes again. After an interruption, check the current PR heads, queue and main CI before retrying any request.
