# Use the merge gate

Serialize merges and update the first PR to the current `main`. Automate conflict-free updates and waiting for CI. Check GitHub permissions before enabling automatic merges.

Run the check where the assignment blob and commits are available in Git. Use the blob ID you issued as `assignment_blob`, the candidate SHA as `head_sha`, and the returned receipt file as `receipt_path`.

```sh
node scripts/review-gate.mjs check "$assignment_blob" "$head_sha" "$receipt_path"
```

To merge, use an authenticated GitHub CLI with Actions read access and permission to merge. Set `pr_number` to the PR for that candidate targeting `main`.

```sh
node scripts/review-gate.mjs merge "$assignment_blob" "$head_sha" "$receipt_path" "$pr_number"
```

The merge command checks the receipt and requires the latest `ci.yml` run for the PR and reviewed SHA to succeed, including its `harness` job. It reads these results directly from GitHub Actions, so it works on repositories without required status checks. It also checks that the candidate includes the current `main` and pins the PR head SHA in the merge request.

Use this command for every merge. Where branch protection is available, require the CI status check and an up-to-date branch to enforce those conditions on GitHub at merge time. Use a trusted required review check to enforce the review gate for merges initiated outside this command.

## Recover after a merge

GitHub Actions checks `main` after merge. On failure, pause ordinary merges. Retry transient failures or assign a fix or revert PR. Resume once `main` passes again.

Before enabling unattended merges, verify that the merge checks reject missing evidence and a changed candidate. Provide a recovery trigger and exercise it with the coordinator session closed. Exercise resumption after an interruption.

Record CI wall time, reruns caused by bringing PRs up to date, model use for conflict resolution or re-review, and regression frequency and recovery time. Evaluate Mergify if integration failures or update-related rework recurs.
