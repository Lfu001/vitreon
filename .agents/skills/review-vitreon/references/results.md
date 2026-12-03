# Select reportable findings

Write the review record to a JSON file and set `review_json` to its path. Include the full candidate `headSha`, unique `candidateIds`, and exactly one matching entry in `verdicts` per candidate ID. Use empty arrays for both lists when there are no candidates.

Use the [verifier's verdict format](verify.md). The [selector](../../../../scripts/select-review-findings.mjs) returns confirmed verdicts as `findings` and unverified verdicts as `unverified`.

```sh
node scripts/select-review-findings.mjs < "$review_json"
```

## Issue a passing receipt

Add `acceptance` to the review JSON, with one `{id, status, evidence}` entry per assigned acceptance check. Use `PASSED` only for evidence established on the candidate.

Set `assignment_blob` and `head_sha` to the IDs you reviewed and `receipt_path` to a new output file.

```sh
node scripts/review-gate.mjs approve "$assignment_blob" "$head_sha" "$review_json" > "$receipt_path"
```

On success, return the receipt location to the implementer. The receipt carries only assignment and commit IDs and the passing status.
