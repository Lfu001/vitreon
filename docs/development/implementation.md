# Maintain the public contract

Start with the [requirement index](requirements.md) to find the Rust types, Rustdoc and public acceptance tests for each behavior. The Cargo workspace builds and tests without the historical design files.

When changing a contract, update its types, signatures, errors and Rustdoc together. Exercise the public API from the acceptance crate and preserve useful counterexamples as regression tests. Record the reviewed candidate and tests in the index. Keep unverified conditions explicit.

## Consult the approved design

For an assigned selector or a question about an earlier decision, read the frozen snapshot from Git. The reader uses merge `c11b96af439ebf727f42e7a57e5df402c6680801`. If a shallow checkout lacks that commit, fetch it first.

```sh
git fetch origin c11b96af439ebf727f42e7a57e5df402c6680801
```

From the repository root, list selectors and read the relevant section. For example, the second command prints the approved durability requirements.

```sh
node scripts/read-spec.mjs --list
node scripts/read-spec.mjs atlas#durability
```

| Selector prefix | Source under `scratchpad/vitreon-design/` at approval |
| --- | --- |
| `atlas` | `14-decision-atlas.html` for behavior and guarantees |
| `api` | `15-rust-public-api.html` for the original Rust API sketches |
| `handoff` | `IMPLEMENTATION.md` for internal design, acceptance conditions and evidence |

Follow a historical reference only if the assigned section leaves a question open. Use the same revision to read linked files. For example, to inspect the original evidence summary, run

```sh
git show c11b96af439ebf727f42e7a57e5df402c6680801:scratchpad/vitreon-design/DESIGN-HISTORY.md
```

## Check the packaged API

Run `sh scripts/check-packages.sh` from a clean checkout to test the README and Rustdoc against the packaged crates. The check resolves internal dependencies from the extracted archives. Verify registry resolution separately before publishing.
