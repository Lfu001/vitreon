# Move the specification into code

Use a Cargo workspace for the Rust product crates. The [requirement index](requirements.md) describes scope and dependencies. The coordinator selects and sequences tasks from the current state and user priorities.

The specification reader uses these files from the approved merge `c11b96af439ebf727f42e7a57e5df402c6680801` even after they leave the current tree.

| Subject | Path at approval |
| --- | --- |
| User-visible behavior and guarantees | `scratchpad/vitreon-design/14-decision-atlas.html` |
| Rust public API and examples | `scratchpad/vitreon-design/15-rust-public-api.html` |
| Internal design, acceptance conditions, and outstanding evidence | `scratchpad/vitreon-design/IMPLEMENTATION.md` |

Read each assigned section by passing its selector to the reader. Set `selector` to the assigned `source#section` value. Use `--list` to show available selectors. If the checkout is shallow, fetch the approved commit before using the reader.

```sh
node scripts/read-spec.mjs "$selector"
```

Follow a source reference only when the selected section leaves a question open. Read the relevant part of the older review history or evidence for that question.

Capture the contract in types, signatures, errors, and Rustdoc. Verify the behavior through the public API. Generate API references from Rustdoc and write how-to guides and tutorials for user tasks as needed. Treat the design materials as a frozen snapshot and move useful counterexamples and fixtures into the tests. Once the evidence covers a guarantee, point its task at the code and tests. Remove the scratchpad from the current tree once no remaining requirement needs it.
