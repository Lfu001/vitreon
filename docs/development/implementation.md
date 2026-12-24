# Maintain the public contract

Start with the [requirement index](requirements.md) to find the Rust types, Rustdoc and public acceptance tests for each behavior.

When changing a contract, update its types, signatures, errors and Rustdoc together. Exercise the public API from the acceptance crate and preserve useful counterexamples as regression tests. Record the PR and tests in the index. Keep unverified conditions explicit.

## Check the packaged API

Run `sh scripts/check-packages.sh` from a clean checkout to test the README and Rustdoc against the packaged crates. The check resolves internal dependencies from the extracted archives. Verify registry resolution separately before publishing.
