# Initial requirements and acceptance evidence

Use the linked Rust contracts and external tests for current behavior. The [approved sections](implementation.md#consult-the-approved-design) and original PR candidates trace each decision to its implementation. Prerequisites describe integration order.

| Requirement | Approved sections | Integration prerequisites | Acceptance checks | Reviewed candidate |
| --- | --- | --- | --- | --- |
| VT-01 Typed operations and temporary databases | Atlas `#product`, API `#database`, `#commands`, `#return-values` | — | [Typed pipelines](../../crates/vitreon/src/operation.rs), [temporary targets](../../crates/vitreon/src/target.rs) and [external tests](../../crates/vitreon-acceptance-tests/tests/typed_operations.rs) for command order, readback, ticket ownership and result types. | [#42 · 30800259545d](https://github.com/Lfu001/vitreon/commit/30800259545d71a2167953d21309510ff8ba2391) |
| VT-02 Relational operations and types | Atlas `#product`, `#queries`, API `#query`, `#crud` | VT-01 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [external table-driven tests](../../crates/vitreon-acceptance-tests/tests/relational.rs) for point and range queries, pagination, joins, aggregates, types and comparisons, NULL, constraints, and expression errors. | [#44 · b6aa7af0f714](https://github.com/Lfu001/vitreon/commit/b6aa7af0f714111292432094d6bdff2bd3c95366) |
| VT-03 Transaction retries and readback | Atlas `#transactions`, API `#transaction`, `#return-values`, `#errors` | Relevant parts of VT-01 and VT-02 | [Rust public contract](../../crates/vitreon/src/transaction.rs) and [external tests](../../crates/vitreon-acceptance-tests/tests/transaction_retries.rs) for overlapping reservations, automatic replay, application retries after readback, and committed outputs. | [#45 · 17159b890916](https://github.com/Lfu001/vitreon/commit/17159b89091660f61963b7a74c1b1573b0536b08) |
| VT-04 Concurrency control and identity | Atlas `#transactions` | VT-02, VT-03 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [controlled interleavings](../../crates/vitreon-acceptance-tests/tests/concurrency.rs) for point, absent-key, range, secondary-index and constraint dependencies, row locks and cancellation, and identity across attempts. | [#46 · 323e88c226cf](https://github.com/Lfu001/vitreon/commit/323e88c226cf81c4f7e6a8ca6f1f6724b4b7c519) |
| VT-05 Result streams and resources | Atlas `#product`, `#question-stream`, handoff `#stream-contract` | VT-02, VT-03 | [Readback contract](../../crates/vitreon/src/transaction.rs), [stream limits](../../crates/vitreon/src/stream.rs), and [external tests](../../crates/vitreon-acceptance-tests/tests/result_streams.rs) for completion, terminal failures, retries, cancellation, and batch limits. | [#47 · f3e0ea5dbac0](https://github.com/Lfu001/vitreon/commit/f3e0ea5dbac06077d5551a7b8d20ab1e94f83355) |
| VT-06 Durability, recovery, and corruption | Atlas `#durability`, API `#errors` | VT-03 | [Recovery contract](../../crates/vitreon/src/lib.rs), [request status](../../crates/vitreon/src/database.rs), [errors](../../crates/vitreon/src/errors.rs) and [external tests](../../crates/vitreon-acceptance-tests/tests/durability.rs) for restart, uncertain outcomes and stopping on corruption. | [#48 · c786dd67a5f3](https://github.com/Lfu001/vitreon/commit/c786dd67a5f3a2e8629a33ff4479392a5c19e449) |
| VT-07 Placement, ownership, and permissions | Atlas `#placement`, `#security`, API `#database` | VT-01, VT-06 | [Targets and discovery](../../crates/vitreon/src/target.rs), [database lifecycle](../../crates/vitreon/src/database.rs), and [external tests](../../crates/vitreon-acceptance-tests/tests/placement.rs) for worktree separation, ownership, private access, diagnostics, and seed forks. | [#49 · b09d9b4b3bec](https://github.com/Lfu001/vitreon/commit/b09d9b4b3bec705a523f0ad1fa8d2b9f5da2f902) |
| VT-08 Schema history and typed open | Atlas `#migration`, API `#database`, `#migration` | VT-01, VT-06 | [Schema history](../../crates/vitreon/src/migration.rs), [typed database entry points](../../crates/vitreon/src/database.rs), and [external tests](../../crates/vitreon-acceptance-tests/tests/schema_history.rs) for whole-schema matching, append-only history, identities across changes and restart, and incompatible-open refusal. | [#50 · b1ce3af806a9](https://github.com/Lfu001/vitreon/commit/b1ce3af806a9836209a9d14568ac0016538ab79c) |
| VT-09 Online migration and custom transforms | Atlas `#migration`, API `#migration` | VT-04, VT-05, VT-06, VT-08 | [Administrative handle](../../crates/vitreon/src/database/migration.rs), [typed transforms](../../crates/vitreon/src/migration/transform.rs), and [external tests](../../crates/vitreon-acceptance-tests/tests/online_migration.rs) for concurrent unrelated commits, atomic publication, transform rollback, cancellation, and durable status after a lost response. | [#61 · 9bde680e6357](https://github.com/Lfu001/vitreon/commit/9bde680e6357cc0e41732ddbca9ec767e64798b2) |
| VT-10 Compatibility and online backup | Atlas `#compatibility`, `#question-backup`, `#security` | VT-06, VT-07, VT-08, VT-09 | [Release policy](#vt-10-release-compatibility), [storage version contract](../../crates/vitreon/src/persistent/format.rs), [backup and restore API](../../crates/vitreon/src/database/backup.rs), and [external tests with older-format fixtures](../../crates/vitreon-acceptance-tests/tests/backup.rs) for feature negotiation, online backup, original-format restore, and explicit updates. | [#63 · c28197255f73](https://github.com/Lfu001/vitreon/commit/c28197255f7328fbc2752799d58aeafc4a8fafc4) |

## Run the public checks

From the repository root, run the acceptance suite on macOS or Linux. Enabling all features includes injected failures. Append a test filter such as `durability::` to run one module.

```sh
cargo test --locked -p vitreon-acceptance-tests --all-features --test acceptance
```

## Regression evidence and limits

- **VT-06** [durability evidence](durability-evidence.md) covers process exits at persistence boundaries, damaged rows, [equality index keys](https://github.com/Lfu001/vitreon/commit/88e5854bfad4b7ea1ab1917e7c4d7d2e3f8de940) and receipts, and loss of the active image while an older one remains valid. The historical Fjall and redb experiments in `handoff#storage-evidence` used modified, closed databases. The E3 durable-boundary prototype compiled but received no behavioral testing. Neither those experiments nor injected failures establish physical power-loss results.
- **VT-08 and VT-09** gained additional cases in [#67 · f73faa37e102](https://github.com/Lfu001/vitreon/commit/f73faa37e1028b03ec6576a36dc8bcf4504e1006). The schema history tests check canonical encoding, parent-dependent identities and latent record damage. The online migration tests cover wait cycles across lock handoff and rollback after a transform panics.
- **VT-10** uses [catalog fixtures](../../crates/vitreon-acceptance-tests/tests/fixtures/README.md) from an earlier database and modified catalogs to exercise optional and required features and unknown formats.

The [persistent target conditions](../../crates/vitreon/src/target.rs) still apply. Physical power cuts, real device and disk-full failures, and coverage across filesystem and device configurations need separate evidence. These tests do not establish sustained performance, resource consumption or space reclamation under load. Historical performance and capacity targets are calibration goals.

## VT-10 release compatibility

Maintain Rust source and storage format compatibility within each 0.x minor series starting at 0.1 and within each major series from 1.0 onward. New engines must continue to read and write supported formats. Keep format upgrades separate from ordinary opens, schema migrations and restores.

Announce the end of support in a prior release and provide alternatives and an official migration path. Users must be able to migrate old production databases and backups on a currently supported environment without installing an earlier engine or operating system. A fixed limit of two recent generations cannot replace this policy.

The catalog fixtures exercise specific formats. They do not verify source compatibility across releases or a migration path for every retired format. The initial scope excludes general downgrades, universal physical backup portability across operating systems and CPUs, and ABI compatibility for persisted execution plans.

## Scope outside the initial checks

The approved `atlas#scope` and `handoff#deferred-api` distinguish three groups.

- **Undecided APIs** include direct access to named sequences, CASCADE and SET NULL actions, user-deferred constraints, logical import and export, partial salvage and further index extensions.
- **Future work** includes SQL and other language interfaces, network or daemon access and encryption at rest.
- **Excluded from the initial scope** are distribution and replication, large-scale analytics and compatibility with other database dialects.
