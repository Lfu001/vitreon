# Initial requirements and acceptance evidence

Use the linked Rust contracts and tests for current behavior. The commit links show the original implementations. PR numbers refer to the project’s history before the repository migration. Prerequisites describe integration order.

| Requirement | Integration prerequisites | Acceptance checks | Implementation |
| --- | --- | --- | --- |
| VT-01 Typed operations and temporary databases | — | [Typed pipelines](../../crates/vitreon/src/operation.rs), [temporary targets](../../crates/vitreon/src/target.rs) and [external tests](../../crates/vitreon-acceptance-tests/tests/typed_operations.rs) for command order, readback, ticket ownership and result types. | [`9fa406a`](https://github.com/Lfu001/vitreon/commit/9fa406aa1aa0ec299e43237a1c398f36b5da3a78) (PR `#42`) |
| VT-02 Relational operations and types | VT-01 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [external table-driven tests](../../crates/vitreon-acceptance-tests/tests/relational.rs) for point and range queries, pagination, joins, aggregates, types and comparisons, NULL, constraints, and expression errors. | [`077090f`](https://github.com/Lfu001/vitreon/commit/077090f7f31ba47af23f7cde8ac77c1e5f426d0a) (PR `#44`) |
| VT-03 Transaction retries and readback | Relevant parts of VT-01 and VT-02 | [Rust public contract](../../crates/vitreon/src/transaction/scoped.rs) and [engine tests](../../crates/vitreon/src/engine_tests/transaction_retries.rs) for overlapping reservations, automatic replay, application retries after readback, and committed outputs. | [`6d16b15`](https://github.com/Lfu001/vitreon/commit/6d16b151dc1956072a5b8fb46313d1fe9fda1c47) (PR `#45`) |
| VT-04 Concurrency control and identity | VT-02, VT-03 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [controlled interleavings](../../crates/vitreon/src/engine_tests/concurrency.rs) for point, absent-key, range, secondary-index and constraint dependencies, row locks and cancellation, and identity across attempts. | [`8968234`](https://github.com/Lfu001/vitreon/commit/8968234651f1907dbe34a3cafe19be62be7923eb) (PR `#46`) |
| VT-05 Result streams and resources | VT-02, VT-03 | [Readback contract](../../crates/vitreon/src/transaction/scoped.rs), [stream limits](../../crates/vitreon/src/stream.rs), and [engine tests](../../crates/vitreon/src/engine_tests/result_streams.rs) for completion, terminal failures, retries, cancellation, and batch limits. | [`26f1dae`](https://github.com/Lfu001/vitreon/commit/26f1dae61f0fdaecc27ac67169afe046d7dab06f) (PR `#47`) |
| VT-06 Durability, recovery, and corruption | VT-03 | [Recovery contract](../../crates/vitreon/src/lib.rs), [request status](../../crates/vitreon/src/database.rs), [errors](../../crates/vitreon/src/errors.rs) and [engine tests](../../crates/vitreon/src/engine_tests/durability.rs) for restart, uncertain outcomes and stopping on corruption. | [`20ed4b0`](https://github.com/Lfu001/vitreon/commit/20ed4b002b2ff325f0f21e23f67822b7206a4dab) (PR `#48`) |
| VT-07 Placement, ownership, and permissions | VT-01, VT-06 | [Targets and discovery](../../crates/vitreon/src/target.rs), [database lifecycle](../../crates/vitreon/src/database.rs), and [engine tests](../../crates/vitreon/src/engine_tests/placement.rs) for worktree separation, ownership, private access, diagnostics, and seed forks. | [`bc2dd7b`](https://github.com/Lfu001/vitreon/commit/bc2dd7b26cfa149ff57372d6688a704bfc4e1235) (PR `#49`) |
| VT-08 Schema history and typed open | VT-01, VT-06 | [Schema history](../../crates/vitreon/src/migration.rs), [typed database entry points](../../crates/vitreon/src/database.rs), and [engine tests](../../crates/vitreon/src/engine_tests/schema_history.rs) for whole-schema matching, append-only history, identities across changes and restart, and incompatible-open refusal. | [`e734045`](https://github.com/Lfu001/vitreon/commit/e734045b13f96898d62019913ccfc2bbcec2c4d7) (PR `#50`) |
| VT-09 Online migration and custom transforms | VT-04, VT-05, VT-06, VT-08 | [Administrative handle](../../crates/vitreon/src/database/migration.rs), [typed transforms](../../crates/vitreon/src/migration/transform.rs), and [engine tests](../../crates/vitreon/src/engine_tests/online_migration.rs) for concurrent unrelated commits, atomic publication, transform rollback, cancellation, and durable status after a lost response. | [`db55c2a`](https://github.com/Lfu001/vitreon/commit/db55c2ad8d59b30d1e18851eb937c77f6411a259) (PR `#61`) |
| VT-10 Compatibility and online backup | VT-06, VT-07, VT-08, VT-09 | [Release policy](#vt-10-release-compatibility), [storage version contract](../../crates/vitreon/src/persistent/format.rs), [backup and restore API](../../crates/vitreon/src/database/backup.rs), and [engine tests with older-format fixtures](../../crates/vitreon/src/engine_tests/backup.rs) for feature negotiation, online backup, original-format restore, and explicit updates. | [`e7df98e`](https://github.com/Lfu001/vitreon/commit/e7df98ed10aebaa14d524d83ac139c96657e45de) (PR `#63`) |

## Run the checks

From the repository root, run the engine and external acceptance tests on macOS or Linux. Enabling all features includes injected failures. Append a test filter such as `durability::` to run one module.

```sh
cargo test --locked --workspace --all-features
```

## Regression evidence and limits

- **VT-06** [durability evidence](durability-evidence.md) covers process exits at persistence boundaries, damaged rows, equality index keys and receipts, and loss of the active image while an older one remains valid. The historical Fjall and redb experiments used modified, closed databases. The E3 durable-boundary prototype compiled but received no behavioral testing. Neither those experiments nor injected failures establish physical power-loss results.
- **VT-08 and VT-09** gained additional cases in [`4a9c4fc`](https://github.com/Lfu001/vitreon/commit/4a9c4fc0455bf560fcfbb6320a9d43933d6aa520) (PR `#67`). The schema history tests check canonical encoding, parent-dependent identities and latent record damage. The online migration tests cover wait cycles across lock handoff and rollback after a transform panics.
- **VT-10** uses [catalog fixtures](../../crates/vitreon/src/engine_tests/fixtures/README.md) from an earlier database and modified catalogs to exercise optional and required features and unknown formats.

The [persistent target conditions](../../crates/vitreon/src/target.rs) still apply. Physical power cuts, real device and disk-full failures, and coverage across filesystem and device configurations need separate evidence. These tests do not establish sustained performance, resource consumption or space reclamation under load. Historical performance and capacity targets are calibration goals.

## VT-10 release compatibility

Maintain Rust source and storage format compatibility within each 0.x minor series starting at 0.1 and within each major series from 1.0 onward. New engines must continue to read and write supported formats. Keep format upgrades separate from ordinary opens, schema migrations and restores.

Announce the end of support in a prior release and provide alternatives and an official migration path. Users must be able to migrate old production databases and backups on a currently supported environment without installing an earlier engine or operating system. A fixed limit of two recent generations cannot replace this policy.

The catalog fixtures exercise specific formats. They do not verify source compatibility across releases or a migration path for every retired format. The initial scope excludes general downgrades, universal physical backup portability across operating systems and CPUs, and ABI compatibility for persisted execution plans.

## Scope outside the initial checks

- **Undecided APIs** include direct access to named sequences, CASCADE and SET NULL actions, user-deferred constraints, logical import and export, partial salvage and further index extensions.
- **Future work** includes SQL and other language interfaces, network or daemon access and encryption at rest.
- **Excluded from the initial scope** are distribution and replication, large-scale analytics and compatibility with other database dialects.
