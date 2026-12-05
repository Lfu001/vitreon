# Initial requirements and acceptance work

Read the referenced sections for the contract. The prerequisites guide integration order. Research and acceptance-test design can start earlier. Record the tests and candidate commit when closing a task.

| Requirement | Approved sections | Integration prerequisites | Acceptance checks |
| --- | --- | --- | --- |
| VT-01 Typed operations and temporary databases | Atlas `#product`, API `#database`, `#commands`, `#return-values` | — | Use the public types from a separate crate. Check command order, readback, and result types. |
| VT-02 Relational operations and types | Atlas `#product`, `#queries`, API `#query`, `#crud` | VT-01 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [external table-driven tests](../../crates/vitreon-acceptance/tests/relational.rs) for point and range queries, pagination, joins, aggregates, types and comparisons, NULL, constraints, and expression errors. |
| VT-03 Transaction retries and readback | Atlas `#transactions`, API `#transaction`, `#return-values`, `#errors` | Relevant parts of VT-01 and VT-02 | [Rust public contract](../../crates/vitreon/src/transaction.rs) and [external tests](../../crates/vitreon-acceptance/tests/transaction_retries.rs) for overlapping reservations, automatic replay, application retries after readback, and committed outputs. |
| VT-04 Concurrency control and identity | Atlas `#transactions` | VT-02, VT-03 | [Rust public contract](../../crates/vitreon/src/lib.rs) and [controlled interleavings](../../crates/vitreon-acceptance/tests/concurrency.rs) for point, absent-key, range, secondary-index and constraint dependencies, row locks and cancellation, and identity across attempts. |
| VT-05 Result streams and resources | Atlas `#product`, `#question-stream`, handoff `#stream-contract` | VT-02, VT-03 | [Readback contract](../../crates/vitreon/src/transaction.rs), [stream limits](../../crates/vitreon/src/stream.rs), and [external tests](../../crates/vitreon-acceptance/tests/result_streams.rs) for completion, terminal failures, retries, cancellation, and batch limits. |
| VT-06 Durability, recovery, and corruption | Atlas `#durability`, API `#errors` | VT-03 | Inject failures at persistence boundaries and restart. Check outcome distinctions and stopping on corruption. Record simulated failures and physical power-cut results separately. |
| VT-07 Placement, ownership, and permissions | Atlas `#placement`, `#security`, API `#database` | VT-01, VT-06 | [Targets and discovery](../../crates/vitreon/src/target.rs), [database lifecycle](../../crates/vitreon/src/database.rs), and [external tests](../../crates/vitreon-acceptance/tests/placement.rs) for worktree separation, ownership, private access, diagnostics, and seed forks. |
| VT-08 Schema history and typed open | Atlas `#migration`, API `#database`, `#migration` | VT-01, VT-06 | Check whole-schema matching, append-only history, IDs after rename or drop and re-add, and refusal on an incompatible open. |
| VT-09 Online migration and custom transforms | Atlas `#migration`, API `#migration` | VT-04, VT-05, VT-06, VT-08 | Check unrelated work during migration, atomic publication, rollback after a transform failure, and request status after a lost response. |
| VT-10 Compatibility and online backup | Atlas `#compatibility`, `#question-backup`, `#security` | VT-06, VT-07, VT-08, VT-09 | Use older-format fixtures to check unknown features, online backup, and restoration to the original format. |

Track the deferred items in Atlas `#scope` separately until their scope is decided.
