# VT-06 durability evidence

The typed persistence tests create new databases in temporary directories and use the same publication code as ordinary commits. Run them with `cargo test --locked --workspace --all-features`. The fault-injection feature exposes observers for tests.

## Process and fault simulation

The recorded local runs used macOS 27.2.1 (26B131) on arm64, with temporary directories on a local journaled APFS volume. The host reported an Apple SSD AP0512Q. The operating system and device remained running during every test.

- A child process commits through the typed API and the parent reopens the database. Both tables, equality lookups, the schema and its constraints, the generated identity sequence, and the request receipt agree.
- Typed tests inject an I/O error and terminate the committing child at each of seven boundaries. They check known noncommit or outcome unknown, read-only recovery requirements, recovered rows and receipts, and deduplication when resubmitting an already committed ID. The storage tests also send SIGKILL at the corresponding boundaries and model the earlier directory view by restoring the pre-publication head in disposable fixtures.
- The Fjall counterexample lost required committed log evidence and still accepted an older state. The analogous snapshot tests remove the active image or present a valid older head. The candidate rejects these cases and keeps the files available for diagnosis.
- The redb counterexamples modified a key or value and got an ordinary read without a corruption error. The candidate verifies each lookup page, selected row and queried receipt against the active catalog. An equality lookup for a known row reports corruption after a one-bit change to its persisted index key. The leaf remains valid JSON and the row stays intact. Other tests modify a selected row, a receipt, and the catalog, exercise open handles and reopen, and compare the resulting files byte for byte.
- A batch that discovers corruption returns the original storage error before exposing its unfinished results. A request-status call that discovers a damaged receipt wakes a transaction waiting for a row lock while the application still holds the locking transaction.
- Tests classify failure to verify the active image before publication as a known noncommit for an admitted request. Reservation recovery checks its selected catalog before modifying publication records in either access mode.
- The frozen `e3-durable-boundary` artifact remains unverified. The test results above come from this candidate's storage and typed API. See the frozen evidence with `node scripts/read-spec.mjs 'handoff#storage-evidence'`.

Clean typed open validates the publication metadata, extent and catalog. Equality queries visit authenticated index pages and the rows they select. Request status follows its index to the requested receipt. In a fixture larger than 4 MB with 2,048 indexed rows, the test counts requested storage bytes and enforces limits of 8 KiB at open, 64 KiB for a point read and its transaction completion, and 8 KiB for request status. A deferred read also continues from its original file after two successive publications reuse the file slot.

The identity reservation store publishes the high-water mark before a generated value can be read back. An abandoned transaction leaves the corresponding gap after reopening. Each snapshot carries its own integrity footer, which a writer verifies before reusing an old slot. A damaged prior image remains available for diagnosis.

Writes serialize and sync a complete successor image before publishing its reference and sealing a separate witness. Memory and bytes written on a commit grow with the image size. The measurements cover small databases.

## Physical power cut

**Unrun.** The test machine stayed powered and the tests exercised filesystem calls through the running kernel. The storage procedure depends on atomic directory entry replacement and ordering across completed file and directory persistence barriers. The macOS path uses `F_FULLFSYNC` on regular files and `fsync` on directories. The Linux path uses `fsync` for files and directories. The device must honor the corresponding cache flushes. This run establishes no physical power-loss result or measured device flush behavior.
