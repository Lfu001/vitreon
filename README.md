# Vitreon

Vitreon is an embedded relational database for Rust. Define tables as Rust structs, prepare typed queries and writes, and run them in serializable transactions.

## Insert and read your first row

With Rustup and Cargo installed, run this command from the repository root. Rustup uses the [pinned toolchain](rust-toolchain.toml). Each run starts with a fresh in-memory database.

```sh
cargo run --locked -p vitreon --example stock
```

The program prints `Inserted 1 row. SKU 42 has 3 units.` Follow the [stock example](crates/vitreon/examples/stock.rs) to see where each result comes from.

1. Derive `Table` and `Params` on `Stock` to use the same struct for stored rows and insert inputs. The `Shop` schema lists the tables available through `Database<Shop>`.
2. Prepare an insert and a lookup on that database. Bind a stock record to the insert and `()` to the lookup, which takes no inputs.
3. Record the insert before the lookup. Submitting the buffer executes both in order, so the read ticket yields the new quantity. The end of the stream confirms there is only one match.
4. Release the row stream and commit. Use the write ticket on the committed transaction to get the inserted row count.

Try changing the quantity in both the input and the final assertion. Run the command again to see the updated quantity.

## Back up a database and verify the restore

On macOS or Linux, run the [backup example](crates/vitreon/examples/backup.rs) with your temporary directory on a local filesystem. It creates a disposable database, archive and restore destination and removes them when it exits normally.

```sh
cargo run --locked -p vitreon --example backup
```

Look for `Verified the source commit and all 3 restored rows.` To use the same procedure with your own data, keep the source open and choose two unused paths outside all database directories.

1. Call `Database::backup` on the existing handle. A read-only handle works too. Set the byte limit in `BackupOptions` to cover the archive.
2. Call `Admin::restore` with the archive and a new persistent target. Size this limit for the restored files, which can differ in size from the archive. Check that the returned `BackupInfo` matches the saved one.
3. Open the restored database with the matching schema. Verify known rows from the backed-up version. If reading in batches, continue until `Ok(None)` and check that the transaction commits.

Keep the archive private. A restored database has its own identity. Check the status of any uncertain source write on the original database.

## Browse the API

Generate the reference for this checkout and open it in your browser.

```sh
cargo doc --locked -p vitreon --no-deps --open
```

For a headless build, omit `--open` and open `target/doc/vitreon/index.html` later. Start with `Database` for the complete example. Run `cargo test --locked -p vitreon --doc` to check the Rustdoc examples.
