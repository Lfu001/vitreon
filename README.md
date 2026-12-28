# Vitreon

[![Vitreon on crates.io](https://img.shields.io/crates/v/vitreon)](https://crates.io/crates/vitreon)
[![API documentation on docs.rs](https://img.shields.io/docsrs/vitreon?label=docs.rs)](https://docs.rs/vitreon/latest/vitreon/)
[![CI on main](https://img.shields.io/github/actions/workflow/status/Lfu001/vitreon/ci.yml?branch=main&label=CI)](https://github.com/Lfu001/vitreon/actions/workflows/ci.yml?query=branch%3Amain)

Vitreon is an embedded relational database for Rust. Store application data in a local directory or run tests against a fresh in-memory database. Both use the same Rust schema, typed queries and serializable transactions.

Define tables as structs and build queries from their columns. For example, a stock lookup can return just the quantity as an `i64`, or a pair of values when you select both the SKU and the quantity. Prepare a query once and bind different inputs on each use.

Rust checks schema declarations and query structure at compile time, including table membership and parameter types. Checks that depend on actual data, such as whether a key already exists, run against the database.

## Get started

> [!WARNING]
> Vitreon is in alpha. APIs and the on-disk format may change between versions. Use disposable data for evaluation.
>
> Currently, only macOS and Linux are supported.

Create a new project and add Vitreon.

```sh
cargo new --bin shop
cd shop
cargo add vitreon@=0.1.0-alpha.1 futures@0.3
```

Replace `src/main.rs` with this program. It creates the stock table and prepares a query for items with fewer than five units available.

```rust
use futures::executor::block_on;
use vitreon::{Database, ParamLayout, Pipeline, PipelineDescriptor, Schema, Table, Target};

#[derive(Table)]
struct Stock {
    #[vitreon(primary_key)]
    sku: i64,
    available: i64,
}

#[derive(Schema)]
#[allow(dead_code)]
struct Shop {
    stock: Stock,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    block_on(async {
        let target = Target::temporary();
        let db = Database::<Shop>::create(&target).await?;
        let low_stock = Pipeline::new(PipelineDescriptor {
            operation: Stock::select((Stock::sku, Stock::available))
                .filter(Stock::available.lt(5_i64)),
            params: ParamLayout::<()>::new(),
        });
        let _query = db.prepare(&low_stock).await?;
        println!("Stock table ready.");
        Ok(())
    })
}
```

Run `cargo run --locked`. The program prints `Stock table ready.` after the database accepts the query. The new table is empty. Preparing the query does not execute it.

## Database lifetime

- **Temporary** — Each `Target::temporary()` creates an independent target. The database lives in memory while a target or handle owns it. Running the program again starts fresh.
- **Persistent** — On macOS and Linux, pass a `Target::path` for an unused directory to `Database::create`. Reopen it with `Database::open` and the matching schema. Clone the database handle to share one open database.

Persistent storage requires a local filesystem with atomic replacement and effective persistence barriers, and a device that honors cache flushes. Each write commit publishes a complete database image, so memory use and write volume grow with database size.

## Learn more

Browse the [documentation source](https://github.com/Lfu001/vitreon-website) or explore the [example applications](https://github.com/Lfu001/vitreon-examples).

Use [GitHub Issues](https://github.com/Lfu001/vitreon/issues) for bug reports and suggestions. We accept external feedback through issues only.

## License

Use Vitreon under either the [MIT License](LICENSE-MIT) or the [Apache License, Version 2.0](LICENSE-APACHE), at your choice.
