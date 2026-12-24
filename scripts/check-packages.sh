#!/bin/sh
# Run from the library root. Resolve unpublished crates only from fresh archives.
set -eu

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cargo package --locked --workspace --exclude vitreon-acceptance-tests \
    --exclude-lockfile --no-verify --target-dir "$tmp" "$@"

for name in vitreon vitreon-derive vitreon-storage; do
    mkdir "$tmp/$name"
    tar -xf "$tmp/package/$name-"[0-9]*.crate -C "$tmp/$name" --strip-components 1
    cmp LICENSE-APACHE "$tmp/$name/LICENSE-APACHE"
    cmp LICENSE-MIT "$tmp/$name/LICENSE-MIT"
done
cmp README.md "$tmp/vitreon/README.md"

# Preserve the toolchain and dependency age policy outside the source tree.
cp rust-toolchain.toml "$tmp/"
mkdir "$tmp/.cargo"
cp .cargo/config.toml "$tmp/.cargo/"
cd "$tmp"
cat >> .cargo/config.toml <<'TOML'

[patch.crates-io]
vitreon-derive = { path = "vitreon-derive" }
vitreon-storage = { path = "vitreon-storage" }
TOML

export CARGO_TARGET_DIR="$PWD/target"
cargo test --manifest-path vitreon/Cargo.toml --doc
RUSTDOCFLAGS='-D warnings' cargo doc --manifest-path vitreon/Cargo.toml --no-deps --locked
test -s target/doc/vitreon/index.html

mkdir -p shop/src
cat > shop/Cargo.toml <<'TOML'
[package]
name = "shop"
edition = "2024"

[dependencies]
futures = "0.3"
vitreon = { path = "../vitreon" }
TOML
awk '/^```rust$/ { code=1; next } /^```$/ { code=0 } code' vitreon/README.md > shop/src/main.rs
output=$(cargo run --manifest-path shop/Cargo.toml --quiet)
echo "$output"
test "$output" = 'Stock table ready.'
