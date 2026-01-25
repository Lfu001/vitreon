# 2. Adopt Rust-native "Pipeline" API over SQL

Date: 2025-01-25
Status: Accepted

## Context

RDBMSといえばSQLが標準インターフェースであるが、以下の課題がある：

1. **型安全性の欠如**: SQLは文字列であり、実行時まで構文エラーや型不整合（IntカラムにStringを入れる等）が分からない。
2. **実装コスト**: 堅牢なSQLパーサーの実装はそれ自体が巨大なプロジェクトであり、Vitreonの本質（ストレージエンジンやDB構造の学習）から逸れる恐れがある。
3. **隠蔽性**: `SELECT *` の裏で何が行われるかがブラックボックスになりがちである。

## Decision

SQL文字列のパースを行わず、Rustのコードでクエリ構造体（Descriptor）を構築する **「パイプラインAPI」** を採用する。
この設計は、WebGPUのRust実装である `wgpu` の `RenderPipelineDescriptor` / `CommandEncoder` パターンに強く影響を受けている。

### API Image

```rust
let pipeline = device.create_query_pipeline(&QueryPipelineDescriptor {
    layout: &user_layout,
    filter: Some(col("age").gt(20)),
    projection: vec![col("name")],
});
```

## Consequences

**Positive:**

* **究極の型安全性**: クエリの構築段階でRustコンパイラが型チェックを行うため、不正なクエリをコンパイルエラーにできる。
* **明示性 (Explicitness)**: ユーザーは「クエリ計画」を意識して記述するため、DBの動作原理への理解が深まる（Vitreonの思想 "Explicit like Glass" に合致）。
* **パーサー不要**: 文字列解析をスキップし、エンジン実装に集中できる。

**Negative:**

* **冗長性**: SQLなら1行で書けるクエリが、数行のRustコードになる（ボイラープレートの増加）。
* **互換性**: 既存のSQLクライアントツールが使用できない。

## References

* [wgpu-rs definition of RenderPipelineDescriptor](https://docs.rs/wgpu/latest/wgpu/struct.RenderPipelineDescriptor.html)
