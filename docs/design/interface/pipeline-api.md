# Pipeline API Specification

VitreonはSQL文字列を使用せず、`QueryPipelineDescriptor` 構造体を通じてクエリを定義します。

## Core Structures

これらの構造体は `vitreon-proto` クレートで定義され、クライアント/サーバー間で共有されます。

```rust
/// クエリの「設計図」。実行時にはイミュータブル。
#[derive(Serialize, Deserialize)]
pub struct QueryPipelineDescriptor {
    pub table_name: String,
    pub steps: Vec<QueryStep>,
}

#[derive(Serialize, Deserialize)]
pub enum QueryStep {
    /// フィルタリング (WHERE)
    Filter(Expr),
    /// 射影 (SELECT column)
    Project(Vec<String>),
    /// ソート (ORDER BY)
    Sort { col: String, desc: bool },
    /// 件数制限 (LIMIT)
    Limit(usize),
}

/// 条件式ツリー
#[derive(Serialize, Deserialize)]
pub enum Expr {
    Column(String),
    Literal(Value),
    Eq(Box<Expr>, Box<Expr>),
    Gt(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    // ...
}
```

## Example Usage (Client Side)

```rust
// ユーザーは以下のようにチェーンメソッドでDescriptorを構築する
let pipeline = client.table("users")
    .filter(col("age").gt(20))
    .project(vec!["name", "email"])
    .build();

// 実行（サーバーへDescriptorを送信 -> 結果を受信）
let rows = client.execute(&pipeline).await?;
```
