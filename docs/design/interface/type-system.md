# Type System Specification

Vitreonにおける「Rustの型」「スキーマ定義」「ディスク上の表現」のマッピング仕様です。

## Value Enum (In-Memory)

メモリ上での値のやり取りには、全ての型を包含する代数的データ型（Enum）を使用します。

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Integer(i64), // 内部的には常に64bitで扱う
    Float(f64),
    Text(String),
    Blob(Vec<u8>),
    // Date/Time系は必要に応じて追加
}
```

## Type Mapping

| JSON Schema Type | Rust Type (vitreon-core) | Disk Encoding (Big Endian) | Note |
| :--- | :--- | :--- | :--- |
| "Integer" | `Value::Integer(i64)` | `i64` (8 bytes) | 符号ビット反転処理を行う(Memcmp対応) |
| "Real" | `Value::Float(f64)` | `f64` (8 bytes) | IEEE 754 |
| "Text" | `Value::Text(String)` | `u32` (len) + Bytes | UTF-8 |
| "Blob" | `Value::Blob(Vec<u8>)` | `0xFF` + Hash (32 bytes) | CAS参照 (閾値を超える場合) |
| "Boolean" | `Value::Bool(bool)` | `u8` (1 byte) | "0=False, 1=True" |

## Null Handling

Vitreonは、各レコード（Row）の先頭に **NULL Bitmap** を配置することでNULLを管理します。`Value::Null` をディスク上のデータ領域に書き込むことはありません。

### Row Layout on Disk

```plaintext
[Header: u8 (Total Length)] 
[Null Bitmap: ceil(num_columns / 8) bytes] 
[Column 1 Data] 
[Column 2 Data] ...
```

* 例: 3カラム `(id: 1, name: NULL, age: 20)` の場合
  * Bitmap: `0b01000000` (2ビット目が1 = 2番目のカラムはNULL)
  * Data Area: `[1のエンコード] [20のエンコード]` (`name`のデータ領域はスキップされる)
