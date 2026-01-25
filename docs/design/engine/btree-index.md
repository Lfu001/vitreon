# B+Tree Index Specification

Vitreonは、データの検索と範囲スキャンを高速化するために **B+Tree** を採用します。
全てのテーブルデータは、Primary Keyをキーとする B+Tree (Clustered Index) として `data.bin` に格納されます。

## Node Types

ページヘッダの `is_leaf` フラグにより区別されます。

### 1. Internal Node (is_leaf = 0)

* **役割**: ナビゲーション。データは持たず、子ページへのポインタのみを持つ。
* **構造**: `P0, K1, P1, K2, P2 ...`
  * $K_i$: キー
  * $P_i$: Page ID (u32)
  * 条件: $Key(P_i) < K_{i+1} \le Key(P_{i+1})$

### 2. Leaf Node (is_leaf = 1)

* **役割**: データ格納。
* **構造**: `[Key1, Value1], [Key2, Value2] ...`
* **Sibling Ptr**: 右隣のリーフページID (`right_sibling`) を持ち、全件スキャンを高速化する。

## Key Encoding (Memcmp-compatible)

「型安全性」と「バイト列比較」を両立させるため、物理層では全てのキーを **Big Endian** のバイト列に変換して保存します。

| Rust Type | Encoding Strategy | Example (`1`) |
| :--- | :--- | :--- |
| `u32` | Big Endian | `0x00 00 00 01` |
| `i32` | Flip Sign Bit + Big Endian | `0x80 00 00 01` (for 1), `0x7F FF FF FF` (for -1) |
| `String` | UTF-8 Bytes | `0x61 62 63` ("abc") |

* **注釈**: `i32` の符号ビット反転は、負の数を正の数より小さく扱うために必要です（単純なバイト比較だと `0xFF`(-1) > `0x00`(0) となってしまうため）。

## Search Algorithm

```rust
fn search(page_id: u32, key: &[u8]) -> Option<Vec<u8>> {
    let page = get_page(page_id);
    
    if page.is_leaf() {
        // リーフ内を二分探索 (Binary Search)
        return page.find_value(key);
    } else {
        // 内部ノード：キーを超えない最大のポインタを探す
        let child_id = page.find_child_ptr(key);
        return search(child_id, key); // Loop in implementation
    }
}
```
