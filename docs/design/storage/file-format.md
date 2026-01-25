# File Format Specification

Vitreonのテーブルファイル (`data.bin`) は、**4KB (4096 bytes)** を1ページとするページング構造を持ちます。

## Page 0: Superblock (Metadata)

Safetensorsにインスパイアされた、JSONヘッダ領域です。

| Offset | Type | Description |
| :--- | :--- | :--- |
| `0x00` | `u64 (LE)` | **Header Size (N)**. JSONデータのバイト長。 |
| `0x08` | `u8[N]` | **JSON Header**. UTF-8文字列。 |
| `0x08+N` | `u8[...]` | **Padding**. ページの末尾(4096)まで `0x20` (Space) または `0x00` で埋める。 |

### JSON Schema Example

```json
{
  "table_name": "users",
  "page_size": 4096,
  "columns": [
    {"name": "id", "type": "Integer", "primary_key": true},
    {"name": "name", "type": "Text"},
    {"name": "bio", "type": "Blob"} 
  ]
}
```

## Page 1+: Slotted Page (Data)

レコードデータを格納する一般的なページ構造です。

```plaintext
+-------------------------------------------------------+
| Page Header (Fixed Size)                              |
+-------------------------------------------------------+
| Slot Pointer Array  -->         <-- Free Space        |
| [Offset|Len] [Offset|Len] ...                         |
+-------------------------------------------------------+
| ... Free Space ...                                    |
+-------------------------------------------------------+
|                (Grows Upwards)        <-- Data Cells  |
|                        ... [Cell 2 Data] [Cell 1 Data]|
+-------------------------------------------------------+
```

### Page Header Structure (Rust)

```rust
#[repr(C)]
struct PageHeader {
    page_id: u32,
    is_leaf: u8,        // 1=Leaf, 0=Internal (B+Tree)
    num_cells: u16,     // 格納されているレコード数
    free_start: u16,    // 空き領域の開始オフセット
    free_end: u16,      // 空き領域の終了オフセット
    right_sibling: u32, // 次のページID (Range Scan用)
}
```
