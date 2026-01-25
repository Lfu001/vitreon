# Blob Store Specification (CAS)

Vitreonは、巨大なデータをメインページから分離し、**Content Addressable Storage (CAS)** として管理します。

## Threshold

カラムデータのサイズが **Page Size / 4 (例: 1KB)** を超える場合、自動的にBlob Storeへ退避されます。

## Storage Logic

1. **Hash Calculation**: 対象データの SHA-256 ハッシュを計算する。
2. **Addressing**:
   * Hash: `a1b2c3d4...`
   * Path: `.vitreon/blobs/a1/b2c3d4...` (先頭2文字でディレクトリ分割)
3. **Write**:
   * ファイルが既に存在すれば何もしない（重複排除）。
   * 存在しなければ書き込む。
4. **Reference**:
   * メインテーブル (`data.bin`) のセルには、以下の「Blob参照マーカー」を格納する。

### Blob Reference Marker

メインテーブルに格納される値の構造：

| Byte | Value | Description |
| :--- | :--- | :--- |
| 0 | `0xFF` | **Marker**. Blob参照であることを示す特殊バイト。 |
| 1-32 | `[u8; 32]` | **Hash**. データのSHA-256ハッシュ値。 |
