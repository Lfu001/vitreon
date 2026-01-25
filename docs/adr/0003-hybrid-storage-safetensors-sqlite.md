# 3. Hybrid Storage Format: Safetensors Header + Slotted Pages

Date: 2025-01-25
Status: Accepted

## Context

学習用DBにおいて、バイナリ形式のファイルフォーマットはデバッグが難しく、"Explicit like Glass"（ガラスのような透明性）というVitreonの思想に反する。
しかし、完全なテキスト形式（CSV/JSON）では、ランダムアクセス（特定行の読み書き）が遅く、RDBMSとしての学習効果が薄い。

## Decision

**「自己記述的なJSONヘッダ」** と **「固定長ページ」** を組み合わせたハイブリッドフォーマットを採用する。

1. **Page 0 (Metadata)**: [Safetensors](https://github.com/huggingface/safetensors) の設計を採用。
   * 最初の8バイトでヘッダサイズを示し、続く領域にJSON形式でテーブル定義（スキーマ）を記述する。
   * これにより、バイナリエディタを使わずとも `cat` コマンド等でファイルの中身（スキーマ）が確認可能になる。
2. **Page 1+ (Data)**: 一般的なRDBMS（PostgreSQL/SQLite）と同様の **4KB固定長スロットページ (Slotted Page)** を採用する。

## Consequences

**Positive:**

* **可読性**: ファイルの先頭を見るだけで、どのバージョンのスキーマか即座に判別できる。
* **安全性**: Rustの `serde_json` を用いることで、メタデータのパースが型安全かつ容易になる。
* **パフォーマンス**: データ部は固定長ブロック管理なので、O(1) のランダムアクセスが可能。

**Negative:**

* ヘッダサイズ（Page 0）の上限が4KB（またはその倍数）に制限されるため、極端に巨大なスキーマ定義は苦手。

## References

* [Safetensors Format Specification](https://huggingface.co/docs/safetensors/index)
* [PostgreSQL Database Page Layout](https://www.postgresql.org/docs/current/storage-page-layout.html)
