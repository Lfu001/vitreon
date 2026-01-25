# 4. Concurrency Model: SWMR with Write-Ahead Logging (WAL)

Date: 2025-01-25
Status: Accepted

## Context

データベースにおいて「読み込み」と「書き込み」の競合をどう捌くかはパフォーマンスの要である。
単純な `RwLock<File>`（ファイル全体のロック）では、書き込み中に読み込みが完全にブロックされてしまい、Rustの並行性能を活かせない。
かといって、行レベルロック（Row-level locking）は実装難易度が高すぎる。

## Decision

SQLiteのWALモードを参考にした **SWMR (Single Writer, Multiple Readers)** モデルを採用する。

1. **Write-Ahead Logging (WAL)**:
   * 変更はメインファイル(`data.bin`)に直接書き込まず、まずログファイル(`data.wal`)に追記する。
   * これにより、メインファイルは常に「クリーンな状態」を保てる。
2. **Snapshot Isolation**:
   * Readerは、トランザクション開始時点でのWALの終了位置を確認し、それ以前のデータのみを読み取る。
   * WriterがWALに新しいデータを追記しても、既存のReaderには影響しない（ロックフリー読み取り）。

## Consequences

**Positive:**

* **高並行性**: 書き込み中でも読み込みがブロックされない（逆も然り）。
* **原子性 (Atomicity)**: WALへの書き込みが完了し、fsyncされた瞬間にコミットとなるため、中途半端な更新が発生しない。
* **耐久性 (Durability)**: クラッシュしてもWALから復旧可能。

**Negative:**

* 定期的にWALをメインファイルに統合する「チェックポイント（Checkpoint）」処理が必要になる。

## References

* [SQLite WAL Documentation](https://www.sqlite.org/wal.html)
