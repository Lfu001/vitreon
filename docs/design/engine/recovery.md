# Crash Recovery Specification

Vitreonの起動時（`Vitreon::open()`）には、必ずリカバリフェーズが実行されます。

## Recovery Algorithm (Redo-Only)

Vitreonは「Redoログ」アプローチを採用します。Undo（ロールバック）情報はWALには記録せず、失敗したトランザクションは単にWALインデックスを更新しないことで無効化します。

### Startup Flow

1. **Check WAL**: 対象のテーブルディレクトリに `data.wal` が存在するか確認。
2. **Verify**: WALファイルのヘッダと、各フレームのチェックサム（CRC32等）を検証。
   * 破損したフレームが見つかった場合、それ以降のデータは無視する（Truncate）。
3. **Replay (Redo)**:
   * 有効なWALフレームを先頭から順に読み込む。
   * メインファイル `data.bin` の対応するページ位置にデータを上書きする。
4. **Cleanup**:
   * 全ての適用が完了したら、`data.bin` を同期し、`data.wal` を削除する。

このプロセスにより、電源断直前のコミット済みデータまでが完全に復元されます。
