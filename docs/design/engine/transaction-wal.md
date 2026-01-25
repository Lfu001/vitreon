# Transaction & WAL Specification

Vitreonは、データの整合性と並行性を担保するために WAL (Write-Ahead Log) プロトコルを使用します。

## WAL File Format (`data.wal`)

WALファイルは、一連の「WALフレーム」の連続です。

```text
+------------------------------------------------+
| WAL Header (32 bytes)                          |
| - Magic Number, Version, Page Size, Checksum   |
+------------------------------------------------+
| Frame 1 Header (24 bytes)                      |
| - Page ID, Salt, Checksum                      |
+------------------------------------------------+
| Frame 1 Data (4096 bytes)                      |
| - Copy of the modified page content            |
+------------------------------------------------+
| Frame 2 ...                                    |
+------------------------------------------------+
```

### SWMR Logic (Rust Implementation Strategy)

プロセス内の並行制御には、メタデータのみを保護するロック戦略を用います。

```mermaid
sequenceDiagram
    participant Reader
    participant SharedState
    participant Writer
    participant Disk(WAL)

    Note over Reader: Read Transaction Start
    Reader->>SharedState: Read current_wal_index (Instant lock)
    SharedState-->>Reader: Returns index=100
    
    par Parallel Execution
        Reader->>Disk(WAL): Read frames 0..100
        Note right of Writer: Write Transaction
        Writer->>Disk(WAL): Append frame 101, 102...
    end

    Note right of Writer: Commit
    Writer->>SharedState: Update current_wal_index = 102 (Write lock)
```

1. **Writer**: 常にファイルの末尾に追記する。`fsync` が成功した後、共有メモリ上の「最新コミット位置」を更新する。
2. **Reader**: トランザクション開始時に「最新コミット位置」を取得し、その時点のスナップショットとして振る舞う。

### Checkpoint (Merge)

WALが一定サイズ（例: 4MB）を超えた場合、または明示的なコマンドがあった場合、WALの内容をメインDBファイルに書き戻す（Checkpoint）。

1. WAL全体をロックする（Writerをブロック）。
2. WAL内の最新のページデータを `data.bin` の該当位置に上書きコピーする。
3. `data.bin` を `fsync`。
4. WALを切り詰める（Truncate）。
