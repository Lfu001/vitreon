# Phase 1: Embedded Storage Engine

**Goal**: Rustのライブラリとして、ファイルへの読み書きと基本的な検索ができる状態にする。

## Milestones

1. **File Abstraction Layer**
   - [ ] `Pager` 構造体の実装 (Open file, mmap, read/write page).
   - [ ] Page 0 (JSON Header) の読み書きとパース (`serde_json`).
   - [ ] Page 1+ (Slotted Page) のバイナリレイアウト実装 (`zerocopy`).

2. **Access Method (Read-Only)**
   - [ ] 既に整列されたデータをバルクインサートする機能（テストデータ作成用）。
   - [ ] B+Tree の `search` アルゴリズムの実装。
   - [ ] キーの BigEndian エンコーディングの実装。

3. **Query Pipeline (Basic)**
   - [ ] `QueryPipelineDescriptor` の定義。
   - [ ] Filter (WHERE) と Project (SELECT) の実行エンジンの実装。
   - [ ] イテレータパターンによるデータのスキャン。

4. **Basic WAL**
   - [ ] ログファイルへの追記実装。
   - [ ] 起動時のRedoリカバリ（簡易版）。

**Definition of Done**:
CLIツールからライブラリを呼び出し、`users` テーブルから `id=1` のユーザーを取得できること。
