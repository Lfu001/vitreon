# Phase 2: RPC Server & Write Operations

**Goal**: サーバーとして稼働させ、データの追加・更新と複数クライアントからの接続を可能にする。

## Milestones

1. **B+Tree Write Operations**
   - [ ] Leaf Node の Split (分裂) ロジック。
   - [ ] Internal Node への Key Promotion。
   - [ ] Root Node の更新フロー。

2. **Full WAL & Concurrency**
   - [ ] Checkpoint (WAL -> Main DB) の実装。
   - [ ] `RwLock` を用いた SWMR (Single Writer Multiple Readers) の制御。

3. **gRPC Server**
   - [ ] `tonic` クレートを用いた gRPC サーバーの実装。
   - [ ] `vitreon-client` SDK の作成。

4. **CLI Client**
   - [ ] `vitreon-cli` ツール。サーバーに接続し、クエリ結果を表形式で表示する。

**Definition of Done**:
2つのターミナルを開き、片方でデータをInsertし続けながら、もう片方でSelectしてもエラーにならずデータが読めること。
