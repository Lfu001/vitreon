# Phase 3: Tooling & Advanced Features

**Goal**: エコシステムを整備し、実用的な機能を拡充する。

## Milestones

1. **Blob Store (CAS)**
   - [ ] `blobs/` ディレクトリの実装。
   - [ ] 閾値を超えるデータの自動退避ロジック。
   - [ ] SHA-256 ハッシュ計算の実装。

2. **LSP-like Features**
   - [ ] ファイル監視 (`notify` crate)。
   - [ ] スキーマ変更の検知と通知。

3. **Optimization**
   - [ ] バッファプール (LRU Cache) の実装。
   - [ ] クエリオプティマイザ（統計情報に基づくインデックス選択）。

4. **TUI Dashboard**
   - [ ] `ratatui` を使った、リアルタイムで内部状態（WALサイズ、ページアクセス数）が見える管理画面。

**Definition of Done**:
Vitreonのエコシステムを使って、快適に開発・運用監視ができる状態。
