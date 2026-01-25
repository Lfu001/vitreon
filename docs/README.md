# Vitreon (ヴィトレオン)

> **"Explicit like Glass, Robust like Rust."**

Vitreonは、Rustによる学習用のリレーショナルデータベースマネジメントシステム（RDBMS）です。
ブラックボックスになりがちなDBMSの内部構造を「透明（Explicit）」にし、Rustの型システムを活用した「堅牢（Robust）」な設計を探求することを目的としています。

名前の由来: Latin *Vitreus* (ガラスのような) + *on* (粒子・単位)

## 📚 Documentation Structure

Vitreonのドキュメントは「決定（なぜ）」と「仕様（現在）」を分離して管理しています。

* **[🏛️ Architecture Decision Records (ADR)](./adr/)**
  * 技術選定や設計方針の「なぜ」を記録した履歴です。迷ったときはここを参照します。
* **[📐 Design Specifications](./design/)**
  * 現在の実装に基づいた詳細な仕様書です。
  * [System Overview](./design/00-system-overview.md)
  * [Storage Specification](./design/storage/)
  * [Interface & Type System](./design/interface/)
* **[🗺️ Roadmap](./roadmap/)**
  * 開発フェーズの計画書です。

## 🏗️ Architecture Overview

Vitreonは、Rustのワークスペース機能を用いたモジュラー構成を採用しています。

```mermaid
graph TD
    User[User Application / CLI] --> Client[vitreon-client]
    
    subgraph "Vitreon Workspace"
        Client --> Proto[vitreon-proto]
        Server[vitreon-server] --> Proto
        Server --> Core[vitreon-core]
        Core --> Storage[(Filesystem .vitreon/)]
    end

    %% Phase 1 (Embedded) path
    User -.->|Phase 1: Direct Link| Core
```

## 🚀 Key Features

* **Type-Safe Pipeline API**: SQL文字列を排除し、`wgpu` にインスパイアされたDescriptor/Encoderパターンによるコンパイル時型安全性を実現。
* **Workspace-Local Storage**: `venv` / `uvx` スタイルのプロジェクトローカルなデータ管理。
* **Hybrid Storage Format**: 人間が読めるJSONヘッダ（Safetensors風）と、効率的な固定長ページ（Slotted Page）の融合。
* **Modern Concurrency**: WAL (Write-Ahead Logging) と SWMR (Single Writer Multiple Readers) によるロックフリー読み取り。

## 🛠️ Development

```sh
# ビルド
cargo build

# テスト実行
cargo test
```
