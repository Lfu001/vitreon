# System Overview

Vitreonは、RustのWorkspace機能を活用し、役割ごとに責務を分離したマルチクレート構成を採用しています。

## Crate Structure

| Crate | Role | Description |
| :--- | :--- | :--- |
| **`vitreon-core`** | **Engine** | データベースの心臓部。ファイル入出力、B+Tree操作、トランザクション管理を行う。外部通信機能は持たない純粋なライブラリ。 |
| **`vitreon-proto`** | **Protocol** | クライアントとサーバーで共有する型定義（Schema, QueryDescriptor, Rowなど）。`serde` によるシリアライズ定義を含む。 |
| **`vitreon-server`** | **Daemon** | `core` をラップし、gRPC/TCP等でリクエストを受け付けるサーバープロセス。LSPのようなツール連携のバックエンドとなる。 |
| **`vitreon-client`** | **SDK** | ユーザーが利用するライブラリ。`server` と通信するか、開発モードでは `core` を直接呼ぶ機能を提供する。 |

## Technology Stack

* **Language**: Rust (Edition 2024 or latest stable)
* **Serialization**: `serde`, `bincode` (Internal), `serde_json` (Metadata)
* **Storage**:
  * Metadata: JSON (Safetensors-inspired header)
  * Data: Fixed-size Slotted Pages
  * Blob: CAS (Content Addressable Storage)
* **Concurrency**: SWMR (Single Writer, Multiple Readers) via WAL
* **Interface**: Builder/Descriptor Pattern (wgpu-inspired)
