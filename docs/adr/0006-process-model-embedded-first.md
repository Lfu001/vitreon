# 6. Process Model: Embedded Library First, Server Second

Date: 2025-01-25
Status: Accepted

## Context

データベースの開発において、「最初からTCPサーバーとして作る（PostgreSQL型）」か「ライブラリとして作る（SQLite型）」かは大きな分岐点である。
Vitreonは学習用プロジェクトであり、複雑なネットワーク処理の実装によって、本来の目的であるストレージエンジンの理解が疎かになることを避けたい。

## Decision

**Embedded Library First** 戦略を採用する。

1. **Phase 1 (Core)**: `vitreon-core` は純粋なRustライブラリとして実装する。ネットワーク機能は持たず、関数呼び出し（API）を通じて動作する。
2. **Phase 2 (Server)**: `vitreon-server` は `core` の薄いラッパーとして実装する。gRPC等の通信層を担当し、受け取ったリクエストを `core` に渡すだけとする。

## Consequences

**Positive:**

* **テスト容易性**: ネットワークを介さずに単体テストや統合テストが書けるため、TDD（テスト駆動開発）が進めやすい。
* **学習曲線**: プロトコルの実装に悩まされず、B+TreeやWALの実装に集中できる。
* **デバッグ**: `println!` やデバッガが直接使える。

**Negative:**

* 複数のクライアントからの同時接続テストを行うには、Phase 2を待つか、マルチスレッドテストを書く必要がある。
