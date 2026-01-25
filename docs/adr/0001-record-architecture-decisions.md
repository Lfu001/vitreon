# 1. Record architecture decisions

Date: 2025-01-25
Status: Accepted

## Context

Vitreonの開発において、設計思想（Philosophy）や技術選定の理由を忘れてしまい、後から「なぜこう実装したのか」が不明確になることを防ぐ必要がある。特に学習用プロジェクトであるため、思考プロセス自体が重要な成果物である。

## Decision

**Architecture Decision Records (ADR)** を採用し、`docs/adr` ディレクトリで変更不可能なテキストファイルとして管理する。

## Consequences

**Positive:**

* 設計の意図が明確に残る。
* プロジェクトの歴史を振り返ることができる。

**Negative:**

* ドキュメントを書く手間が少し増える。
