# 5. Blob Storage using Content Addressable Storage (CAS)

Date: 2025-01-25
Status: Accepted

## Context

長いテキストや画像データ（BLOB）をメインのテーブルページ（4KB）に格納すると、ページ分割が頻発し、キャッシュ効率が悪化する。
また、Vitreonは学習用DBとして、Xet (Hugging Face) のようなモダンなデータ管理手法も取り入れたい。

## Decision

一定サイズ（例: 2KB）を超えるデータはメインテーブルに保存せず、**CAS (Content Addressable Storage)** として分離する。
これは Git LFS や Xet のアーキテクチャに倣ったものである。

* **メインテーブル**: データのハッシュ値（SHA-256等）のみを保存する。
* **Blobストア**: ハッシュ値をファイル名として、`blobs/` ディレクトリに実体を保存する。

## Consequences

**Positive:**

* **重複排除 (Deduplication)**: 同じ内容の長文データは、ハッシュ値が同じになるため物理的に1つしか保存されない。ディスク効率が良い。
* **メインテーブルの高速化**: 固定長ページ内が軽量な数値/短い文字列だけになるため、スキャン速度が向上する。

**Negative:**

* **参照整合性**: メインテーブルから参照されているBlobを誤って削除しないためのガベージコレクション（GC）の仕組みが必要になる。
