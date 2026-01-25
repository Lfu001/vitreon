# gRPC Protocol Specification

Phase 2で実装される `vitreon-server` と `vitreon-client` 間の通信プロトコル定義です。
Google Protocol Buffers (proto3) を使用します。

## Service Definition

```protobuf
syntax = "proto3";
package vitreon.v1;

service DatabaseService {
  // QueryPipelineDescriptor を送信し、結果ストリームを受け取る
  rpc Execute (ExecuteRequest) returns (stream ExecuteResponse);
  
  // スキーマ情報の取得など
  rpc GetSchema (GetSchemaRequest) returns (GetSchemaResponse);
}
```

## Message Definitions

SQL文字列を送るのではなく、シリアライズされた `QueryPipelineDescriptor` をバイナリとして送信します。これにより、プロトコル定義を頻繁に変更することなく、Rust側の構造体変更に追従できます。

```protobuf
message ExecuteRequest {
  // bincode または json でシリアライズされた Descriptor
  // Rust側の `vitreon_proto::QueryPipelineDescriptor` と対応
  bytes descriptor_payload = 1; 
  
  // シリアライズ形式 ("bincode", "json")
  string encoding = 2; 
}

message ExecuteResponse {
  // 1行分のデータを表す
  oneof result {
    RowData row = 1;
    Error error = 2;
    ExecutionStats stats = 3;
  }
}

message RowData {
  // カラムごとの値をシリアライズして格納
  repeated bytes values = 1;
}

message Error {
  int32 code = 1;
  string message = 2;
}

message ExecutionStats {
  uint64 scanned_pages = 1;
  uint64 duration_micros = 2;
}
```
