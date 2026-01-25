# Directory Layout Specification

Vitreonは、Pythonの `venv` や `uvx` の思想を取り入れ、プロジェクトローカルな「ワークスペース」と、ユーザーグローバルな「データディレクトリ」を階層的に扱います。

## Workspace Structure (`.vitreon/`)

プロジェクトルート直下に配置される隠しディレクトリです。

```text
.vitreon/
├── global.lock            # データベース全体への排他制御用ロックファイル
├── metadata.toml          # DB全体のバージョン情報や設定
│
├── tables/                # テーブルごとのデータ格納領域
│   ├── users/             # テーブル名 = ディレクトリ名
│   │   ├── data.bin       # メインデータファイル (Hybrid Format)
│   │   └── data.wal       # Write-Ahead Log (追記専用)
│   │
│   └── posts/
│       ├── ...
│
└── blobs/                 # CAS Blob Store (巨大データ置き場)
    ├── a1/                # ハッシュ値の先頭2文字でシャーディング
    │   └── b2c3d4...      # 実体ファイル (SHA-256 Hash)
    └── ff/
        └── ...
```

## Discovery Logic

Vitreonエンジン起動時、以下の順序でデータベースディレクトリを解決します。

1. **Environment Variable**: `VITREON_DB_PATH` が設定されていれば最優先。
2. **Local Workspace**: カレントディレクトリから親ディレクトリへ遡り、`.vitreon/` を探す。
3. **Global User Data**: (オプション) OS標準のデータディレクトリ（XDG_DATA_HOME等）を使用。
