# Ake

[![npm version](https://badge.fury.io/js/@shiguredo%2Fake.svg)](https://badge.fury.io/js/@shiguredo%2Fake)
[![ake](https://img.shields.io/crates/v/ake.svg)](https://crates.io/crates/ake)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/shiguredo)

> [!WARNING]
> このライブラリは開発中であり、仕様が積極的に変更される場合があります。

## 時雨堂のオープンソースソフトウェアについて

利用前に <https://github.com/shiguredo/oss> をお読みください。

## Ake について

Ake (#CC543A) は、ブラウザで動作する [Apache Iceberg](https://iceberg.apache.org/) 対応のストレージエンジンです。

ログやイベントなどのデータを [Apache Parquet](https://parquet.apache.org/) のファイルとして [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system) に、Iceberg のメタデータとカタログを [IndexedDB](https://developer.mozilla.org/ja/docs/Web/API/IndexedDB_API) に保存します。Parquet のデータは Iceberg のスナップショットとして管理し、DuckDB-Wasm などのクエリエンジンから Iceberg テーブルとして読み取れます。

## 特徴

- Apache Iceberg
  - Iceberg v2 / v3 のメタデータ、manifest、manifest list を IndexedDB に保存する
  - Parquet のデータファイルは OPFS に保存する
  - field ID と identity partition に対応する
  - VARIANT を Iceberg v3 の variant として保存する
  - カタログを可視性の正本とし、未公開のデータを snapshot に出さない
  - スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
- ブラウザ対応
  - WebAssembly で動作し、Parquet のデータを OPFS に、Iceberg のメタデータとカタログを IndexedDB に保存する
  - 圧縮と書き込みは SharedWorker で行い、メインスレッドを止めない
  - 複数のタブから同じストアを開ける
- Apache Parquet
  - Zstandard による圧縮に対応
  - VARIANT 論理型に対応
  - カラムごとの最小値と最大値を書き出す
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- リテンション
  - リテンション用のパーティショニングに Hive 形式を採用
  - 期限切れのデータはパーティションごとにドロップする
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
- 追記専用
  - 行の更新と行単位の削除は行わない
- 不完全なファイルを公開しない
  - 最後まで書き込んで同期した後に、確定済みの名前へ変更する
- 少ないメモリで書き込む
  - 書き出した分はメモリに保持しない
- [Sans I/O](https://sans-io.readthedocs.io/index.html)
  - ファイル操作、時計、タイマーに触れず、実行すべき I/O を値として出力する
- [`no_std`](https://docs.rust-embedded.org/book/intro/no-std.html) 対応
  - `ake` は `alloc` だけで動く
  - ブラウザ向けバインディングの `ake-wasm` は `std` を利用

## 動作環境

### ブラウザ

- Google Chrome 最新版
- Microsoft Edge 最新版
- Mozilla Firefox 最新版
- Apple Safari 27 以降

次の機能を使います。

- [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system)
- [File System API](https://developer.mozilla.org/ja/docs/Web/API/File_System_API)
- [SharedWorker](https://developer.mozilla.org/ja/docs/Web/API/SharedWorker)
- [Web Locks API](https://developer.mozilla.org/ja/docs/Web/API/Web_Locks_API)

### Rust

- Rust 1.95 以降

## 使い方

### ブラウザ

`@shiguredo/ake` を使います。ワーカーの起動、OPFS への Parquet の書き込み、IndexedDB への Iceberg メタデータとカタログの保存は内部で行います。

Iceberg を介さずに OPFS のセグメントを直接扱う低レベル API は `@shiguredo/ake/api` にあります。

#### 行を追加する

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake", catalogName: "ake-catalog" });

// 末尾に ? を付けたカラムは NULL を許容する
const stats = await store.table("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
  packets_received: "int64",
  jitter: "float64?",
});

// INT64 のカラムには bigint を渡す。NULL を許容するカラムは省略できる
stats.append({ timestamp_ms: Date.now(), kind: "audio", packets_received: 1234n, jitter: 0.004 });
stats.append({ timestamp_ms: Date.now(), kind: "video", packets_received: 5678n });

// 追加した行を OPFS の Parquet ファイルとして公開し、Iceberg カタログを更新する
await store.commit();

await store.close();

// 不要になったストアを削除する。開いているストアがあるとリジェクトする
await Store.destroy("ake", "ake-catalog");
```

同じ形の行がたくさんある場合は、カラム単位で値をまとめて追加できます。

```typescript
const samples = await store.table("audio_level", { timestamp_ms: "float64", level: "float32" });
samples.appendBatch({
  timestamp_ms: Float64Array.of(1000, 1020, 1040),
  level: Float32Array.of(0.1, 0.2, 0.3),
});
```

#### JSON を追加する

JSON のテキストを、そのまま 1 行として追加できます。

```typescript
const events = await store.jsonTable("events", {
  // 指定したキーの値は、型付きのカラムにも入る
  columns: {
    time: { key: "time", type: "timestampRfc3339" },
  },
  // JSON の全体が入るカラムの名前
  payload: "payload",
});

events.appendJson('{"time":"2026-12-01T09:00:00Z","message":"hello"}');
```

#### リテンション

Ake は、保持期間が設定されている場合、期限切れのパーティションをドロップします。

次の例では、ストアを開くときにデバッグログの保持期間を 1 日、ほかのテーブルを 7 日にします。

```typescript
import { Store } from "@shiguredo/ake";

const dayMs = 24 * 60 * 60 * 1000;
const store = await Store.open({
  directory: "ake",
  catalogName: "ake-catalog",
  retention: {
    maxAgeMs: 7 * dayMs,
    tableMaxAgeMs: { debug_logs: dayMs },
  },
});
```

保持期間は `partitionMs` 以上で指定し、パーティションの終了時刻から数えます。`partitionMs` はストアを開くときに指定でき、既定値は 1 時間です。パーティションの幅は保存形式に入るため、ストアを作った後に変えることはできません。設定の制約や再起動時の挙動は [リテンション仕様](docs/RETENTION.md) を参照してください。

#### コンパクション

Ake は、デフォルトでは追加したデータをおよそ 5 秒ごとに Parquet ファイルとして確定します。タブを閉じる前に確実に保存したい場合はコミットの完了を待ちます。自動の確定を繰り返すと、小さなファイルがたくさんできます。

コンパクションは、小さなファイルを 1 つのファイルへまとめて書き直します。データは失われず、内容も変わりません。ただし、期限切れのパーティションはリテンションによるドロップの対象です。

- 自動で行う
  - デフォルトでは、まとめられる小さなファイルが 12 個以上になると、1 つにまとめる
  - まもなくドロップされるパーティションはまとめない
- 途中で止まっても安全である
  - まとめたファイルを確定してから、元のファイルを削除する
  - どの時点でタブを閉じても、データは失われず、重複もしない

好きなときにまとめることもできます。

```typescript
// まとめられるファイルがなくなるまで、まとめて書き直す
const result = await store.compact();
console.log(result.compacted, result.replaced);
```

### Rust

`ake` を使います。`ake` は Sans I/O のため、自身では I/O を行いません。エンジンが依頼する I/O を呼び出し側が実行し、その結果をエンジンへ通知します。

## DuckDB-Wasm から読む

保存したファイルは、変換せずに DuckDB-Wasm で読めます。確定済みのファイルを `File` として取得し、DuckDB-Wasm に登録します。

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.snapshot();
const names: string[] = [];
for (const [index, segment] of snapshot.segments.entries()) {
  // File は、ファイル全体をメモリへ読み込まずに登録できる
  const file = await snapshot.getFile(segment);
  const name = `segment-${index}.parquet`;
  await database.registerFileHandle(name, file, DuckDBDataProtocol.BROWSER_FILEREADER, true);
  names.push(`'${name}'`);
}
await snapshot.close();

const connection = await database.connect();
const result = await connection.query(
  `SELECT kind, count(*) AS rows
   FROM read_parquet([${names.join(", ")}])
   GROUP BY kind`,
);
console.log(result.toArray());
await connection.close();
```

スキーマの違うファイルが混ざっている場合は、`read_parquet(..., union_by_name = true)` を指定してください。スキーマはファイルごとに決まります。

スナップショットは取得した時点の一覧です。コンパクションやリテンションのドロップの後は、最新の一覧を取り直してください。

## ake 自身で読む

DuckDB-Wasm を使わず、確定済みの Parquet から必要な列だけを読みたい場合は、`@shiguredo/ake/parquet` を使います。ストアを開かないため、記録中のタブがあっても読めます。

```typescript
import { readParquetColumns, readParquetFooter } from "@shiguredo/ake/parquet";

// 既に取得済みの File または Blob
declare const file: File;

// Footer だけを読む。ファイル全体をメモリに載せない
const footer = await readParquetFooter(file);
console.log(footer.numRows, footer.columns);

// 必要な列だけを読む
const result = await readParquetColumns(file, {
  columns: ["kind", "timestamp_ms"],
});
console.log(result.numRows, result.columns);
```

読めるのは ake が書いた形の Parquet ファイルだけです。任意の Parquet ファイルを読む汎用の Reader ではありません。詳しくは [`docs/API.md`](docs/API.md) を参照してください。

## ドキュメント

- [API リファレンス](docs/API.md)
- [リテンション仕様](docs/RETENTION.md)

## サンプル

<https://shiguredo.github.io/ake/> で、サンプルをブラウザから試せます。

WebRTC の統計情報を Parquet ファイルに溜め、DuckDB-Wasm で集計します。データはブラウザの外へ送りません。

ソースコードは [js/examples/](js/examples) にあります。

## ライセンス

Apache License 2.0

```text
Copyright 2026 Shiguredo Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
