# Ake

[![npm version](https://badge.fury.io/js/@shiguredo%2Fake.svg)](https://badge.fury.io/js/@shiguredo%2Fake)
[![ake](https://img.shields.io/crates/v/ake.svg)](https://crates.io/crates/ake)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/shiguredo)

> [!WARNING]
> このライブラリは開発中であり、仕様が積極的に変更される場合があります。

## About Shiguredo's open source software

We will not respond to PRs or issues that have not been discussed on Discord. Also, Discord is only available in Japanese.

Please read <https://github.com/shiguredo/oss> before use.

## 時雨堂のオープンソースソフトウェアについて

利用前に <https://github.com/shiguredo/oss> をお読みください。

## Ake について

Ake (#CC543A) はブラウザで動作する追記専用のストレージエンジンです。

ログやイベントなどのデータを、[Apache Parquet](https://parquet.apache.org/) のファイルとして、[Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system) へ保存します。

## 特徴

- ブラウザ対応
  - WebAssembly で動作し、Origin Private File System (OPFS) へ保存する
  - 圧縮と書き込みは SharedWorker の中で行い、メインスレッドの処理を妨げない
  - 複数のタブから同じストアを開ける
- Apache Parquet
  - Zstandard による圧縮に対応
  - VARIANT 論理型に対応
  - カラムごとの最小値と最大値を書き出す
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
- 追記専用
  - 行の更新と削除は行わない
- 不完全なファイルを公開しない
  - 最後まで書き込んで同期した後に、確定済みの名前へ変更する
- 少ないメモリで書き込む
  - データを溜まった分から順に書き出し、ファイル全体をメモリに保持しない
- [Sans I/O](https://sans-io.readthedocs.io/index.html)
  - ファイル操作、時計、タイマーに触れず、実行すべき I/O を値として出力する
- [`no_std`](https://docs.rust-embedded.org/book/intro/no-std.html) 対応
  - `ake` は `alloc` だけで動く
  - ブラウザ向けのバインディングの `ake-wasm` は std を使う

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

`@shiguredo/ake` を使います。ワーカーの起動と OPFS への書き込みは、`@shiguredo/ake` が内部で行います。

#### 行を追加する

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });

// 末尾に ? を付けたカラムは NULL を許容する
const stats = store.table("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
  packets_received: "int64",
  jitter: "float64?",
});

// INT64 のカラムには bigint を渡す。NULL を許容するカラムは省略できる
stats.append({ timestamp_ms: Date.now(), kind: "audio", packets_received: 1234n, jitter: 0.004 });
stats.append({ timestamp_ms: Date.now(), kind: "video", packets_received: 5678n });

// 追加した行を、OPFS へ同期した Parquet ファイルとして公開する
await store.commit();

await store.close();
```

高頻度の観測データは、カラム単位の値の並びとしてまとめて追加できます。

```typescript
const samples = store.table("audio_level", { timestamp_ms: "float64", level: "float32" });
samples.appendBatch({
  timestamp_ms: Float64Array.of(1000, 1020, 1040),
  level: Float32Array.of(0.1, 0.2, 0.3),
});
```

#### JSON を追加する

JSON のテキストを、そのまま 1 行として追加できます。

```typescript
const events = store.jsonTable("events", {
  // 指定したキーの値は、型付きのカラムにも入る
  columns: {
    time: { key: "time", type: "timestampRfc3339" },
  },
  // JSON の全体が入るカラムの名前
  payload: "payload",
});

events.appendJson('{"time":"2026-12-01T09:00:00Z","message":"hello"}');
```

#### コンパクション

Ake は、追加したデータを 5 秒ごとに Parquet ファイルとして確定します。タブを閉じても、失われるのは最後の数秒分だけです。その代わりに、小さなファイルがたくさんできます。

コンパクションは、小さなファイルを 1 つのファイルへまとめて書き直します。データは失われず、内容も変わりません。

- 自動で行う
  - 小さなファイルが 12 個たまるたびに、1 つにまとめる
  - 数は `Store.open()` の `compactionMinSegments` で変えられる。0 を指定すると、自動ではまとめない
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
  `SELECT kind, count(*) AS rows FROM read_parquet([${names.join(", ")}]) GROUP BY kind`,
);
console.log(result.toArray());
await connection.close();
```

スキーマの違うファイルが混ざっている場合は、`read_parquet(..., union_by_name = true)` を指定してください。スキーマはファイルごとに決まります。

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
