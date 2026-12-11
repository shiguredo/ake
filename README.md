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

ログやイベントなどのデータを [Apache Parquet](https://parquet.apache.org/) のファイルとして [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system) に、Iceberg のメタデータとカタログを [IndexedDB](https://developer.mozilla.org/ja/docs/Web/API/IndexedDB_API) に保存します。Parquet のデータは Iceberg のスナップショットとして管理し、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) などのクエリエンジンから Iceberg テーブルとして読み取れます。

## 特徴

- Apache Iceberg
  - Iceberg v3 のテーブルとして保存する (v2 以前には対応しない)
  - field ID と identity partition に対応する
  - VARIANT を Iceberg v3 の variant として保存する
  - 述語に一致する行を、Iceberg v3 の Puffin 削除ベクターで削除する
  - 一定間隔で自動的にスナップショットを公開する
  - カタログを可視性の正本とし、未公開のデータをスナップショットに出さない
  - スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
  - パーティションに保持期間を設定できる。期限を過ぎたログと、参照されなくなった Parquet と Puffin を稼働中に回収する
  - パーティションは [Apache Hive 形式](https://hive.apache.org/) のパスに置く
  - manifest にカラムの統計を書き、読み取り側の列の絞り込みに使える
  - Avro の manifest と metadata.json の組み立ては、ブラウザ非依存の Rust (Wasm) で行う
- ブラウザ対応
  - WebAssembly で動作する
  - 圧縮と書き込みは SharedWorker で行い、メインスレッドを止めない
  - 複数のタブから同じストアを開ける
  - 公開前に終了しても、次に開いたときに未公開のデータを片付ける
- Apache Parquet
  - Zstandard による圧縮に対応
  - VARIANT 論理型に対応
  - カラムごとの最小値と最大値を書き出す
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
  - 削除ベクターがあるテーブルでも、削除位置を出力へ引き継いでまとめる
  - カタログを新しいスナップショットへ切り替えた後に、古いファイルを GC する
  - テーブルのファイル数が増えると自動で行う
- 削除
  - 行の更新は行わない。行の削除は述語で指定する
  - 削除した行は、読み取りと DuckDB-Wasm の Iceberg 拡張で除外される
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
- Apple Safari 27 以降

次の機能を使います。

- [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system)
- [File System API](https://developer.mozilla.org/ja/docs/Web/API/File_System_API)
- [IndexedDB](https://developer.mozilla.org/ja/docs/Web/API/IndexedDB_API)
- [SharedWorker](https://developer.mozilla.org/ja/docs/Web/API/SharedWorker)
- [Web Locks API](https://developer.mozilla.org/ja/docs/Web/API/Web_Locks_API)

### Rust

- Rust 1.95 以降

## 使い方

### ブラウザ

`@shiguredo/ake` を使います。ワーカーの起動と保存は内部で行います。追記したデータは一定間隔で自動的に Iceberg のスナップショットとして保存されます。

```bash
npm install @shiguredo/ake
```

#### 行を追加する

テーブルの定義を渡してテーブルを取得します。追加した行は、一定間隔で自動的に Iceberg のスナップショットとして保存されます。

```typescript
import { Store } from "@shiguredo/ake";

// ストアを開く。ディレクトリは OPFS の直下に作られる
const store = await Store.open({ directory: "ake" });

// テーブルを取得する。初めての名前なら作られる。
// 末尾に ? を付けたカラムは NULL を許容する
const stats = await store.table("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
  packets_received: "int64",
  jitter: "float64?",
});

// 行を追加する。INT64 のカラムには bigint を渡し、
// NULL を許容するカラムは省略できる
stats.append({ timestamp_ms: Date.now(), kind: "audio", packets_received: 1234n, jitter: 0.004 });
stats.append({ timestamp_ms: Date.now(), kind: "video", packets_received: 5678n });

// 追記したデータは一定間隔で自動的に Iceberg へ保存される。
// 閉じるときにも残りが保存される
await store.close();

// 不要になったストアを削除する。開いているストアがあるとリジェクトする
await Store.destroy("ake");
```

同じ形の行がたくさんある場合は、カラム単位で値をまとめて追加できます。

```typescript
// カラム単位の値の並びとして、複数の行をまとめて追加する
const samples = await store.table("audio_level", { timestamp_ms: "float64", level: "float32" });
samples.appendBatch({
  timestamp_ms: Float64Array.of(1000, 1020, 1040),
  level: Float32Array.of(0.1, 0.2, 0.3),
});
```

#### JSON を追加する

JSON のテキストを、そのまま 1 行として追加できます。

```typescript
// JSON のテキストを行として取り込むテーブルを取得する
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

#### データの保持期間とスナップショット

ログを一定期間だけ保存するには、`Store.open()` に `retention` を渡します。以下では全体で 7 日、`debug_logs` だけ 1 日保存します。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 3_600_000,
    tableMaxAgeMs: { debug_logs: 24 * 3_600_000 },
  },
  // Iceberg の版の保持数。既定は 2 で、通常は変更しない
  icebergSnapshotRetentionCount: 2,
});
```

期限は書き込みを受け付けたパーティションの終了時刻から数えます。期限を過ぎると、そのパーティションと、それを参照する過去のスナップショットをカタログから外します。読み取りを妨げないことを確認してから、ストアを開いたまま OPFS の Parquet ファイルを削除します。

既定ではログを期間で削除しません。`icebergSnapshotRetentionCount` だけを指定した場合は古い版の数を制限し、最新の版に含まれる行は削除しません。詳しくは [リテンション仕様](docs/RETENTION.md) を参照してください。

#### コンパクション

小さなファイルがたまると、自動で 1 つのファイルにまとめます。明示的にまとめることもできます。

コンパクションは、書き直したファイルを新しい Iceberg スナップショットとして公開します。元のファイルは過去の版から参照されなくなるまで残し、その後、リテンションと同じ方法で OPFS から回収します。

```typescript
// まとめられる範囲を 1 つ書き換える。まだまとめられるファイルがあれば、繰り返し呼ぶ
const result = await store.compact();
console.log(result.compacted, result.replaced);
```

## DuckDB-Wasm から読む

保存したデータは、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) の [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) で読めます。Iceberg のメタデータと manifest をバッファとして、Parquet のデータファイルをファイルとして DuckDB-Wasm の仮想ファイルシステムに登録し、Iceberg のテーブルとして問い合わせます。

```typescript
import { segmentRelativePathOf } from "@shiguredo/ake/api";
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.icebergSnapshot();
try {
  const record = snapshot.records.get("rtc_stats");
  if (record === undefined) {
    throw new Error("catalog record is missing");
  }

  // メタデータと manifest はバッファとして、データファイルはファイルとして登録する
  await database.registerFileBuffer(record.metadataPath, new Uint8Array(record.metadataBytes));
  await database.registerFileBuffer(
    record.manifestListPath,
    new Uint8Array(record.manifestListBytes),
  );
  await database.registerFileBuffer(record.manifestPath, new Uint8Array(record.manifestBytes));

  // カタログのデータファイルとセグメントは、相対パスで対応付ける。並び順は保証されない
  const segments = new Map(
    snapshot.segments
      .filter((segment) => segment.table === "rtc_stats")
      .map((segment) => [segmentRelativePathOf(segment), segment]),
  );
  for (const dataFile of record.dataFiles) {
    const segment = segments.get(dataFile.relativePath);
    if (segment === undefined) {
      throw new Error(`data file is missing: path=${dataFile.relativePath}`);
    }
    const file = await snapshot.getFile(segment);
    await database.registerFileHandle(
      dataFile.path,
      file,
      DuckDBDataProtocol.BROWSER_FILEREADER,
      true,
    );
  }

  const connection = await database.connect();
  await connection.query("LOAD iceberg");
  const result = await connection.query(
    `SELECT kind, count(*) AS rows
     FROM iceberg_scan('${record.tablePath}', version = '${record.version}')
     GROUP BY kind`,
  );
  console.log(result.toArray());
  await connection.close();
} finally {
  await snapshot.close();
}
```

Iceberg のメタデータにはテーブルのスキーマが含まれるため、データファイルごとのスキーマの違いは意識しません。

スナップショットは取得した時点の一覧です。コンパクションやスナップショットの期限切れの後は、最新の一覧を取り直してください。

## サンプル

<https://shiguredo.github.io/ake/> で、サンプルをブラウザから試せます。

WebRTC の統計情報を Iceberg テーブルに溜め、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) で集計します。データはブラウザの外へ送りません。

ソースコードは [js/examples/](js/examples) にあります。

## ドキュメント

- [API](docs/API.md)
- [Iceberg 実装方針](docs/iceberg/README.md)
- [リテンション](docs/RETENTION.md)
- [ベンチマーク](docs/BENCHMARK.md)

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
