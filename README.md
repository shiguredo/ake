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

ログやイベントなどのデータを [Apache Parquet](https://parquet.apache.org/) のファイルとして [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system) に、Iceberg のメタデータとカタログを [IndexedDB](https://developer.mozilla.org/ja/docs/Web/API/IndexedDB_API) に保存します。Parquet のデータは Iceberg のスナップショットとして管理し、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) から Iceberg テーブルとして読み取れます。

## 特徴

- ブラウザ対応
  - サーバが要らない。データはブラウザの外へ出ない
  - 重い処理をしても画面が固まらない
  - 複数のタブで同じデータを共有できる
  - 落ちても中途半端なファイルを残さない
- リテンション
  - 古いデータを自動で消せる
  - 稼働中に消せるので、止めなくてよい
- コンパクション
  - ファイルが増えても読み取りが遅くならない
  - 削除した行があっても読み続けられる
- 削除
  - データファイルを書き換えずに行を消せる
  - 削除した行は読み取りに出てこない
- Apache Iceberg
  - [Version 3](https://iceberg.apache.org/spec/#version-3-extended-types-and-capabilities): Iceberg 対応ツールでそのまま読める
  - [Semi-structured Types](https://iceberg.apache.org/spec/#semi-structured-types): スキーマを変えずに JSON を保存できる
  - [Row Lineage](https://iceberg.apache.org/spec/#row-lineage): 行を一意に追跡できる。コンパクションでも変わらない
  - [Snapshots](https://iceberg.apache.org/spec/#snapshots): 読み取り中に内容が変わらない
  - [Point in Time Reads (Time Travel)](https://iceberg.apache.org/spec/#point-in-time-reads-time-travel): 過去の状態を読める
  - [Partition Specs](https://iceberg.apache.org/spec/#partition-specs): パーティション単位でリテンションできる
  - [Deletion Vectors](https://iceberg.apache.org/spec/#deletion-vectors): データファイルを書き換えずに消せる
  - [Manifests](https://iceberg.apache.org/spec/#manifests): 不要なファイルを読み飛ばせる
- Apache Parquet
  - 変換せずに DuckDB で読める
  - 小さく圧縮できる
  - 少ないメモリで大量に書ける
- DuckDB / DuckDB-Wasm
  - [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) でそのまま読める
  - ブラウザでもネイティブでも読める
- JSON の取り込み
  - 形を決めずに JSON を保存できる
  - 指定したキーは型付きのカラムになる
- [Sans I/O](https://sans-io.readthedocs.io/index.html)
  - 好きなストレージの上で動かせる
- [`no_std`](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) 対応
  - 小さい環境にも載せられる
- unsafe 0
  - メモリの誤りを心配しなくてよい

## 動作環境

### ブラウザ

- Google Chrome 最新版
- Apple Safari 27 以降

#### 利用機能

- [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system)
- [File System API](https://developer.mozilla.org/ja/docs/Web/API/File_System_API)
- [Storage API](https://developer.mozilla.org/ja/docs/Web/API/Storage_API)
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

テーブルの定義を渡してテーブルを取得します。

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

// 閉じるときにも、まだ公開していないデータが保存される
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

#### リテンション

ログを一定期間だけ保存する設定をリテンションと呼びます。次の例では、全体で 7 日、デバッグ用のテーブルだけ 1 日保存します。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 3_600_000,
    tableMaxAgeMs: { debug_logs: 24 * 3_600_000 },
  },
});
```

期限は書き込みを受け付けたパーティションの終了時刻から数えます。期限を過ぎたパーティションは、ストアを開いたまま削除します。既定ではリテンションは無効で、期間による削除は行いません。

Iceberg のスナップショットの保持数は既定のままで問題ありません。詳しくは [リテンション仕様](docs/RETENTION.md) を参照してください。

#### コンパクション

小さなファイルがたまると、自動で 1 つのファイルにまとめます。明示的にまとめることもできます。

コンパクションは、小さなファイルをまとめて書き直します。置き換えたファイルは、読み取りが終わってから削除します。

```typescript
// まとめられる範囲を 1 つ書き換える。まだまとめられるファイルがあれば、繰り返し呼ぶ
const result = await store.compact();
console.log(result.compacted, result.replaced);
```

## DuckDB-Wasm から読む

保存したデータは、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) の [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) で読めます。Iceberg のメタデータとマニフェストをバッファとして、Parquet のデータファイルをファイルとして DuckDB-Wasm の仮想ファイルシステムに登録し、Iceberg のテーブルとして問い合わせます。

```typescript
import { segmentRelativePathOf } from "@shiguredo/ake/api";
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.snapshot();
try {
  const record = snapshot.records.get("rtc_stats");
  if (record === undefined) {
    throw new Error("catalog record is missing");
  }

  // メタデータとマニフェストはバッファとして、データファイルはファイルとして登録する
  await database.registerFileBuffer(record.metadataPath, new Uint8Array(record.metadataBytes));
  await database.registerFileBuffer(
    record.manifestListPath,
    new Uint8Array(record.manifestListBytes),
  );
  // manifest list が参照する manifest を、すべて登録する
  for (const [path, bytes] of Object.entries(record.manifestBytesByPath ?? {})) {
    await database.registerFileBuffer(path, new Uint8Array(bytes));
  }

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

  // 削除ベクターがある場合は、削除 manifest と Puffin も登録する
  if (record.deleteManifestPath !== undefined) {
    if (record.deleteManifestBytes === undefined) {
      throw new Error("delete manifest is missing");
    }
    await database.registerFileBuffer(
      record.deleteManifestPath,
      new Uint8Array(record.deleteManifestBytes),
    );
  }
  for (const deleteFile of record.deleteFiles ?? []) {
    const file = await snapshot.getDeleteFile(deleteFile);
    await database.registerFileHandle(
      deleteFile.puffinPath,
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

スナップショットは取得した時点の一覧です。コンパクションやリテンションの後は、最新の一覧を取り直してください。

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
