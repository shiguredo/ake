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
  - WebAssembly で動作し、OPFS と IndexedDB だけを使う。データをブラウザの外へ送らない
  - 圧縮と書き込みは SharedWorker で行い、メインスレッドを止めない
  - 複数のタブから同じストアを開ける
  - 公開前に終了しても、次に開いたときに未公開のデータを片付ける
- リテンション
  - パーティションに保持期間を設定できる
  - 期限を過ぎたパーティションを、稼働中に削除する
- コンパクション
  - 小さなファイルが増えたら自動でまとめる
  - 削除した行の位置を、まとめた後の位置へ引き継ぐ
- 削除
  - 条件に一致する行を削除できる。削除した行は読み取りから除外される
- Apache Iceberg
  - [Version 3](https://iceberg.apache.org/spec/#version-3-extended-types-and-capabilities): テーブルの形式として使う
  - [Semi-structured Types](https://iceberg.apache.org/spec/#semi-structured-types): 半構造化データを variant 型で保存できる
  - [Row Lineage](https://iceberg.apache.org/spec/#row-lineage): 行ごとの一意な行 ID と最終更新のシーケンス番号を保持し、コンパクションでも変えない
  - [Snapshots](https://iceberg.apache.org/spec/#snapshots): テーブルのある時点の状態。読み取りはこの単位で固定される
  - [Point in Time Reads (Time Travel)](https://iceberg.apache.org/spec/#point-in-time-reads-time-travel): 時刻またはバージョンを指定して、保持している過去の Snapshot を読める
  - [Partition Specs](https://iceberg.apache.org/spec/#partition-specs): データのフィールドからパーティション値を導く定義
  - [Deletion Vectors](https://iceberg.apache.org/spec/#deletion-vectors): データファイルで削除された行の位置を、ビットマップで記録する
  - [Manifests](https://iceberg.apache.org/spec/#manifests): データファイルを列挙し、カラムの統計をスキャンの計画に使える
- Apache Parquet
  - 追記したデータを Parquet のファイルとして OPFS に保存する
  - Zstandard による圧縮に対応する
  - カラムの統計を書き出すので、クエリエンジンが不要なファイルを読み飛ばせる
  - 書き出した分をメモリに保持せず、少ないメモリで書き込む
- DuckDB / DuckDB-Wasm
  - [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) で読める
- JSON の取り込み
  - JSON のテキストを variant のカラムに保存し、指定したキーを型付きのカラムにも写す
- [Sans I/O](https://sans-io.readthedocs.io/index.html)
  - ファイル操作、時計、タイマーに触れず、実行すべき I/O を値として出力する
- [`no_std`](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) 対応
  - `ake` は `alloc` だけで動く
  - ブラウザ向けバインディングの `ake-wasm` は `std` を利用
- unsafe 0
  - `ake` と `ake-wasm` の両方で `#![forbid(unsafe_code)]` を指定する

## 動作環境

### ブラウザ

- Google Chrome 最新版
- Apple Safari 27 以降

### 利用機能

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
const snapshot = await store.icebergSnapshot();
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
