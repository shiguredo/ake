# Browser Data Lake Ake

[![npm version](https://badge.fury.io/js/@shiguredo%2Fake.svg)](https://badge.fury.io/js/@shiguredo%2Fake)
[![ake](https://img.shields.io/crates/v/ake.svg)](https://crates.io/crates/ake)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/shiguredo)

> [!WARNING]
> このライブラリは開発中であり、仕様が積極的に変更される場合があります。

## 時雨堂のオープンソースソフトウェアについて

利用前に <https://github.com/shiguredo/oss> をお読みください。

## Browser Data Lake Ake について

Browser Data Lake Ake (#CC543A) は、ブラウザで動作する [Apache Iceberg](https://iceberg.apache.org/) 対応のデータレイクです。

ログやイベントなどのデータを [Apache Parquet](https://parquet.apache.org/) のファイルとして [Origin Private File System (OPFS)](https://developer.mozilla.org/ja/docs/Web/API/File_System_API/Origin_private_file_system) に、Iceberg のメタデータとカタログを [IndexedDB](https://developer.mozilla.org/ja/docs/Web/API/IndexedDB_API) に保存します。Parquet のデータは Iceberg のスナップショットとして管理し、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) の [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) を利用して、Iceberg テーブルとして読み取れます。

## 特徴

- ブラウザ対応
  - サーバが要らない。リモートへ送らない限り、データはブラウザの外へ出ない
  - 重い処理をしても画面が固まらない
  - 複数のタブで同じデータを共有できる
  - 落ちても中途半端なファイルを残さない
- リテンション
  - ストア全体とテーブルごとにデータの保持期間を指定できる
  - ストアを止めずに古いデータを削除し、空き容量を増やせる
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
  - [Partition Specs](https://iceberg.apache.org/spec/#partition-specs): パーティション単位で古いデータを削除できる
  - [Deletion Vectors](https://iceberg.apache.org/spec/#deletion-vectors): データファイルを書き換えずに消せる
  - [Manifests](https://iceberg.apache.org/spec/#manifests): 不要なファイルを読み飛ばせる
- Apache Parquet
  - Zstandard で圧縮できる
  - 少ないメモリで大量に書ける
  - 暗号化に対応する
- DuckDB-Wasm
  - Iceberg 拡張でそのまま読める
- JSON の取り込み
  - 形を決めずに JSON を保存できる
  - 指定したキーは型付きのカラムになる
- リモートへの送信
  - Iceberg REST Catalog API を使って、ブラウザに保存した Iceberg テーブルをリモートの Iceberg テーブルへ送信できる
  - 送信先に Amazon S3 Tables や Apache Polaris を使える
  - 初回はすべての行を、2 回目からは前回の送信以降に追加した行だけを送信する
  - ほかのクライアントが追加した行も残る
- SQL
  - DuckDB-Wasm 互換 SQL のほんの一部を `Store.query()` で実行できる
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

- Rust 1.101 以降

## 使い方

ブラウザ向けのパッケージをインストールします。

```bash
npm install @shiguredo/ake
```

### 行を追加する

ストアを開くときに必要なのは、保存先のディレクトリ名だけです。追加した行は、およそ 5 秒ごとに自動で保存されます。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });

// 末尾に ? を付けたカラムは NULL を許容する
const stats = await store.openTable("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
  packets_received: "int64",
  jitter: "float64?",
});

// INT64 のカラムには bigint を渡す。NULL を許容するカラムは省略できる
stats.append({ timestamp_ms: Date.now(), kind: "audio", packets_received: 1234n, jitter: 0.004 });
stats.append({ timestamp_ms: Date.now(), kind: "video", packets_received: 5678n });

// ストアを閉じるときに、未保存の行も保存する
await store.close();
```

ストアを閉じてもデータは残ります。同じディレクトリを開くと、前回の続きから書き込めます。

### 複数の行をまとめて追加する

同じ形の行がたくさんある場合は、カラム単位で値をまとめて追加できます。以降の追記例では、ストアを開いた状態で操作します。

```typescript
const samples = await store.openTable("audio_level", { timestamp_ms: "float64", level: "float32" });
samples.appendBatch({
  timestamp_ms: Float64Array.of(1000, 1020, 1040),
  level: Float32Array.of(0.1, 0.2, 0.3),
});
```

### JSON を追加する

JSON のテキストを、そのまま 1 行として追加できます。

```typescript
const events = await store.openJsonTable("events", {
  // 指定したキーの値は、型付きのカラムにも入る
  columns: {
    time: { key: "time", type: "timestampRfc3339" },
  },
  // JSON の全体が入るカラムの名前
  payload: "payload",
});

events.appendJson('{"time":"2026-12-01T09:00:00Z","message":"hello"}');
```

### リテンション

データの保持期間は既定で 30 日です。期限を過ぎたデータは自動で削除します。

次の例では、デバッグ用のログを 1 日、ほかのデータを 7 日保持します。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  retention: { maxAgeMs: 7 * 24 * 3_600_000 },
});

await store.openTable(
  "debug_logs",
  { message: "string" },
  { retention: { maxAgeMs: 24 * 3_600_000 } },
);
```

テーブルごとの保持期間はカタログに保存されます。ストア全体の保持期間は保存されないため、次回も 7 日にするには再指定が必要です。

保持期間は、書き込みを受け付けた区間 (パーティション) の終わりから数えます。既定では 1 時間ごとに区切るため、10:15 と 10:55 の書き込みはどちらも 11:00 から数えます。

保持するデータの合計サイズの上限も指定できます。上限を超えると、古い完了済みの時間ウィンドウから順に削除します。省略した場合は容量による削除をしません。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  retention: { maxBytes: 5 * 1024 ** 3 },
});
```

容量の上限はストア全体だけで指定し、テーブルごとには指定できません。容量の上限はカタログに保存されないため、開くたびに指定します。

詳しくは [リテンション仕様](docs/RETENTION.md) を参照してください。

### コンパクション

既定では、同じパーティションに小さなファイルが 12 個以上あると、自動で 1 つにまとめます。ファイルの目標サイズは 64 MiB です。

次の例では、自動でまとめるファイル数の下限を 8 個、目標サイズを 32 MiB に変更します。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  compaction: { minFileCount: 8, targetFileSizeBytes: 32 * 1024 * 1024 },
});
```

自動コンパクションだけを止めることもできます。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  compaction: { automatic: false },
});
```

手動では 2 個からまとめられます。対象のテーブルを開き、読み取り中のスナップショットを閉じてから、追加した行を保存します。

```typescript
await store.commit();
await store.compact();
```

目標サイズだけを変更する例は [API リファレンス](docs/API.md#コンパクション) を参照してください。

### 暗号化

ストアを開くときに 32 バイトの鍵を指定すると、Parquet のファイルを暗号化して保存します。

```typescript
import { Store } from "@shiguredo/ake";

// key は安全な乱数で作った 32 バイトの Uint8Array で、アプリケーションが保管する
const store = await Store.open({ directory: "ake", encryption: key });
```

Browser Data Lake Ake は鍵を保存しないため、次に開くときも同じ鍵を指定します。鍵を失うと、データを復号できなくなります。

詳しくは [API リファレンス](docs/API.md#parquet-の暗号化) を参照してください。

### リモートへの送信

ブラウザに保存した Iceberg テーブルを、Iceberg REST Catalog API に対応したサービスへ送信できます。送信先の Iceberg テーブルにはデータを追記し、初回はすべての行を、2 回目からは前回の送信以降に追加した行だけを送信します。

次の例では、作成したテーブルに追加した行を保存してから、[Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-tables.html) に送信します。送信先にテーブルがなければ同じ名前で作成し、名前空間が無ければ作成します。

```typescript
import { sigV4Auth } from "@shiguredo/ake";

const region = "ap-northeast-1";

await store.commit();

// tableBucketArn はテーブルバケットの ARN、credentials は AWS の一時認証情報
await store.push({
  table: "rtc_stats",
  // 名前空間が無ければ owner: "ake" で作成される
  namespace: ["webrtc"],
  remoteTable: "rtc_stats",
  catalog: {
    uri: `https://s3tables.${region}.amazonaws.com/iceberg`,
    warehouse: tableBucketArn,
    auth: sigV4Auth({ region, service: "s3tables", credentials }),
  },
  storage: {
    endpoint: `https://s3.${region}.amazonaws.com`,
    region,
    addressing: "virtual",
    credentials,
  },
});
```

[Apache Polaris](https://polaris.apache.org/) を使う場合は、カタログ名を指定します。データの保存先には S3 または S3 API 互換オブジェクトストレージを使えます。

```typescript
import { bearerAuth } from "@shiguredo/ake";

await store.commit();

// token は Apache Polaris のアクセストークン
// credentials は S3 または S3 API 互換オブジェクトストレージの認証情報
await store.push({
  table: "rtc_stats",
  namespace: ["webrtc"],
  remoteTable: "rtc_stats",
  catalog: {
    uri: "https://polaris.example.com/api/catalog",
    // Polaris のカタログ名
    warehouse: "ake",
    auth: bearerAuth(token),
  },
  storage: { endpoint: "https://s3.example.com", region: "us-east-1", credentials },
});
```

暗号化したストアからは送信できません。前回の送信後にコンパクションなどで送信済みのファイルが置き換わった場合や、送信先のテーブルを作り直した場合、次の送信は失敗します。その場合は、送信先の状態をリセットしてから送信し直します。次回は全ファイルを送信するため、リモートに行が残っていれば重複し得ます。

```typescript
// 送信先の状態をリセットする
await store.resetPushState({
  table: "rtc_stats",
  namespace: ["webrtc"],
  remoteTable: "rtc_stats",
  catalog: {
    uri: `https://s3tables.${region}.amazonaws.com/iceberg`,
    warehouse: tableBucketArn,
  },
  storage: {
    endpoint: `https://s3.${region}.amazonaws.com`,
    region,
  },
});
```

詳しくは [API リファレンス](docs/API.md#リモートへの送信) を参照してください。

## DuckDB-Wasm の Iceberg 拡張を利用する

保存したデータは、[DuckDB-Wasm](https://duckdb.org/docs/stable/clients/wasm/overview) の [Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview) で読めます。

以下は暗号化していないストアの例です。暗号化した Parquet をそのまま渡す場合は、[DuckDB への鍵の登録](docs/API.md#暗号化した-parquet-を-duckdb-で読む) も必要です。

<details>
<summary>音声と映像に分けて行数を集計する例</summary>

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// 初期化済みの DuckDB-Wasm に、読み取るファイルを登録する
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
      .map((segment) => [segment.path, segment]),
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

  // version-hint.text は、指す先の metadata を登録した後に最後に登録する
  await database.registerFileBuffer(
    record.versionHintPath,
    new TextEncoder().encode(record.versionHint),
  );

  const connection = await database.connect();
  await connection.query("LOAD iceberg");
  const result = await connection.query(
    `SELECT kind, count(*) AS rows
     FROM iceberg_scan('${record.tablePath}')
     GROUP BY kind`,
  );
  console.log(result.toArray());
  await connection.close();
} finally {
  await snapshot.close();
}
```

</details>

## サンプル

[ブラウザでサンプルを試す](https://shiguredo.github.io/ake/) / [動かし方とソースコード](js/examples)

WebRTC の統計情報を Browser Data Lake Ake で保存し、集計します。データはブラウザの外へ送りません。

[ブラウザで DuckDB-Wasm のサンプルを試す](https://shiguredo.github.io/ake/duckdb-wasm/) / [動かし方とソースコード](js/examples/README.md#duckdb-wasm-で集計するサンプル)

DuckDB-Wasm のサンプルでは、WebRTC の統計情報を JSON テーブルとして Ake に保存し、DuckDB-Wasm で集計します。

[ブラウザで暗号化のサンプルを試す](https://shiguredo.github.io/ake/encryption/) / [動かし方とソースコード](js/examples/README.md#ake-で暗号化のサンプル)

暗号化のサンプルでは、パスキーの鍵を使って WebRTC の統計情報を暗号化したストアへ追記し続け、Browser Data Lake Ake と DuckDB-Wasm の集計結果を比べられます。予備のパスキーを登録して、元のパスキーを失った場合の復旧も試せます。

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
