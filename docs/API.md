# Ake の API リファレンス

Ake は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析するためのストアである。公開 API は 2 つのエントリポイントに分かれる。

- 高レベル `@shiguredo/ake`: 通常の利用者向け。テーブルの書き込みとスナップショットの読み取りに、内部のパスは必要ない
- 低レベル `@shiguredo/ake/api`: パーティションの幅、起動時の時計、I/O、コンパクションを細かく制御したい利用者向け。Wasm の読み込みと、ストアを開かない Parquet の読み取りもここに含む

## 高レベル `@shiguredo/ake`

高レベルの `Store` は `IcebergStore` である。追加した行は一定間隔で自動的に Iceberg のスナップショットとして公開される。カタログとデータファイルの管理は `Store` が行うため、通常の利用者は内部のパスを意識する必要はない。

```typescript
import { Store, isStoreRetentionConflictError } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  // 省略すると "ake-ake" になる
  // catalogName: "ake-ake",
  // 既定は 5000 ms。0 以下で無効
  // autoCommitIntervalMs: 5000,
  // 既定は 12。0 以下で無効
  // autoCompactMinSegments: 12,
  // 既定は 2
  // snapshotRetentionCount: 2,
  retention: { maxAgeMs: 7 * 24 * 3_600_000 },
});

const stats = await store.table("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
});

stats.append({ timestamp_ms: Date.now(), kind: "audio" });
// 明示的に公開する場合だけ commit する。通常は自動で公開される
await store.commit();

const snapshot = await store.snapshot();
const record = snapshot.records.get("rtc_stats");
console.log(record?.version, record?.dataFiles.length);
await snapshot.close();

store.onRetentionDrop = (drop) => {
  console.log(drop.table, drop.segments, drop.bytes);
};

// 2 つ目のタブで、既に開いているストアと違う保持期間を指定した場合
try {
  await Store.open({
    directory: "ake",
    retention: { maxAgeMs: 24 * 3_600_000 },
  });
} catch (error) {
  if (isStoreRetentionConflictError(error)) {
    console.log("既に開いているストアと保持期間が違う");
  }
}
```

### `Store.open(options)`

ストアを開く。同じディレクトリを複数のタブから開くと、すべてのタブが 1 つのエンジンを共有する。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `directory` | `string` | OPFS の直下に作るディレクトリの名前 |
| `catalogName` | `string` | IndexedDB のカタログ名。省略すると `ake-<directory>` になる |
| `autoCommitIntervalMs` | `number` | 自動コミットの間隔 (ミリ秒)。0 以下で無効。既定は 5000 |
| `autoCompactMinSegments` | `number` | 自動コンパクションを始めるセグメント数の下限。0 以下で無効。既定は 12 |
| `snapshotRetentionCount` | `number` | 保持する Iceberg のスナップショット数。正の安全な整数。既定は 2。期限切れのスナップショットが参照していたファイルは、ストアを閉じたときの GC で削除する |
| `partitionMs` | `number` | パーティションの幅 (ミリ秒)。正の安全な整数。既定は `3_600_000` (1 時間)。既存のストアと違う幅では開けない。同じストアを開くタブは、すべて同じ値を指定する |
| `retention` | `false \| RetentionOptions` | ストア全体とテーブルごとの保持期間。省略した場合は、最初に開くタブではドロップしない |

`RetentionOptions` は次のものを持つ。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `maxAgeMs` | `number` | テーブルごとに指定しなかったときの保持期間。単位はミリ秒。`partitionMs` 以上の安全な整数を指定する。デフォルトでは未設定 |
| `tableMaxAgeMs` | `Readonly<Record<string, number>>` | テーブル名ごとの保持期間。単位はミリ秒。`partitionMs` 以上の安全な整数で、`maxAgeMs` がある場合はその値以下 |

`Store.open` の引数は `IcebergStoreOptions` である。

パーティションの幅は、ストアを開くときに確定する。幅は保存形式 (Hive のパス) に入るため、開いた後に変えることはできず、既存のストアと違う幅ではリジェクトする。保持期間も、ストアを開くときに確定する。開いた後に変えることはできない。設定は保存しないため、次に開くときに指定し直す。テーブルを作るときに保持期間を指定することはできない。

Iceberg のストアで `retention` を使うと、期限切れのパーティションのファイルは削除される。そのファイルを参照する過去のスナップショットは読めなくなるため、タイムトラベルと併用する場合は注意する。カタログの参照を考慮したリテンションは未対応である。

同じストアを開いているタブがある場合、エンジンの設定は最初に開いたタブのものを使う。`partitionMs` は、すべてのタブで同じ値を指定する。2 つ目のタブが `retention` を省略すると、既存の設定を引き継ぐ。`false` を指定すると、リテンションなしを明示したものとして扱う。空のオブジェクトも `false` と同じである。明示した設定が既存の設定と違う場合はリジェクトし、そのことは `isStoreRetentionConflictError` で判別できる。

アプリの更新後、別の版のワーカーがストアを開いている間は、新しい版から同じストアを開けない。古いタブをすべて閉じるか更新し、排他が解放されてから開き直す。

### `Store`

戻り値の `Store` は次のものを持つ。

| API | 内容 |
| --- | --- |
| `table(name, schema)` | テーブルを取得して登録する。登録が成功してから解決する。同じエンジンで登録済みの名前は、カラムの順序と種別を含めて定義が一致するときだけ取得できる。カタログに保存しているスキーマと違う場合は `SchemaMismatchError` でリジェクトする |
| `jsonTable(name, schema)` | JSON のテキストを行として取り込むテーブルを取得して登録する。登録が成功してから解決する。カタログに保存しているスキーマと違う場合は `SchemaMismatchError` でリジェクトする |
| `onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `onCommitError` | 自動コミットに失敗したときに呼ばれる関数を設定する。失敗したデータは次回の自動コミットで再試行する |
| `onStorageError` | ストレージの I/O に失敗したときに呼ばれる関数を設定する。`name`、`message`、`path` を受け取る。容量不足は `name` が `QuotaExceededError` になる |
| `onRetentionDrop` | 期限切れのパーティションをドロップしたときに呼ばれる関数を設定する。`table`、`segments`、`bytes`、`droppedBeforeMs` を受け取る |
| `onRetentionDropFailed` | ドロップに失敗したときに呼ばれる関数を設定する。受け取る内容は `onRetentionDrop` と同じで、ドロップは次のティック以降に再試行する |
| `startupExpiryCandidates` | 起動時に期限切れに見えたデータの概要。`partitions`、`segments`、`bytes` を持つ。同じエンジンを共有するタブには同じ値を返し、ドロップ後も変化しない |
| `retention` | エンジンが実際に使っている保持期間。指定していない場合は `undefined`。2 つ目のタブが省略した場合は、最初に開いたタブの値になる |
| `droppedRows` | 保存できずに捨てた行の数 |
| `commit()` | 変更のあったテーブルを Iceberg のカタログへ公開する。通常は自動で公開されるため、明示的に公開する場合だけ呼ぶ。このストアの `snapshot()` を開いたまま呼ぶと、待たずに `SnapshotOpenError` でリジェクトする。公開に失敗したデータは同じセッションの次のコミットで再試行されるが、ストアを閉じたときや再起動したときの GC で削除されることがある |
| `compact()` | カタログを切り替えながら、登録しているテーブルの小さなセグメントをまとめる。1 回の呼び出しでまとめられる範囲を 1 つ書き換えるため、まとめられるファイルが残っていれば繰り返し呼ぶ。未公開のセグメントがあると `UnpublishedSegmentsError`、`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする。通常は自動で行われるため、明示的に行う場合だけ呼ぶ |
| `tables()` | カタログに登録されているテーブルの名前を返す |
| `versions(table)` | カタログに保持している、指定したテーブルのバージョンを古い順に返す |
| `snapshot(version?)` | 現在のカタログが参照するセグメントとカタログレコードを返す。バージョンを指定すると、保持しているその時点のスナップショットを返す。詳細は「スナップショット」を参照 |
| `close()` | ストアを閉じる。残っているデータを Iceberg として公開してから閉じる。最後の公開に失敗した場合は、未公開のデータを消さないよう GC を行わない。最後のタブは排他の解放を待つ |
| `Store.destroy(directory, catalogName?)` | OPFS のディレクトリと IndexedDB のカタログを削除する静的メソッド。開いているストアがあるとリジェクトする |
| `Store.storageStatus()` | ストレージの利用状況を返す静的メソッド |
| `isStoreRetentionConflictError(error)` | エラーが、既に開いているストアとの保持期間の不一致を表すかどうかを返す |

`table` と `jsonTable` は非同期である。テーブルの作成に失敗した場合は、返された Promise がリジェクトする。

スキーマは Iceberg のメタデータとして保存する。同じテーブルを開くときは、`table()` または `jsonTable()` で登録する。スナップショットの `records` は、登録したテーブルだけを含む。

`onRetentionDrop` が受け取る `droppedBeforeMs` は、ドロップしたパーティションの終了時刻である。保持期間の境界ではない。

### 自動コミットと自動コンパクション

`autoCommitIntervalMs` の間隔で、追加した行を Iceberg のスナップショットとして自動的に公開する。0 以下を指定すると自動コミットは無効になり、`commit()` を呼んだときだけ公開する。

`autoCompactMinSegments` 以上のセグメントがあるテーブルは、自動コミットの後にコンパクションする。0 以下を指定すると自動コンパクションは無効になり、`compact()` を呼んだときだけコンパクションする。

自動コミットに失敗しても、次の周期で再試行する。失敗は `onCommitError` に渡す。このストアの `snapshot()` を開いている間は、カタログの更新が終わるまで待たずに次の周期へ回す。

`close()` は、残っているデータを公開してから閉じる。

### カタログ

カタログは IndexedDB に保存する。カタログ名は `catalogName` で指定し、省略すると `ake-<directory>` になる。同じディレクトリでもカタログ名が違えば、別のカタログとして扱う。

`snapshot().records` は、テーブル名ごとの現在の `CatalogRecord` を返す。`version`、`metadataPath`、`manifestListPath`、`manifestPath`、`metadataBytes`、`manifestListBytes`、`manifestBytes`、`dataFiles` を持つ。`dataFiles` の各要素は、`path`、`relativePath`、`sizeInBytes`、`recordCount`、`addedSnapshotId`、`dataSequenceNumber` を持つ。`addedSnapshotId` と `dataSequenceNumber` は、そのファイルが追加されたスナップショットの ID と sequence number であり、古い記録にはない場合がある。

各スナップショットの manifest には、そのスナップショットで追加されたファイルを `ADDED`、以前からあるファイルを `EXISTING` として、ファイルが追加されたときのスナップショット ID と sequence number を書く。

古いカタログのバージョンは、`snapshotRetentionCount` の数だけ保持する。期限切れのバージョンだけが参照するデータファイルは、ストアを閉じたときの GC で削除する。保持しているバージョンは `versions(table)` で取得でき、その時点のスナップショットは `snapshot(version)` で読める。

### スナップショット

`snapshot(version?)` は、取得した時点の Iceberg スナップショットを `IcebergSnapshot` として返す。`version` を指定すると、カタログに保持しているそのバージョンのスナップショットを返す。保持していないバージョンを指定すると `SnapshotVersionNotFoundError` になる。

`IcebergSnapshot` は `Snapshot` を拡張し、次を持つ。

- `segments`: 現在のカタログが参照するセグメントの一覧
- `records`: テーブル名ごとのカタログレコード
- `getFile(segment)`: セグメントの `File` を返す
- `close()`: スナップショットを閉じる

スナップショットを開いている間は、そのストアの `commit()` と `compact()` は `SnapshotOpenError` でリジェクトする。同じタブで自分が保持している読み取りロックを待ち続けないようにするためである。読み終わったら `close()` を呼ぶ。

### エラー

呼び出し側が判別できるエラーは次のとおりである。

| エラー | 内容 |
| --- | --- |
| `SnapshotOpenError` | このストアの `snapshot()` を開いたまま、`commit()` または `compact()` を呼んだ |
| `UnpublishedSegmentsError` | 未公開のセグメントがあるため、`compact()` を行えなかった |
| `SnapshotVersionNotFoundError` | 指定したバージョンのスナップショットをカタログに保持していない |
| `SchemaMismatchError` | カタログに保存しているスキーマと違うスキーマで、同じテーブルを登録しようとした |
| `UnsupportedIcebergFormatError` | カタログに保存している metadata.json の format version が 3 ではない |

`segments` の各要素 `SegmentInfo` は、`id`、`table`、`partitionMs`、`partitionStartMs`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。

スナップショットは、取得したときに開いていたストアに属する。`getFile(segment)` には、その一覧で得た `SegmentInfo` をそのまま渡す。元のストアや一覧を閉じ始めたら取得できない。返された `File` は固定されないため、コンパクションやリテンションで読めなくなったときは一覧を取り直す。

スナップショットを閉じるまで、コンパクションによるファイルの削除は待たされる。読み終わったらすぐに `close()` を呼ぶ。

### テーブル

`table()` が返す `Table` は次のものを持つ。

- `append(row)`: 行を追加する
- `appendBatch(columns)`: カラム単位で行を追加する
- `flush()`: ここまでの行をエンジンへ送る。Iceberg への公開は自動コミットか `Store.commit()` で行う

`jsonTable()` が返す `JsonTable` は `appendJson(text)` で JSON のテキストを追加し、`flush()` でエンジンへ送る。JSON テーブルの VARIANT は Iceberg v3 の variant として保存する。

元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない。

## 低レベル `@shiguredo/ake/api`

```typescript
import { EngineRunner, OpfsStorage, initWasm, loadWasm, wasmUrl } from "@shiguredo/ake/api";
```

### `loadWasm(url?)`

Wasm を読み込み、バイト列を返す。`url` を省略すると配布物に含まれる Wasm を使う。
初期化は行わない。

`wasmUrl` は配布物に含まれる Wasm の URL である。`loadWasm` は `fetch` を使うため、
`wasmUrl` が `file://` になる Node.js では失敗する。

### `initWasm(wasm)`

Wasm のバイト列から、JavaScript の実行環境ごとに 1 つだけ持つ Wasm のインスタンスを準備する。
`loadWasm` で読み込んだバイト列や、Node.js で `readFile` したバイト列を渡す。
既に準備済みの場合は何もしない。準備中の場合は、その準備の完了を待ち、渡された
バイト列は使わない。準備に失敗した場合はリジェクトし、次の呼び出しで新しい
バイト列を使える。Wasm がパニックした後は、この関数を呼び直しても例外を投げずに
解決するが、インスタンスは使えないままである。

### Iceberg の低レベル API

Iceberg のカタログと、スナップショットから Iceberg のメタデータを組み立てる API も
`@shiguredo/ake/api` で公開している。高レベルの `Store` を使わず、カタログや
スナップショットを自分で扱う場合に使う。

- `IcebergCatalog`: IndexedDB に保存したカタログ。`load`、`loadVersion`、`listVersions`、`deleteVersions`、`listTables`、`publish`、`publishMany`、`close` を持つ
- `openCatalog(name)`: カタログを開く
- `buildIcebergTable(options)`: スナップショットから metadata.json と manifest を組み立てる
- `buildIcebergJsonTable(options)`: JSON テーブル版
- `exportIceberg`、`writeIcebergTable`: Iceberg のメタデータの組み立てと書き込み
- `segmentRelativePathOf(segment)`: セグメントのストアからの相対パスを返す
- `toCatalogRecord`、`CatalogRecord`、`CatalogDataFile`、`IcebergTableData`

`writeManifest`、`writeManifestList`、`buildTableMetadata` は内部実装であり、まだ公開していない。

### 低レベル `Store`

`@shiguredo/ake/api` の `Store` は、Iceberg カタログを使わず OPFS のセグメントを直接扱う。IcebergStore はこの低レベル Store の上にカタログを重ねている。

- `compact()`: 小さなセグメントをまとめ、元のセグメントを削除する
- `rewrite(tables?)`: 入力を残したまま小さなセグメントをまとめ直す。`tables` を指定すると、そのテーブルのセグメントだけを対象にする
- `finalize(paths)`: `rewrite` が残したセグメントを一覧から外し、削除する
- `removeSealed(paths)`: セグメントを一覧から外す。ファイルは削除しない
- `snapshot()`: 確定済みのセグメントの一覧を取得する
- `snapshot.getFile(segment)`: セグメントの `File` を返す
- `close()`: ストアを閉じる

IcebergStore のコンパクションは `rewrite` を使い、カタログを公開した後は、期限切れになったバージョンから `removeSealed` で一覧を外す。ファイルの削除は、ストアを閉じたときの GC が行う。低レベル `Store.compact` は、カタログを持たない利用者向けの即時削除である。

### Parquet の読み取り

ストアを開かずに、確定済みの Parquet ファイルを読む API である。`File`、`Blob`、`ArrayBuffer`、`Uint8Array` を受け取る。OPFS の排他ロックを取らないため、記録中のタブがあっても読める。

読めるのは、ake が書いた形の Parquet ファイルだけである。任意の Parquet ファイルを読む汎用の Reader ではない。対応していない形は `ParquetReadError` の `kind` が `unsupported`、壊れたファイルは `invalid` で拒否する。

```typescript
import {
  numRows,
  readParquetColumns,
  readParquetFooter,
  timestampToDate,
} from "@shiguredo/ake/api";

// 既に取得済みの File または Blob
declare const file: Blob;

// Footer だけを読む。ファイル全体をメモリに載せない
const footer = await readParquetFooter(file);
console.log(footer.numRows, footer.columns);

// 行数だけを読む
const rows = await numRows(file);
console.log(rows);

// 指定した列だけを読む。指定しなかった列は展開しない
const result = await readParquetColumns(file, {
  columns: ["recorded_at", "scope", "room_id", "participant_id"],
  maxRows: 1_000_000,
  maxDecodedBytes: 256 * 1024 * 1024,
});

for (const column of result.columns) {
  if (column.type === "timestamp") {
    const first = column.values[0];
    if (first !== undefined) {
      console.log(column.name, timestampToDate(first));
    }
  }
}
```

#### Node.js から使う

Node.js 24 以上で使う。Node.js では `fetch` が `file://` を読めないため、配布物の Wasm を
自分で読み、`initWasm` に渡す。初期化は 1 回だけでよい。

```typescript
import { initWasm, readParquetColumns, wasmUrl } from "@shiguredo/ake/api";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

// bytes は読む対象の Parquet ファイルのバイト列
declare const bytes: Uint8Array;

// wasmUrl は Node.js では file:// URL になるため、パスに変換して読む
await initWasm(await readFile(fileURLToPath(wasmUrl)));

const result = await readParquetColumns(bytes, {
  columns: ["room_id", "kind"],
});
```

`readFile` が返す `Buffer` は、そのまま `initWasm` に渡せる。ブラウザでは
`readParquetFooter` などが配布物の Wasm を自分で読み込むため、`initWasm` を呼ぶ必要はない。

#### `readParquetFooter(source, options?)`

Footer のメタデータだけを読み、行数、行グループ数、行グループごとの行数、カラムの定義を返す。`source` が `Blob` の場合は、末尾の Footer と先頭の Magic Bytes だけを読む。ファイル全体をメモリに載せない。

`columns` の各要素は、カラム名、型、NULL を許容するかどうかに加えて、`statistics` を持つ。`statistics` は `compressedBytes`、`numValues`、`nullCount`、`minValue`、`maxValue` を持つ。`minValue` と `maxValue` は Parquet の PLAIN エンコードのバイト列であり、統計情報を持てないカラム (VARIANT など) では `statistics` が `undefined` になる。

`options.maxFooterBytes` は Footer のメタデータのバイト数の上限である。既定は 16 MiB。`options.signal` で読み取りを中断できる。

`rowGroupRows` は行グループごとの行数である。`readParquetColumns` で `columns` を空にした場合も、この値を使って行グループの境界で行数を打ち切る。

#### `numRows(source, options?)`

Footer から行数だけを返す。`readParquetFooter` の糖衣である。`readParquetFooter` と
`numRows` は `maxFooterBytes` と `signal` だけを使い、`columns` / `maxRows` /
`maxDecodedBytes` / `maxPageBytes` / `maxBytes` は無視する。

#### `readParquetColumns(source, options?)`

指定した列を読み出す。戻り値は `{ numRows, columns, truncated }` である。`columns` の各要素は `{ name, type, values, validity? }` を持ち、要求した順に並ぶ。

- `columns` を省略すると、すべてのカラムを読む。VARIANT のカラムがある場合は、`kind` が `unsupportedColumn` の `ParquetReadError` を返す。読むカラムを明示すれば、VARIANT を避けて読める。
- `columns` に存在しない名前を指定すると、`kind` が `unknownColumn` の `ParquetReadError` を返す。
- `columns` に同じ名前を複数回指定した場合は、最初の 1 つだけを返す。
- `maxRows` は読み出す行数の上限である。既定は 1,000,000 行。行グループの境界で打ち切るため、最初の行グループが上限を超える場合は 1 行も読まずに `truncated: true` を返すことがある。
- `maxDecodedBytes` は 1 ファイルで読み出した値が占める推定バイト数の合計の上限である。既定は 256 MiB。ページの展開後のサイズではなく、文字列やバイト列の管理領域も含む。
- `maxPageBytes` は 1 ページの展開後のバイト数の上限である。既定は 16 MiB。既定値は既定のローグループ (256 KiB) を前提とする。より大きなバッチや `rowGroupTargetBytes` を使う場合は、書き込み側の最大ページ以上に上げる。
- `maxFooterBytes` は Footer のメタデータのバイト数の上限である。既定は 16 MiB。`readParquetColumns` と `numRows` でも使う。
- `maxBytes` はファイル全体のバイト数の上限である。既定は 128 MiB。上限を超える場合は、`kind` が `tooLarge` の `ParquetReadError` を返す。ファイルは JavaScript と Wasm の両方に保持されるため、実際のメモリはその約 2 倍になる。`columns` が空の場合も検査する。
- `signal` は読み取りのフェーズでだけ尊重する。Wasm のデコードは中断できない。

値の型は次のとおりである。

| データ型 | `values` の型 |
| --- | --- |
| `boolean` | `Uint8Array` (0 が false、1 が true) |
| `int32` | `Int32Array` |
| `int64` | `BigInt64Array` |
| `float32` | `Float32Array` |
| `float64` | `Float64Array` |
| `string` | `string[]` |
| `binary` | `Uint8Array[]` |
| `timestamp` | `BigInt64Array` (UTC の 1970-01-01T00:00:00 からのマイクロ秒) |

NULL を許容するカラムは `validity` を持つ。0 が NULL である。NULL の行の `values` の要素は存在するが、内容は保存されていない。

VARIANT のカラムは、初期実装では列として読めない。Footer には `variant` として現れる。列を読む場合は、VARIANT を含めないよう `columns` を明示する。

#### エラー

`ParquetReadError` の `kind` で失敗の種類を判別できる。オプションの値が不正な場合は、
`ParquetReadError` ではなく `RangeError` を投げる。次のヘルパも用意している。

- `isUnsupportedParquetError(error)`: 未対応の形式
- `isInvalidParquetError(error)`: 壊れたファイル
- `isTooLargeParquetError(error)`: 読み取りの上限超過
- `isUnknownParquetColumnError(error)`: 存在しないカラム
- `isUnsupportedParquetColumnError(error)`: 存在するが読めないカラム

#### 読み取りの前提

確定済みの `.parquet` は、Footer まで書いてから rename して公開される。そのため、確定済みのファイルを読むだけならロックは不要である。ただし、読んでいる途中でコンパクションやリテンションがファイルを削除することがある。読み取りに失敗した場合は、一覧を取り直してから再試行する。`.tmp` は読まないこと。コミット済みのファイルだけを読むことは、呼び出し側の責務である。

#### `timestampToDate(microseconds)`

UTC のマイクロ秒を `Date` にする。`Date` はミリ秒までしか表せないため、1 ms 未満は過去側へ切り下げられる。

### `OpfsStorage.open(directory)`

OPFS のストアのルートを開く。同じディレクトリを同時に開いてよいエンジンは 1 つだけであり、他のワーカーやエンジンが開いている場合はリジェクトする。`StorageBackend` を実装して別のストレージを使うこともできるが、その場合は排他を呼び出し側で行う。

ディレクトリ名に使えるのは、半角英数字、`_`、`-` の 1〜64 文字である。開いていないストアは `OpfsStorage.destroy(directory)` で破棄できる。`getFile(path)` は確定済みのファイルを `File` として返す。I/O と読み取りを順に実行し、閉鎖では受け付け済みの操作と排他の解放を待つ。

### `EngineRunner.start(wasm, storage, options, listener)`

エンジンを起動する。戻り値は `runner`、`deletedIncompleteSegments`、`startupExpiryCandidates` を持つ。排他は `OpfsStorage.open` が行う。

`EngineOptions` は次のものを持つ。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `rowGroupTargetBytes` | `number` | ローグループの目標サイズ (バイト) |
| `rowGroupIntervalMs` | `number` | ローグループを書き出す間隔 (ミリ秒) |
| `segmentMaxBytes` | `number` | セグメントの最大サイズ (バイト) |
| `segmentIntervalMs` | `number` | セグメントを切り替える間隔 (ミリ秒) |
| `maxPendingIoBytes` | `number` | 完了していない書き込みの合計がこの値を超えると追記を受け付けない。単位はバイト |
| `partitionMs` | `number` | パーティションの幅。単位はミリ秒。デフォルトは `3_600_000` で、1 時間に相当する。既存のファイルと異なる幅ではストアを開けない |
| `initialClock` | `{ wallMs: number; monotonicMs: number }` | 起動したときの実時刻と単調時計の値。省略すると、エンジンを作った時点の `Date.now()` と `performance.now()` を使う |
| `retention` | `RetentionOptions` | ストア全体とテーブルごとの保持期間。指定する期間は `partitionMs` 以上とする。省略するとドロップしない |
| `compactionMinSegments` | `number` | 自動でまとめるセグメント数の下限。0 で自動まとめを止める |
| `compression` | `Compression` | Parquet の圧縮方式 |
| `statistics` | `boolean` | Parquet に統計情報を書き込むかどうか |

`tick` と `append`、`appendJson`、`appendJsonEncoded` には、起動時と同じ単調時計の値を渡す。ミリ秒未満を切り捨てた値が、起動時や前に受け付けた値を下回る場合は例外になる。

`EngineListener` は次のものを持つ。

- `onSegmentFailed`: セグメントを保存できなかったときの通知
- `onPartitionDropped`: 期限切れのパーティションをドロップしたときの通知。`table`、`partitionStartMs`、`segments`、`bytes` を持つ
- `onPartitionDropFailed`: ドロップに失敗したときの通知。次のティック以降に再試行する

### `EngineRunner` のメソッド

```typescript
// wasm と storage は loadWasm() と OpfsStorage.open() で用意する
const { runner, startupExpiryCandidates } = await EngineRunner.start(
  wasm,
  storage,
  {
    rowGroupTargetBytes: 256 * 1024,
    rowGroupIntervalMs: 5_000,
    segmentMaxBytes: 32 * 1024 * 1024,
    segmentIntervalMs: 5_000,
    maxPendingIoBytes: 16 * 1024 * 1024,
    compactionMinSegments: 12,
    compression: "zstd",
    statistics: true,
    initialClock: { wallMs: Date.now(), monotonicMs: performance.now() },
    retention: { maxAgeMs: 7 * 24 * 3_600_000 },
  },
  {
    onSegmentFailed: (path, lostRows) => {
      console.log(path, lostRows);
    },
  },
);

console.log(startupExpiryCandidates);
runner.tick(performance.now());
```

- `createTable(name, fields)`: テーブルを作る。保持期間は `EngineOptions.retention` で指定する
- `createJsonTable(name, columns, payload)`: JSON を取り込むテーブルを作る
- `append(table, columns, monotonicMs)`: 行を追加する
- `appendJson(table, texts, monotonicMs)`: JSON のテキストを追加する
- `appendJsonEncoded(table, data, lengths, monotonicMs)`: エンコード済みの JSON のテキストを追加する
- `commit()`: 行を確定する
- `tick(monotonicMs)`: 単調時計の値を通知する。期限切れの判定とドロップ、自動のコンパクションはこの通知で進む。追記時にもパーティションは切り替わる
- `pump()`: 進行中の I/O を進める
- `compact()`: 小さなセグメントをまとめる。処理中に期限切れになった入力は飛ばし、残りをまとめる
- `rewrite(tables?)`: 入力を残したままセグメントをまとめ直す。`tables` を指定すると、そのテーブルのセグメントだけを対象にする
- `removeSealed(paths)`: セグメントを確定済みの一覧から外す。ファイルは削除しない
- `finalize(paths)`: `rewrite` が残したセグメントを一覧から外し、削除を依頼する
- `isCompacting()`: コンパクションが進行中かどうかを返す
- `segments()`: 確定済みのセグメントを返す
- `close()`: エンジンを閉じる

### `AkeEngine` と `wasmUrl`

`AkeEngine` は Wasm のエンジンを直接扱う低レベル API である。`wasmUrl` は配布物に含まれる Wasm の URL である。通常は `EngineRunner` を使う。

復旧に失敗すると、`EngineRunner.start` は理由を含むエラーでリジェクトする。理由には、ファイルを列挙できなかったこと、旧レイアウトのセグメントがあったこと、パーティションの幅が設定と違うこと、開始時刻が幅の倍数でないことが含まれる。

低レベル API は内部の Hive 形式のパスを扱う。セグメントのパスは `tables/<table>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/<segment>.parquet` である。データファイルには、ユーザーのカラムの後ろに `_ake_partition_start_ms` (INT64) のカラムが入る。この名前は予約されている。

### `StorageBackend`

ストレージの実装が満たすインターフェースである。`create`、`list`、`read`、`write`、`sync`、`rename`、`delete`、`deleteDirectory`、`close` を持つ。`deleteDirectory` はディレクトリの中のファイルを再帰的に削除する。リテンションのドロップはこのメソッドを使うため、独自の実装では必ず実装する。

I/O は依頼順に、前の操作の結果を返してから次を実行する。ドロップの後に先行する書き込みが完了すると、ドロップしたパーティションにファイルが残るためである。`EngineRunner` が依頼順を守る。独自のバックエンドを併用する場合は、その経路の操作も同じ順序で実行する。

## 関連ドキュメント

- [Ake リテンション仕様](RETENTION.md)
- [ベンチマーク](BENCHMARK.md)
