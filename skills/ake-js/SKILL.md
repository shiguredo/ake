---
name: ake-js
description: "時雨堂のブラウザ向けストレージエンジン Ake のブラウザ向けライブラリ @shiguredo/ake の機能 / API リファレンス。ブラウザの Origin Private File System (OPFS) へ Apache Parquet のファイルとしてデータを保存する。Store / Table / JsonTable の使い方、設定、データ型、JSON の取り込み、コミットと失敗の通知、複数のタブからの利用、リテンションとファイルの回収、行の削除、過去のスナップショットの読み取り、コンパクション、DuckDB-Wasm からの読み出し、Parquet の対応範囲に関する質問時に使用。"
---

# ake-js

ブラウザで動作するストレージエンジン Ake の、ブラウザ向けの TypeScript ライブラリ。データを Apache Parquet のファイルとして、Origin Private File System (OPFS) へ保存する。

## 特徴

- ブラウザで動作する
  - WebAssembly により動作し、OPFS へ保存する
  - 圧縮と書き込みは SharedWorker の中で行い、メインスレッドの処理を妨げない
  - 同じストアを複数のタブから開ける。すべてのタブが、1 つのエンジンを共有する
- Apache Iceberg
  - Iceberg v3 のテーブルとして保存する。field ID と `hour` transform のパーティションを持つ
  - 一定間隔で自動的にスナップショットを公開する
  - 公開したデータだけをスナップショットに出す
  - スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
  - 過去のスナップショットを、時刻またはバージョンで読める
- リテンション
  - データの保持期間をストア全体とテーブルごとに指定できる
  - 期限切れのパーティションを削除し、そのデータを参照する過去の版も失効させる
- 削除
  - 条件に一致する行を削除できる。削除した行は読み取りから除外される
  - 削除は Iceberg v3 の Deletion Vectors に記録し、データファイルは書き換えない
- Apache Parquet
  - Zstandard による圧縮に対応する
  - 保存したファイルは、変換せずに DuckDB-Wasm と DuckDB で読める
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
  - 削除した行の位置を、出力の行位置へ引き継ぐ
- 不完全なファイルを公開しない
  - Footer まで書き込んで同期した後に、確定済みの名前へ変更する

検索や集計の機能は持たない。列の読み出しは `@shiguredo/ake/api` で行える。保存したファイルは、DuckDB-Wasm、DuckDB、DuckLake で読むことを想定している。

## バージョン情報

| 項目 | 内容 |
| --- | --- |
| パッケージ名 | `@shiguredo/ake` |
| バージョン | 2026.1.0-canary.6 |
| ライセンス | Apache-2.0 |
| 対象のブラウザ | Google Chrome 最新版、Apple Safari 27 以降 |
| 使うブラウザの機能 | Origin Private File System (OPFS)、File System API、Storage API、IndexedDB、SharedWorker、Web Locks API |

Rust から使う場合は、`ake` クレートを使う (ake-rs スキル)。`ake` と `@shiguredo/ake` は、常に同じバージョンでリリースする。

## クイックスタート

### 行を追加する

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });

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

// 追加した行を、OPFS へ同期した Parquet ファイルとして公開する
await store.commit();

await store.close();
```

同じ形の行がたくさんある場合は、カラム単位で値をまとめて追加できます。

```typescript
const samples = await store.table("audio_level", { timestamp_ms: "float64", level: "float32" });
samples.appendBatch({
  timestamp_ms: Float64Array.of(1000, 1020, 1040),
  level: Float32Array.of(0.1, 0.2, 0.3),
});
```

### JSON を追加する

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

## API

公開しているのは、`Store`、`Table`、`JsonTable` の 3 つのクラスと、呼び出し側が判別できるエラー、型である。
ストアを開かずに確定済みの Parquet を読む API も、低レベル API である `@shiguredo/ake/api` から公開している。

```typescript
import {
  Store,
  Table,
  JsonTable,
  PartitionSpecMismatchError,
  SchemaMismatchError,
  SnapshotOpenError,
  SnapshotVersionNotFoundError,
  UnsupportedFormatError,
  UnpublishedSegmentsError,
} from "@shiguredo/ake";
import type {
  BatchOf,
  CatalogDeleteFile,
  CatalogRecord,
  ColumnType,
  CompactionResult,
  DroppedRows,
  CatalogSnapshot,
  JsonColumn,
  JsonColumnType,
  JsonSchema,
  PartitionDefinition,
  PartitionInput,
  PartitionSpec,
  PartitionTransform,
  RowOf,
  Schema,
  SegmentInfo,
  Snapshot,
  StorageStatus,
  StoreOptions,
} from "@shiguredo/ake";
```

| API | 内容 |
| --- | --- |
| `Store.open(options)` | Iceberg のストアを開く。`directory` は必須。データの保持期間は `retention`、ファイルの統合は `compaction` で設定する。`Promise<Store>` を返す |
| `store.retention` | 実際に使うデータの保持設定。無効なら `undefined` |
| `store.unsupportedOptions` | 既定値を補ったサポート対象外の内部設定。`store.unsupportedOptions.snapshotRetention` は `minCount` と `maxAgeMs` を持つオブジェクト、または `false` |
| `Store.destroy(directory, catalogName?)` | OPFS のディレクトリと IndexedDB のカタログを削除する。開いているストアがあるとリジェクトする |
| `Store.storageStatus()` | ストレージが永続化されているかどうかと、容量の見積もりを返す。ストアを開いていなくても呼べる |
| `store.table(name, schema, options?)` | 型付きのカラムを持つテーブルを取得する。初めての名前なら作り、登録が成功してから解決する。既存のスキーマの末尾にカラムを追加できる。NULL を許容しないカラムには `options.defaults` で既定値を渡す。追加したカラムは、既存の行では既定値、既定値がなければ NULL になる。末尾への追加でないスキーマの変更は `SchemaMismatchError` になる。このタブの登録もカタログのレコードも無い初回の登録で、別のタブが登録している共有エンジンのスキーマを広げる場合も、NULL を許容しない追加カラムには既定値が必要であり、不足していると `SchemaMismatchError` になる。partition spec だけが違う場合は `PartitionSpecMismatchError` になる。`options.partition` には `"hour"`、`"day"`、`"month"`、または `{ column, transform }` を指定できる (既定は `"hour"`)。`transform` には `"identity"`、`"bucket[N]"`、`"void"` を指定する。`column` は NULL を許容するカラムでもよく、NULL の行は `p/null` のパーティションへ入る。`identity` は Int64 と String を使え、`bucket[N]`、`void` は Int64 を使う。N は 1 以上 `2147483647` 以下の整数である。保持期間は、時間 transform のフィールドを持つ spec に適用される。時間 + 値の複合フィールドの spec でも保持期間を併用でき、値 transform だけの spec は時間では期限切れにならない。保持期間がテーブルの時間 transform の幅より短い場合は拒否する。再オープン時に partition spec が食い違うと `PartitionSpecMismatchError` になる |
| `store.jsonTable(name, schema, options?)` | JSON のテキストを行として取り込むテーブルを取得する。登録が成功してから解決する。`options.partition` には時間 transform (`"hour"`、`"day"`、`"month"`) だけを指定でき、省略すると `"hour"` になる。カタログまたは共有しているエンジンの既存の登録のスキーマと違う場合は `SchemaMismatchError` になる |
| `store.alterPartition(name, partition)` | テーブルの partition spec を変更し、新しい spec の ID を返す。指定が履歴の既存の spec と同じ場合は、履歴を増やさずにその spec へ切り替える。開いているセグメントは先に確定する。カタログの書き込みロックの下で、履歴の読み直し・エンジンの履歴との照合・変更を行う。別のタブが spec を変更してまだ公開していない場合は `PartitionSpecMismatchError` になる。`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` になる。JSON テーブルでは使えない |
| `store.commit()` | 自動コミットを待たずに、それまでに追加した行を公開する。`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする |
| `store.compact()` | 登録しているテーブルの小さなファイルをまとめ、カタログを新しいスナップショットに切り替える。Deletion Vectors があるテーブルも、削除位置を出力へ引き継いでまとめる。行リネージを持たない古いカタログのテーブルは対象から外す。1 回でまとめられる範囲を 1 つ書き換えるため、残っていれば繰り返し呼ぶ。未公開のセグメントがあると `UnpublishedSegmentsError`、`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする |
| `store.tables()` | カタログに登録されているテーブルの名前を返す |
| `store.snapshotVersions(table)` | カタログに保持している、指定したテーブルのバージョンを古い順に返す |
| `store.snapshot(version?)` | スナップショットを取得する。`version` を指定すると、保持しているそのバージョンのスナップショットを返し、保持していなければ `SnapshotVersionNotFoundError` になる。`segments`、`records`、`getFile(segment)`、`getDeleteFile(deleteFile)`、`close()` を持つ。DuckDB-Wasm へ渡す場合など、Iceberg の構造を扱うときだけ使う |
| `store.snapshotAt(timestampMs)` | 現行版から欠番なくさかのぼれる版のうち、指定した時刻以前の最新のスナップショットを取得する。登録しているどのテーブルにも該当する版がない場合だけ `SnapshotAtNotFoundError` になる |
| `store.withSnapshot(operation)` | スナップショットを開いてコールバックへ渡し、終了時に必ず閉じる。コールバックが例外を投げても閉じる。`close()` の呼び忘れを避けたいときに使う |
| `store.read(table, options?)` | 現在のカタログが参照する行を返す。スカラーカラムのテーブルではユーザーが定義したカラムの行を、JSON テーブルでは payload の JSON を返す。`options.where` でフィルタを渡すと、統計から一致する行がないと分かるファイルを読まない。JSON テーブルでは `where` は使えない。Deletion Vectors の位置の行は除く。通常の読み取りにはこれを使う |
| `store.readStream(table, options?)` | 現在のカタログが参照する行を、1 ファイルずつ返す非同期の反復子を返す。`options.where` は `read` と同じである。すべての行をメモリに載せない。JSON テーブルでも `read()` と同じ payload を返す。JSON テーブルでは `where` を受け付けない |
| `store.deleteWhere(table, predicate)` | 述語に一致する行を削除し、削除した行数を返す。スカラーカラムのテーブルと、JSON テーブルの型付きカラムを対象にする |
| `store.onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `store.onCommitError` | 自動コミットや自動コンパクションなどのバックグラウンド処理に失敗したときに呼ばれる関数を設定する。次の周期で再試行する |
| `store.onStorageError` | ストレージの I/O に失敗したときに呼ばれる関数を設定する。容量不足は `name` が `QuotaExceededError` になる |
| `store.droppedRows` | 保存できずに捨てた行の数を返す |
| `store.close()` | ストアを閉じる。最後のタブは排他の解放を待つ。保存されていないデータは閉じる前に公開する |
| `SnapshotOpenError` / `UnpublishedSegmentsError` / `SnapshotVersionNotFoundError` / `SnapshotAtNotFoundError` / `SchemaMismatchError` / `PartitionSpecMismatchError` / `RetentionShorterThanPartitionUnitError` / `UnsupportedFormatError` | 呼び出し側が判別できるエラーである。`instanceof` で判定する。`UnsupportedFormatError` は、カタログの metadata.json が v3 ではないことを表す。`RetentionShorterThanPartitionUnitError` は、保持期間がテーブルの時間 transform の幅より短いことを表し、`table`、`maxAgeMs`、`unitMs` を持つ。`SchemaMismatchError` は、カタログまたは共有しているエンジンの既存の登録と、登録しようとしているスキーマが違うことを表し、末尾への追加でない場合と、NULL を許容しない追加カラムの既定値が無い場合を含む。`PartitionSpecMismatchError` は、カタログまたは共有しているエンジンの既存の登録の partition spec と、登録しようとしている指定が違うことを表す |
| `table.append(row)` | 行を 1 つ追加する |
| `table.appendBatch(batch)` | カラム単位の値の並びとして、複数の行をまとめて追加する |
| `table.flush()` | メインスレッドに溜まっている行を、すぐにワーカーへ送る |
| `jsonTable.appendJson(text)` | JSON のテキスト 1 件を、1 行として追加する |
| `jsonTable.flush()` | メインスレッドに溜まっているテキストを、すぐにワーカーへ送る |

- `append()`、`appendBatch()`、`appendJson()` は、応答を待たない
- 引数の検証は呼び出し時に同期的に行う。スキーマに合わない行、INT32 の範囲外の値、INT64 への number、NULL を許容しないカラムの欠落は例外になり、行は追加されない。`appendJson()` に文字列以外を渡した場合も例外になる
- ワーカーへ送った後に保存できなかった行は `store.onDropped` で知らされる。捨てた理由には、完了していない書き込みが上限を超えたこと、I/O の失敗でセグメントを破棄したこと、JSON をテキストから行にできなかったことがある
- 同じエンジンで登録済みの名前は、カラムの順序と種別を含めて定義が一致するか、既存のスキーマへの末尾の追加であるときだけ取得できる。NULL を許容しない追加カラムには既定値が必要である。元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない
- 未公開のスキーマ変更がある間に同じテーブルを `table()` で登録し直すと、以前に指定した既定値を引き継ぐ。2 回目の登録で既定値を省略しても、commit 時の書き直しに必要な既定値は失われない
- 別のタブが spec やスキーマを公開した後に履歴を取り込むと、`table()` の登録はカタログの定義に合わせ直る
  - spec の履歴だけが伸びて現在の spec が変わらない場合は、`Table` をそのまま使い続けられる。`table()` を呼び直す必要はない
  - 現在の spec も変わった場合も、`Table` をそのまま使い続けられる。`Table` は spec を保持せず、エンジンの現在の spec で追記するためである。呼び直す場合は、現在の spec の partition を渡して `table()` を呼び直し、返された `Table` を使う
  - スキーマを広げた後に古い `Table` へ追記した行は、追加したカラムの値が無いためワーカーが拒否し、`store.onDropped` で通知する。別のタブが広げたスキーマを取り込んだときに、古い `Table` に溜まっていた未送信の行も、置き換えるときに送られて捨てられることがある
  - このタブが `table()` でスキーマを広げる場合、呼び出す前に古い `Table` へ溜めていた行は、追加したカラムを既定値で埋めて保持する
  - このタブの登録もカタログのレコードも無い初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、`table()` は共有しているエンジンのスキーマを広げる。そのとき確定する旧スキーマの未公開セグメントも、commit 時に新しいスキーマで書き直す。NULL を許容しない追加カラムに既定値が無ければ、エンジンのスキーマを変えずに `SchemaMismatchError` になる。末尾へのカラム追加でないスキーマも `SchemaMismatchError` になり、partition spec だけが違う場合は `PartitionSpecMismatchError` になる
- テーブルの作成に失敗した場合、`table()` と `jsonTable()` が返した Promise がリジェクトする
- `snapshot()` が返す `CatalogSnapshot` は、`segments` (カタログが参照するファイルの一覧) と、`records` (テーブル名ごとのカタログレコード)、`getFile(segment)` (`File` を返す)、`getDeleteFile(deleteFile)` (削除ベクターの Puffin の `File` を返す)、`close()` を持つ
- スナップショットは、取得したときに開いていたストアに属する。`getFile()` には、その一覧で得たセグメントをそのまま渡す。返された `File` は固定されないため、コンパクションやスナップショットの期限切れで読めなくなったときは一覧を取り直す
- `SegmentInfo` の `id` は同じストアを開いている間の識別子である。ストアを作り直すと再利用されることがある。`partitionStartMs` は時間 transform のウィンドウの開始時刻をエポックミリ秒で表す (値 transform だけのパーティションでは 0)。`partitionIsTime` は時間 transform のコンポーネントを持つパーティションかどうかである。`partitionName` は保存パスのパーティションのディレクトリ名であり、spec 1 以降は `v<specId>_` の接頭辞を含む。`partitionSpecId` はセグメントが使った partition spec の ID である。値 transform では transform に応じて `partitionIdentity` (`bigint`)、`partitionStringIdentity` (`string`)、`partitionBucket` (`number`)、`partitionVoid` (`true`)、`partitionNull` (`true`) のどれか 1 つがパーティションの値になる。`partitionNull` は、値 transform のソースのカラムが NULL である行のパーティションである。`sequence`、`lastSequence`、`bytes`、`rows` は `bigint` である。過去の起動で書き込んだファイルの `rows` は `undefined` になる
- `CompactionResult` は、`compacted` (書き直してできたファイルの数)、`replaced` (置き換えた元のファイルの数)、`path` (書き直してできたファイルのパス。書き直さなかった場合は `undefined`) を持つ
- `StorageStatus` は、`persisted`、`usageBytes`、`quotaBytes` を持つ。値はオリジン全体のものである。容量は、ブラウザが返さない場合に `undefined` になる

## 設定

`Store.open()` には次の設定を渡せます。`directory` 以外は省略できます。

| 設定 | 既定値 | 内容 |
| --- | --- | --- |
| `directory` | なし | OPFS の直下に作る、ストアのディレクトリの名前 |
| `retention` | 無効 | パーティションの終了時刻から数えるデータの保持期間 (ミリ秒)。`maxAgeMs` は全体、`tableMaxAgeMs` はテーブルごとに指定する。全体を指定した場合はテーブルごとの期間をそれ以下にする |
| `compaction` | 自動、64 MiB | `automatic` は自動実行の有無。`targetFileSizeBytes` は自動と手動に共通の目標サイズ (1 MiB 以上 128 MiB 以下の整数をバイトで指定)。追記時のファイルサイズの上限にも使う |
| `unsupportedOptions` | 指定なし | Ake の内部設定の既定値を上書きする。通常は指定しない。変更はサポート対象外で、変更後の動作や性能は保証しない |

`unsupportedOptions` で変更できるのは次の項目です。問題が起きた場合は、まず `unsupportedOptions` を外して再現するか確認してください。

- `snapshotRetention`: 期限切れのデータを参照しない版の保持条件。`minCount` は現行版を含む最小保持数 (1 以上、既定は 2)、`maxAgeMs` は公開からの保持期間 (ミリ秒で指定、1 時間以上、既定は 5 日)。`false` は版数と公開からの経過時間による失効だけを無効にする
- `backgroundTaskIntervalMs`: 自動コミット、期限切れ処理、ファイル回収、自動コンパクションの共通周期 (既定は 5000 ミリ秒、1 以上 2,147,483,647 以下の整数)。短くすると負荷が増え、長くすると公開や回収が遅れる
- `autoCompactionMinFileCount`: 同じパーティションで一度にまとめられるファイル数の下限 (既定は 12、2 以上 4,294,967,295 以下の整数)。小さくすると書き直しが増え、大きくすると小さなファイルが残りやすい。手動の `compact()` には影響しない

パーティションの幅は、テーブルの partition spec の時間 transform から決まります。`hour` は 1 時間、`day` は 1 日、`month` は暦の 1 か月 (すべて UTC) です。Iceberg の metadata.json に書く partition 値は transform の結果 (1970-01-01 からの時間数、日数、月数) であり、ウィンドウの開始時刻ではありません。公開 API の `partitionStartMs` は、このウィンドウの開始時刻をエポックミリ秒で表します。パーティションの切り替えは時間 transform のウィンドウで行い、セグメントのローテーションは `EngineConfig` の `segment_interval_ms` と `segment_max_bytes` で行います。

`retention` は時間 transform のあるパーティションを丸ごと削除します。時間と値を組み合わせた spec にも適用できますが、値だけの spec は時間では期限切れになりません。保持期間が時間 transform のウィンドウの最小幅 (`month` では 28 日) より短いと、`store.table()`、`store.jsonTable()`、`store.alterPartition()` が `RetentionShorterThanPartitionUnitError` になります。起動直後は時計のずれによる削除を防ぐため、復旧したデータにテーブルごとの保持期間と同じ長さの猶予を置きます。`store.startupExpiryCandidates` は、起動時点で期限切れに見えた現行版のデータ量を示します。

ディレクトリとテーブルの名前には、1 バイト以上 64 バイト以下の ASCII 英数字、`_`、`-` だけを使えます。

カラム名には `partition_ms`、`partition_start_ms`、`_ake_partition_start` を使えません (大文字小文字を区別しない)。`partition_ms` と `partition_start_ms` は、以前の Hive 形式のパスを DuckDB の `hive_partitioning` で読むときに現れる名前であるため、予約されています。データファイルには、ユーザーのカラムの後ろに `_ake_partition_start` (timestamp) のカラムが入ります。

## リテンション

古いデータを削除してストレージの空き容量を増やすには、`retention` を指定します。次の例では、全体を 7 日、`debug_logs` だけを 1 日に設定します。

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

- `retention` を省略するか、`false` または `{}` を指定すると、経過時間ではデータを削除しない
- 期限の判定には、カタログに保存したパーティションの開始時刻と、パスから復元した spec ID を使う。開始時刻を記録していない古いファイルだけ、パスから開始時刻も復元する。パーティションの幅は、その spec の時間 transform から決める
- 期限切れのパーティションを除いた新しい版を公開すると、そのデータを参照する過去の版も失効する。最小保持数や保持期間を満たす版でも、`unsupportedOptions.snapshotRetention` が `false` でも失効する
- その他の版は、既定では現行版を含む最新 2 版に加えて、公開から 5 日以内の版も残す。どちらの条件にも当てはまらない版は、そのテーブルの新しい版を公開するときにカタログから外す
- 保持している版は `snapshotVersions(table)` で取得できる。失効した版は `snapshot(version)` で読めない
- `snapshotAt(timestampMs)` と Iceberg の `snapshot-log` は、最後の欠番より後の連続した版だけを対象にする。欠番より前の版も、保持していれば `snapshot(version)` で読める
- どの版からも参照されなくなった Parquet と Puffin は、読み取りが終わった後に OPFS から削除する。追記やストアの閉鎖は不要
- 同じストアを同時に開くタブでは、`unsupportedOptions` も含め、既定値を補った後の設定を一致させる。`snapshot()` を直接開いた場合は読み終わったら `close()` を呼ぶ。閉じ忘れを避けるには `withSnapshot()` を使う

## 行の削除

`store.deleteWhere(table, predicate)` は、述語に一致する行を削除し、削除した行数を返します。述語には、スカラーカラムのテーブルではユーザーが定義したカラム、JSON テーブルでは型付きのカラムだけを渡します。

```typescript
const deleted = await store.deleteWhere("rtc_stats", (row) => row.kind === "audio");
```

- 削除は行の位置を Puffin の Deletion Vectors に記録する。データファイルは書き換えない
- 削除した行は `read()` と、DuckDB-Wasm などの削除 manifest を解釈する読み取り経路で除外される
- 現在のカタログが参照するデータファイルを読む。1 ファイルあたり 100 万行、128 MiB を超えるファイルは対象にできない
- JSON テーブルも `read()` と `readStream()` で読める。payload の JSON の値を返す。`where` は受け付けない

## データ型

末尾に `?` を付けると、NULL を許容するカラムになります。

`store.table()` で使えるデータ型は次のとおりです。

| データ型 | Parquet の型 | JavaScript の値 |
| --- | --- | --- |
| `boolean` | BOOLEAN | `boolean` |
| `int32` | INT32 | `number` |
| `int64` | INT64 | `bigint` |
| `float32` | FLOAT | `number` |
| `float64` | DOUBLE | `number` |
| `binary` | BYTE_ARRAY | `Uint8Array` |
| `string` | BYTE_ARRAY (STRING) | `string` |

時刻はスカラー API の型にはない。時刻は `jsonTable()` の型付きカラムとして保存する。

`store.jsonTable()` の型付きのカラムで使えるデータ型は次のとおりです。

| データ型 | Parquet の型 | 受け付ける JSON の値 |
| --- | --- | --- |
| `boolean` | BOOLEAN | 真偽値 |
| `int64` | INT64 | 小数点も指数も含まない数値 |
| `float64` | DOUBLE | 数値 |
| `string` | BYTE_ARRAY (STRING) | 文字列 |
| `timestampRfc3339` | INT64 (TIMESTAMP) | RFC 3339 の文字列 (`"2026-12-01T09:00:00.123+09:00"`) |
| `timestampUnixSeconds` | INT64 (TIMESTAMP) | 1970-01-01T00:00:00 (UTC) からの秒数 |
| `timestampUnixMilliseconds` | INT64 (TIMESTAMP) | 1970-01-01T00:00:00 (UTC) からのミリ秒数 |

- TIMESTAMP は、UTC の 1970-01-01T00:00:00 からのマイクロ秒である。DuckDB では `TIMESTAMP WITH TIME ZONE` として読める
- VARIANT は、`store.jsonTable()` の `payload` のカラムで使う。Variant Binary Encoding で書く。`jsonTable()` の `shredded` に指定したトップレベルのスカラーカラムは、Shredding して `typed_value` に書く
- TIMESTAMP と VARIANT は、DuckDB 2.0.1 と DuckDB-Wasm で読めることを確認している
- `store.table()` では、TIMESTAMP と VARIANT をまだ指定できない
- Rust からは、すべてのデータ型をどのテーブルでも使える

## JSON の取り込み

JSON のテキスト 1 件が 1 行になります。型付きのカラムへ写せるのは、最上位のオブジェクトのキーです。

テキストの全体が VARIANT のカラムに入ります。型付きのカラムへ写した値も VARIANT のカラムに残るため、時刻のオフセットのような元の表記は失われません。

- 数値
  - `int64` と TIMESTAMP は原文の文字列から変換する。`9007199254740993` のような 53 bit を超える整数も、`1796083200123.456` のような小数つきのミリ秒も丸められない
  - `float64` へ写す場合は f64 に変換するため、53 bit を超える整数は丸められる
  - VARIANT の整数は、38 桁までの範囲で原文から変換する
- 時刻
  - 数値が秒かミリ秒かは値から確実には区別できないため、推測せずにカラムごとに指定する
  - マイクロ秒より細かい桁は、負の無限大の方向へ切り捨てる。つまり結果は、元の時刻を超えない最大のマイクロ秒になる
  - オフセットつきの時刻は UTC に直す
  - RFC 3339 の形だけを受け付ける。日付と時刻を空白で区切った表記や、オフセットのない表記は受け付けない
  - うるう秒 (`23:59:60`) は、保存先の型で表現できないため受け付けない
- 行にできないテキスト
  - JSON として正しくない
  - オブジェクトのキーが重複している
  - 整数が 38 桁を超えている
  - 小数や指数表記の値が、有限の浮動小数点数に収まらない
  - 配列とオブジェクトの入れ子が深すぎる
  - NULL を許容しないカラムへ写す値がない、または `null` である
  - 値の種類や表記が、カラムのデータ型に合わない (NULL を許容するカラムでも NULL にはならない)

## コミットと失敗の通知

- 追加した行は、いったんメモリ上に溜められる
- `commit()` が解決すると、対象の行が一度は確定済みの Parquet ファイルとして公開されたことが分かる
  - I/O の失敗で行が失われた場合、`commit()` はリジェクトする
  - カタログへの公開に失敗したデータは、同じセッションの次のコミットで再試行される。ストアを閉じたときや再起動したときの GC で削除されることがある
- コミットしなくても、セグメントは一定の時間またはサイズでローテーションされ、確定済みのファイルとして公開される
- 行を保存できずに捨てた場合は、`store.onDropped` に設定した関数が、理由とともに呼ばれる
  - 完了していない書き込みが上限を超えた場合
  - I/O の失敗でセグメントを破棄した場合
  - JSON のテキストを行にできなかった場合。同じときに追加した他のテキストは保存される
- 同じディレクトリを複数のタブから開くと、すべてのタブが 1 つのエンジンを共有する
  - 共有するのは、同じスクリプト版のタブどうしだけである。アプリを更新した直後など、別の版のワーカーがストアを開いている間は、新しい版からは開けない
  - `commit()` は、ワーカーがコミットを受け付ける前に受け取った行を確定させる。ほかのタブでワーカーへの送信前の行は含めない
  - エンジンの設定は、最初に開いたタブのものを使う。違う設定で開くと、`Store.open()` はリジェクトする
  - 同じ名前のテーブルを違う定義で使おうとすると、`table()` と `jsonTable()` はリジェクトする
  - I/O の失敗でセグメントを破棄した場合は、開いているすべてのタブの `onDropped` が呼ばれる
  - 開いているタブがなくなると、エンジンは止まる

## ファイルと永続化

- 書き込みの手順
  - セグメントは `.tmp` で終わる名前で書き込み、Footer まで書き終えて同期した後に `.parquet` へ名前を変更する
    - `.parquet` で終わるファイルは、常に完全な Parquet ファイルである
  - 同期は書き込みの成功を、名前の変更は同期の成功を確認してから依頼する
  - 1 つのストアに書き込めるエンジンは 1 つだけである。`@shiguredo/ake` は、同じストアを開いたタブを 1 つの SharedWorker につなぎ、エンジンを共有する
  - `@shiguredo/ake` は、書き込み用のストリームを閉じることで同期する。閉じるまでの内容は、ファイルに反映されない
- 失敗と異常終了
  - I/O に失敗したセグメントは再試行せずに破棄し、失われた行数を通知する
  - コミットもローテーションもされていない行は、異常終了で失われる
  - 起動時に見つけた `.tmp` のファイルは、異常終了で残った不完全なセグメントとして削除する
- ブラウザによる削除
  - 永続化されていないストレージは、容量が足りなくなると、ブラウザがオリジンのデータごと消すことがある
  - `Store.open()` は、ブラウザにストレージの永続化を要求する。認めるかどうかはブラウザが決める
    - 許可のダイアログを表示するブラウザもある。`Store.open()` は、その答えを待たない
  - 永続化されているかどうかと、容量の見積もりは、`Store.storageStatus()` で取得できる
- スキーマ
  - 登録したスキーマは Iceberg のメタデータとして保存する。ストアを開くたびに、`table()` か `jsonTable()` で登録する
  - カタログまたは共有しているエンジンの既存の登録のスキーマと違うスキーマで登録すると、`SchemaMismatchError` でリジェクトする。partition spec だけが違う場合は `PartitionSpecMismatchError` でリジェクトする
    - Iceberg のスキーマは field ID でカラムを識別するため、違うスキーマを受け入れると、過去のデータを誤って読む
  - 同じエンジンの実行中に、カタログのスキーマの末尾へカラムを追加できる。カラムの型の変更・削除・並べ替えはできない

## コンパクション

Ake は、追加したデータを既定でおよそ 5 秒ごとに自動でコミットし、Iceberg の新しいスナップショットとして公開する。タブを閉じる前に確実に保存したい場合は `commit()` の完了を待つ。コンパクションでは、小さなファイルを 1 つにまとめて書き直し、行を変えずにカタログを新しいスナップショットへ切り替える。

- 既定では、同じパーティションで一度にまとめられるファイルが 12 個以上になると自動でまとめる
- `compaction: { automatic: false }` で自動コンパクションだけを止められる。自動コミット、期限切れの判定、ファイル回収は止まらない
- 手動の `store.compact()` は 2 個からまとめられる。自動実行を止めても `targetFileSizeBytes` を指定できる
- 元のファイルは、どの版からも参照されなくなり、読み取りが終わってから削除する

```typescript
// まとめられる範囲を 1 つ書き直す。まだまとめられるファイルがあれば繰り返し呼ぶ
const result = await store.compact();
console.log(result.compacted, result.replaced);
```

- まとめる対象
  - 同じテーブルの同じ partition spec とパーティションに属し、連番が隣り合う、公開済みのセグメント
  - 入力の合計サイズが `compaction.targetFileSizeBytes` 以下になるもの
  - スキーマが同じもの。過去のパーティションのセグメントも対象になる

- まとめ方
  - 元のセグメントを読み、行を 1 つのセグメントへ書き直す。ローグループと圧縮もまとまる
  - 書き直したセグメントは、まとめた連番の範囲を名前に持つ (`000002-000005.parquet`)
  - 新しいカタログバージョンを公開した後は、古いスナップショットから参照されている元のセグメントも保持する。参照がなくなったファイルの削除は GC に任せる
- 途中で終了した場合
  - 公開する前に終了した場合は、元のセグメントがそのまま残る
  - 公開した後、ファイルを削除する前に終了した場合は、次に開くときの GC で参照されなくなったファイルを削除する
  - どの時点で終了しても、コンパクションでは行は失われない
- 読めるファイル
  - ake が書いた形のファイルだけを読む。それ以外の形のファイルは、対象から外す
- 取得済みの一覧
  - `snapshot()` で取得済みの一覧、カタログレコード、`File` は、取得した世代に属する。最新の一覧が必要になったら、開いているスナップショットを閉じてから取得し直す

## 低レベル API (`@shiguredo/ake/api`)

公開しているのは、Iceberg の可視性を変えない API だけである。

- `readParquetFooter`、`readParquetColumns`、`readParquetVariants`、`numRows`: ストアを開かずに、確定済みの Parquet を読む
- `buildIcebergTable`、`buildIcebergJsonTable`、`exportIceberg`、`writeIcebergTable`: スナップショットから Iceberg のメタデータを組み立て、書き出す。`exportIceberg` の `files` は version-hint.text も含む
- `wasmUrl`、`loadWasm`、`initWasm`: Wasm の読み込み。Node.js など `fetch` が `file://` を読めない環境で使う

低レベル `Store`、エンジン、OPFS、IndexedDB のカタログを直接操作する API は公開していない。これらは Store の可視性、リテンション、コンパクションの前提を壊し得るためである。通常の読み書きは `@shiguredo/ake` の `Store` を使う。

`buildIcebergTable` などの `options.snapshot` には、`Store.snapshot()` が返すスナップショットを渡せる。`IcebergCatalog` や `openCatalog` は内部実装である。

## DuckDB-Wasm の Iceberg 拡張を利用する

保存したデータは、Iceberg のテーブルとして DuckDB-Wasm で読めます。Iceberg のメタデータと manifest はバッファとして、Parquet のデータファイルはファイルとして登録し、Iceberg の拡張で問い合わせます。

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.snapshot();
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

  // 削除ベクターがある場合は、Puffin も登録する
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

`version-hint.text` は Iceberg の仕様ではなく、HadoopCatalog の慣習を DuckDB がカタログなしの読み取りで受け入れているものである。Ake はカタログに繋げない読み手のために、このファイルをカタログレコードに含める。中身は版番号だけで、改行を含めない。DuckDB は内容をトリムせずに使うためである。

hint を登録しておけば、`iceberg_scan()` に `version` を指定しなくても最新版が読まれる。版を明示した場合は hint より優先される。過去の版を読む場合は `iceberg_scan('${record.tablePath}', version = '${record.version}')` を使う。古い版の hint を登録すると、最新版を指すポインタが過去に戻るため、時間旅行では hint を登録し直さない。

Iceberg のメタデータにはテーブルのスキーマが含まれるため、データファイルごとのスキーマの違いは意識しません。

スナップショットは取得した時点の一覧です。コンパクションやリテンションの後は、最新の一覧を取り直してください。

## ake 自身で列を読む

ストアを開かずに、確定済みの Parquet から必要な列だけを読みたい場合は、`@shiguredo/ake/api` の Parquet 読み取り API を使います。

```typescript
import { readParquetColumns, readParquetFooter } from "@shiguredo/ake/api";

// 既に取得済みの File または Blob
declare const file: File;

const footer = await readParquetFooter(file);
console.log(footer.numRows, footer.columns);

const result = await readParquetColumns(file, {
  columns: ["kind", "timestamp_ms"],
  maxRows: 1_000_000,
  maxDecodedBytes: 256 * 1024 * 1024,
});
console.log(result.numRows, result.columns);
```

Node.js 24 以上では配布物の `wasmUrl` が `file://` になり `fetch` で読めないため、`initWasm(await readFile(fileURLToPath(wasmUrl)))` で初期化してから呼びます。

- `readParquetFooter(source)` は Footer だけを読む。`Blob` の場合は末尾の Footer と先頭の Magic Bytes だけを読む
  - `columns` の各要素は `statistics` を持ち、`compressedBytes`、`numValues`、`nullCount`、`minValue`、`maxValue` を読める。`minValue` と `maxValue` は Parquet の PLAIN エンコードのバイト列である
- `numRows(source)` は行数だけを返す
- `readParquetColumns(source, options)` は指定した列だけを返す。`columns` を省略するとすべての列を読むが、VARIANT のカラムがある場合は `unsupportedColumn` になる
- `readParquetVariants(source, options)` は VARIANT のカラムを、行ごとの JSON のテキストとして返す
- `values` は型ごとの配列である。`timestamp` は UTC マイクロ秒の `BigInt64Array`、`boolean` は 0/1 の `Uint8Array`
- `maxRows` は行グループの境界で打ち切る。`truncated` で打ち切りを判別できる
- 読めるのは ake が書いた形の Parquet だけである。VARIANT は Footer には現れるが、列としては読めない
- エラーは `ParquetReadError` の `kind` と `isUnsupportedParquetError` などのヘルパで判別できる

## Parquet の対応範囲

- 対応しているもの
  - フラットなスキーマ。VARIANT のカラムだけは、`metadata` と `value` を持つグループとして書く
  - カラムごとの NULL の許容 (OPTIONAL / REQUIRED)
  - PLAIN エンコーディング
  - VARIANT の `metadata` の辞書エンコーディング。同じキーを持つ行が続くと、キーの一覧は 1 回だけ書かれる
  - Zstandard によるページの圧縮 (圧縮レベルは 1 種類)、または圧縮なし
  - ローグループ単位のカラム統計情報 (NULL の個数と Min / Max)。Min / Max は、値のある行がない、浮動小数点数の値がすべて NaN、可変長の値が 64 バイトを超える、VARIANT のいずれかの場合に記録しない
- 対応していないもの
  - VARIANT 以外のネストした型
  - STRING、TIMESTAMP、VARIANT 以外の論理型 (DATE や DECIMAL など)
  - マイクロ秒以外の単位の TIMESTAMP と、UTC に正規化しない TIMESTAMP
  - VARIANT の Shredding (トップレベルのスカラー以外)
  - VARIANT の `metadata` 以外のカラムの辞書エンコーディング

## そのほかの対応していないもの

- Iceberg v2 以前のテーブルを読むこと
- JSON の入れ子の中の値を、型付きのカラムへ写すこと
- 別のパーティションのセグメントをまたいだコンパクション
- 書き込み中のセグメントの、異常終了後の復旧
