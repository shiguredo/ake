---
name: ake-js
description: "時雨堂のブラウザ向けストレージエンジン Ake の TypeScript ライブラリ @shiguredo/ake の機能 / API リファレンス。Store / Table / JsonTable の使い方、設定、データ型、JSON の取り込み、パーティション、コミットと失敗の通知、複数のタブからの利用、リテンションとファイルの回収、行の読み取りと削除、コンパクション、SQL の実行、DuckDB-Wasm からの読み出し、Parquet の対応範囲に関する質問時に使用。"
---

# ake-js

ブラウザ向けストレージエンジン Ake の TypeScript ライブラリ。Apache Parquet のデータファイルを Origin Private File System (OPFS) に、Apache Iceberg のメタデータとカタログを IndexedDB に保存する。

## 特徴

- ブラウザで動作する
  - WebAssembly により動作し、OPFS へ保存する
  - 圧縮と書き込みは SharedWorker の中で行い、メインスレッドの処理を妨げない
  - 同じストアを複数のタブから開ける。すべてのタブが、1 つのエンジンを共有する
- Apache Iceberg
  - Iceberg v3 のテーブルとして保存する。書き込みを受け付けた時刻やカラムの値でパーティションを分けられる
  - 一定間隔で自動的にスナップショットを公開する
  - 公開したデータだけをスナップショットに出す
  - スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
  - テーブルごとに最新のスナップショットだけを残す
- リテンション
  - データの保持期間をストア全体とテーブルごとに指定できる
  - 期限切れのパーティションを削除する
- 削除
  - 条件に一致する行を削除できる。削除した行は読み取りから除外される
  - 削除は Iceberg v3 の Deletion Vectors に記録し、データファイルは書き換えない
- Apache Parquet
  - Zstandard による圧縮に対応する
  - 保存したファイルは、変換せずに DuckDB-Wasm と DuckDB で読める
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- SQL
  - `Store.query()` で DuckDB-Wasm 互換 SQL の一部を実行できる
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
  - 削除した行の位置を、出力の行位置へ引き継ぐ
- 不完全なファイルを公開しない
  - Footer まで書き込んで同期した後に、確定済みの名前へ変更する

行の読み取りと絞り込みには `store.read()` または `store.readStream()` を使う。SQL による確認や集計には `store.query()` を使う。詳細は [sql.md](sql.md) を参照する。大規模な解析には DuckDB-Wasm を使う。Parquet の列を直接読むには `@shiguredo/ake/api` を使う。

## バージョン情報

| 項目 | 内容 |
| --- | --- |
| パッケージ名 | `@shiguredo/ake` |
| バージョン | 2026.1.0-canary.8 |
| ライセンス | Apache-2.0 |
| 対象のブラウザ | Google Chrome 最新版、Apple Safari 27 以降 |
| 使うブラウザの機能 | Origin Private File System (OPFS)、File System API、Storage API、IndexedDB、SharedWorker、Web Locks API |

Rust から使う場合は、`ake` クレートを使う (ake-rs スキル)。`ake` と `@shiguredo/ake` は、常に同じバージョンでリリースする。

## クイックスタート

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

## API

`@shiguredo/ake` は `Store`、`Table`、`JsonTable` と、エラー、判定関数、型を公開している。
ストアを開かずに確定済みの Parquet を読む API も、低レベル API である `@shiguredo/ake/api` から公開している。

```typescript
import {
  Store,
  Table,
  JsonTable,
  IcebergRestCatalogError,
  IcebergRestProtocolError,
  PartitionSpecMismatchError,
  PushStateResetRequiredError,
  RetentionShorterThanPartitionUnitError,
  SchemaMismatchError,
  S3ClientError,
  SnapshotOpenError,
  TableKindMismatchError,
  StoreEncryptionError,
  UnsupportedFormatError,
  UnpublishedSegmentsError,
  bearerAuth,
  isStoreRetentionConflictError,
  sigV4Auth,
} from "@shiguredo/ake";
import type {
  AuthRequest,
  BatchOf,
  CatalogDeleteFile,
  CatalogRecord,
  CatalogSnapshot,
  ColumnType,
  CompactionOptions,
  CompactionResult,
  ConflictRetryOptions,
  DroppedRows,
  FilterScalar,
  IcebergRestCatalogClientOptions,
  JsonColumn,
  JsonColumnType,
  JsonSchema,
  PartitionDefinition,
  PartitionInput,
  PartitionSpec,
  PartitionTransform,
  QueryOptions,
  QueryResult,
  ReadFilter,
  RequestAuth,
  RetentionOptions,
  RowOf,
  S3Addressing,
  S3Credentials,
  S3CredentialsProvider,
  S3ObjectClientOptions,
  Schema,
  SegmentInfo,
  Snapshot,
  SigV4AuthOptions,
  SigV4Credentials,
  StartupExpiryCandidates,
  StorePushOptions,
  StorePushResult,
  StorePushStateOptions,
  StorageFailure,
  StorageStatus,
  StoreOptions,
  TableRetentionOptions,
  UnsupportedOptions,
} from "@shiguredo/ake";
```

| API | 内容 |
| --- | --- |
| `Store.open(options)` | ストアを開く。保存先を `directory` で指定する。必要に応じて暗号化、リテンション、コンパクションを設定する |
| `Store.copyEncrypted(source, destination)` | 平文または暗号化済みのストアの最新版を、新しい鍵で別のストアに複製する |
| `store.retention` | 既定値を補ったデータの保持設定 |
| `store.startupExpiryCandidates` | ワーカーの起動時刻を基準に、最新のスナップショットで期限切れに見えるデータを集計した結果。パーティション数 `partitions`、ファイル数 `segments`、合計バイト数 `bytes` (`bigint`) を持つ |
| `store.compaction` | 既定値を補ったコンパクションの設定 |
| `store.unsupportedOptions` | サポート対象外の内部設定。通常は変更しない |
| `Store.destroy(directory)` | OPFS のディレクトリ、IndexedDB のカタログ、このディレクトリの送信状態を削除する。開いているストアがあるとリジェクトする。カタログとディレクトリの対応が合わない場合は、何も削除せずに失敗する |
| `Store.storageStatus()` | ストレージが永続化されているかどうかと、容量の見積もりを返す。ストアを開いていなくても呼べる |
| `store.openTable(name, schema, options?)` | スカラーカラムのテーブルを開く。`options` でパーティション (`partition`)、保持期間 (`retention`)、追加カラムの既定値 (`defaults`) を指定できる |
| `store.openJsonTable(name, schema, options?)` | JSON のテキストを行として取り込むテーブルを開く。`options` で時間単位のパーティション (`partition`) と保持期間 (`retention`) を指定できる |
| `store.push(options)` | ローカルのテーブルを S3 と Iceberg REST Catalog へ送信する。対象と接続先は API リファレンスを参照する。保存済みの状態が使えない場合は `PushStateResetRequiredError`、リモートのスキーマや partition spec がローカルと合わない場合は `SchemaMismatchError` になる |
| `store.resetPushState(options)` | 宛先の送信状態を消してリセットする。`StorePushStateOptions` として `table`、`namespace`、`remoteTable`、`storePath` と接続先の識別値 (`catalog.uri`、`catalog.warehouse`、`storage.endpoint`、`storage.region`) を渡す。認証情報と `conflictRetry` は使わない。次の送信は初回として扱われ、全ファイルを送信するため、リモートに行が残っていれば重複し得る |
| `store.alterPartition(name, partition)` | スカラーカラムのテーブルで、以後の追記に使う partition spec を変更し、その ID を返す |
| `store.commit()` | 自動コミットを待たずに、それまでに追加した行を公開する。期限切れの判定とファイルの回収も行う |
| `store.query(sql, options?)` | DuckDB-Wasm 互換 SQL の一部で、スカラーテーブルを読み、列指向の `QueryResult` を返す。JSON テーブルは未対応。詳細は [sql.md](sql.md) を参照する |
| `store.compact()` | 登録したテーブルの小さなファイルをまとめ、カタログを新しいスナップショットに切り替える。結果は `CompactionResult` で返す |
| `store.tables()` | カタログに登録されているテーブルの名前を返す |
| `store.snapshot(options?)` | 最新のスナップショットを取得する。`segments`、`records`、`getFile(segment)`、`getDeleteFile(deleteFile)`、`close()` を持つ。DuckDB-Wasm へ渡す場合など、Iceberg の構造を扱うときだけ使う |
| `store.withSnapshot(operation, options?)` | スナップショットを開いてコールバックへ渡し、終了時に必ず閉じる。コールバックが例外を投げても閉じる。`close()` の呼び忘れを避けたいときに使う |
| `store.read(table, options?)` | 公開済みの行から削除済みの行を除き、配列で返す。スカラーカラムのテーブルでは `options.where` で絞り込める |
| `store.readStream(table, options?)` | `read()` と同じ条件で 1 ファイルずつ読み込む。戻り値の `AsyncIterable` から 1 行ずつ取得できる |
| `store.deleteWhere(table, predicate)` | 述語に一致する行を削除し、削除した行数を返す。スカラーカラムのテーブルと、JSON テーブルの型付きカラムを対象にする |
| `store.onDropped` | 行を保存できずに捨てたときに `DroppedRows` (`table`、`rows`、`reason`) を受け取る関数を設定する |
| `store.onCommitError` | 自動コミットや自動コンパクションなどのバックグラウンド処理に失敗したときに呼ばれる関数を設定する。次の周期で再試行する |
| `store.lastCommitError` | 直近のバックグラウンド処理の失敗を表す `Error`。通知を設定しなくても確認でき、次にバックグラウンド処理が成功すると `undefined` に戻る |
| `store.onStorageError` | I/O に失敗したときに `StorageFailure` (`name`、`message`、`path`) を受け取る関数を設定する。容量不足では `name` が `QuotaExceededError` になる |
| `store.droppedRows` | 保存できずに捨てた行の数を返す |
| `store.close()` | ストアを閉じる。最後のタブは排他の解放を待つ。保存されていないデータは閉じる前に公開する |
| `isStoreRetentionConflictError(error)` | 共有エンジンが保持設定の競合を通知したエラーかどうかを判定する。ストアの設定不一致全般を判定する関数ではない |
| `table.append(row)` | 行を 1 つ追加する |
| `table.appendBatch(batch)` | カラム単位の値の並びとして、複数の行をまとめて追加する |
| `table.flush()` | メインスレッドに溜まっている行を、すぐにワーカーへ送る |
| `jsonTable.appendJson(text)` | JSON のテキスト 1 件を、1 行として追加する |
| `jsonTable.flush()` | メインスレッドに溜まっているテキストを、すぐにワーカーへ送る |

### テーブルの登録と追記

- `openTable()` と `openJsonTable()` は、指定したテーブルがなければ作成する。登録が成功すると Promise が解決する。失敗した場合は、次のエラーを `instanceof` で判別できる
  - `TableKindMismatchError`: 同じ名前をスカラーカラムのテーブルと JSON テーブルの両方に使おうとした。スキーマや partition spec の照合より先に判定する
  - `SchemaMismatchError`: カタログ、共有エンジン、または初回の公開前に復旧した未公開セグメントのスキーマと互換性がない。NULL を許容しない追加カラムの既定値が無い場合と、JSON テーブルの Shredding の構成が違う場合を含む
  - `PartitionSpecMismatchError`: 指定したパーティションの分け方が現在の partition spec と一致しない
  - `RetentionShorterThanPartitionUnitError`: 保持期間が時間 transform の単位より短い。`table`、`maxAgeMs`、`unitMs` を持つ
  - `UnsupportedFormatError`: カタログの Iceberg メタデータが v3 ではない
- `append()`、`appendBatch()`、`appendJson()` は、応答を待たない
- 引数の検証は呼び出し時に同期的に行う。スキーマに合わない行、INT32 の範囲外の値、INT64 への number、NULL を許容しないカラムの欠落は例外になり、行は追加されない。`appendJson()` に文字列以外を渡した場合も例外になる
- ワーカーへ送った後に保存できなかった行は `store.onDropped` で知らされる。捨てた理由には、完了していない書き込みが上限を超えたこと、I/O の失敗でセグメントを破棄したこと、JSON をテキストから行にできなかったことがある
- ストアを閉じ始めた後は、取得済みのテーブルにも追記できない
- `openTable()` では既存のスキーマの末尾にカラムを追加できる。既存の行には `options.defaults` で指定した既定値が入り、省略すると NULL になる。NULL を許容しない追加カラムには既定値が必要である。JSON テーブルのスキーマは変更できない
- 未公開のスキーマ変更がある間に同じテーブルを `openTable()` で登録し直すと、以前に指定した既定値を引き継ぐ。2 回目の登録で既定値を省略しても、commit 時の書き直しに必要な既定値は失われない
- 別のタブが spec やスキーマを公開した後に履歴を取り込むと、`openTable()` の登録はカタログの定義に合わせ直る
  - spec だけの変更なら `Table` はそのまま使える。エンジンが現在の spec で追記する。`openTable()` を呼び直す場合は、現在の spec を `partition` に指定する
  - スキーマを広げた後に古い `Table` へ追記した行は、追加したカラムの値が無いためワーカーが拒否し、`store.onDropped` で通知する。別のタブが広げたスキーマを取り込んだときに、古い `Table` に溜まっていた未送信の行も、置き換えるときに送られて捨てられることがある
  - このタブが `openTable()` でスキーマを広げる場合、呼び出す前に古い `Table` へ溜めていた行は、追加したカラムを既定値で埋めて保持する
  - カタログへの初回の公開前でも、別のタブが登録したテーブルにカラムを追加できる。この場合も NULL を許容しない追加カラムには既定値が必要である。未公開のセグメントはコミット時に新しいスキーマで書き直す

### スナップショット

- `snapshot()` が返す `CatalogSnapshot` は、`segments` (カタログが参照するファイルの一覧) と、`records` (テーブル名ごとのカタログレコード)、`getFile(segment)` (`File` を返す)、`getDeleteFile(deleteFile)` (削除ベクターの Puffin の `File` を返す)、`close()` を持つ
- `getFile()` には同じスナップショットの `segments` の要素をそのまま渡す。ファイルを使い終えてから `await snapshot.close()` で閉じるか、`store.withSnapshot()` を使う。閉じた後はファイルが回収されることがある
- スナップショットを開いたまま同じストアで `commit()`、`compact()`、`deleteWhere()`、`alterPartition()` を呼ぶと `SnapshotOpenError` になる。`openTable()` と `openJsonTable()` で `retention` を指定した場合も同様である。バックグラウンド処理は次の周期に回す
- `SegmentInfo` の `id` は同じストアを開いている間の識別子である。`path` はストアからの相対パスである。`sequence`、`lastSequence`、`bytes`、`rows` は `bigint` であり、行数が分からないときの `rows` は `undefined` になる
- `partitionSpecId` はセグメントが使った partition spec の ID、`partitionName` はパーティションのディレクトリ名である。複数フィールドでは各要素を `.` で結合し、spec 1 以降は `v<specId>_` の接頭辞が付く
- `partitionIsTime` は時間 transform を含むかどうかを表す。`partitionStartMs` は区間の開始時刻 (エポックミリ秒) で、時間 transform がなければ 0 になる
- 単一の値 transform では `partitionIdentity` (`bigint`)、`partitionStringIdentity` (`string`)、`partitionBucket` (`number`)、`partitionVoid` (`true`)、`partitionNull` (`true`) のいずれかで値を確認できる

## Parquet の暗号化 (試験的な機能)

- `Store.open({ directory, encryption: key })` で、全カラムと Footer を AES-256-GCM で暗号化する。`key` は安全な乱数から作った 32 バイトの `Uint8Array` である。Ake は鍵を保存しない。開くたびに同じ鍵を渡す。鍵をログや平文のストレージに残さない。鍵を失う前に、アプリケーションで復旧手段を用意する
- Iceberg のメタデータと削除ベクターは平文である。テーブル名、スキーマ、パーティション値、行数、ファイルサイズは隠せない。機密情報を `identity` のパーティション値に使わない。カラム統計をカタログに保存しないため、その統計を使って `where` の条件に合わないファイルを読み飛ばすことはできない
- `read()`、`readStream()`、`deleteWhere()` は自動で復号する。`snapshot()` の `getFile()` は保存した暗号文を返す。`snapshot({ decrypt: true })` または `withSnapshot(operation, { decrypt: true })` では復号した `File` を返すが、`segment.bytes` は暗号文のサイズのままである。どちらでも `getFile()` は削除ベクターを適用しない
- 鍵の省略、鍵の不一致、検証値の破損、平文の `.parquet` があるストアへの後付けは `StoreEncryptionError` で失敗する
- 書き込みは、ローグループが届くたびにページを暗号化して保存する。セグメント全体をメモリに保持しない。復号は 1 ファイル単位で行う
- 平文のストアを暗号化したり、鍵を更新したりするときは、全タブで書き込みを止め、スナップショットを閉じて `commit()` と `close()` の完了を待つ。`await Store.copyEncrypted({ directory: "logs" }, { directory: "logs_v2", encryption: newKey })` で未使用の名前に複製する。移行元も暗号化済みなら第 1 引数にも `encryption: currentKey` を指定する
- 複製するのは全テーブルの公開済みの最新版である。スキーマ、パーティションの履歴、行 ID、削除位置、テーブルごとの保持期間は引き継ぐが、過去のスナップショットと未公開の変更は複製しない。ストア全体の設定は改めて指定する。元のストアは残る。新しい鍵でデータを確認してから保存先を切り替える。既存の移行先を指定しても失敗するので、失敗時に無条件で `Store.destroy()` を呼ばない。移行元のカタログが古い版の Ake で作られていた場合は失敗するので、`Store.open()` で 1 回開いて更新し (暗号化したストアなら現在の鍵を渡す)、`close()` してから移行し直す

## 名前の制約

ディレクトリとテーブルの名前には、1 バイト以上 64 バイト以下の ASCII 英数字、`_`、`-` だけを使えます。

カラム名には空文字列と、予約名の `partition_ms`、`partition_start_ms`、`_ake_partition_start`、`_row_id`、`_last_updated_sequence_number` を使えません (大文字小文字を区別しない)。`partition_ms` と `partition_start_ms` は、以前の Hive 形式のパスを DuckDB の `hive_partitioning` で読むときに現れる名前です。`_row_id` と `_last_updated_sequence_number` は Iceberg v3 の行リネージ用のカラムです。データファイルには、ユーザーのカラムの後ろに `_ake_partition_start` (timestamp) のカラムが入ります。

## パーティション

`openTable()` の `options.partition` には、単一のフィールドか、1 個以上 32 個以下のフィールドの配列を指定します。配列の順序も partition spec の一部です。省略すると `"hour"` になります。

```typescript
// 受け付けた日と、セッション ID から求めた 16 通りのバケットで分ける
const logs = await store.openTable(
  "session_logs",
  { session_id: "int64", message: "string" },
  { partition: ["day", { column: "session_id", transform: "bucket[16]" }] },
);
logs.append({ session_id: 42n, message: "connected" });
```

- 時間 transform は `"hour"`、`"day"`、`"month"` のいずれか 1 個まで。行の時刻ではなく、書き込みを受け付けた時刻 (UTC) を使うため、`column` は指定しない
- 値 transform は `{ column, transform }` で指定する。`"identity"` は `int64` と `string`、`"bucket[N]"` と `"void"` は `int64` に使える。`N` は先頭に 0 を付けない 1 以上 2147483647 以下の整数である
- 同じ `column` と `transform` の組は重複できない。カラムの値が NULL の場合、そのフィールドだけが NULL になり、ほかのフィールドでは通常どおり分ける
- `openJsonTable()` では時間 transform を 1 個だけ指定できる。値 transform と `alterPartition()` は使えない

`store.alterPartition(name, partition)` は書き込み中のセグメントを確定してから、新しい分け方に切り替えます。過去のファイルは書き換えず、作成時の spec で読めます。過去と同じ spec を指定すると元の ID を再利用します。変更履歴は次のコミットで公開します。別のタブに未公開の変更がある場合は `PartitionSpecMismatchError` になります。

## リテンション

データの保持期間は既定で 30 日です。`retention.maxAgeMs` はミリ秒単位の正の安全な整数で指定します。`false` や `0` で無効にはできません。データの保持期間にかかわらず、スナップショットはテーブルごとに最新の 1 件だけを残します。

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

ストア全体の保持期間は保存されないため、次回も 7 日にするには `Store.open()` で再指定します。テーブルごとの保持期間はカタログに保存され、再起動後にまだ開いていないテーブルにも適用されます。

| `openTable()` / `openJsonTable()` の指定 | テーブルの保持期間 |
| --- | --- |
| `retention` を省略 | 保存済みの期間を維持する。個別指定がなければストア全体の期間を使う |
| `retention: { maxAgeMs: ... }` | 指定した期間を保存する |
| `retention: {}` | 個別指定を解除し、ストア全体の期間に戻す |

`Store.open()` で `retention.maxAgeMs` を明示した場合だけ、その期間が上限になります。省略すれば 30 日を超える期間もテーブルごとに指定できます。保存済みの期間が新しい上限を超えると、`Store.open()` は `RangeError` で失敗します。上限を省略して開き直し、該当するテーブルの期間を短くするか、個別指定を解除してから上限を設定してください。

保持期間は、書き込みを受け付けた区間 (パーティション) の終わりから数えます。既定では 1 時間ごとに区切るため、10:15 と 10:55 の書き込みはどちらも 11:00 から数えます。

- 保持期間の下限は `"hour"` では 1 時間、`"day"` では 1 日、`"month"` では 28 日。テーブルを開くときは過去の spec も含めて検証する
- 時間と値を組み合わせたパーティションにも保持期間が適用される。値だけで分けたパーティションは期限切れにならない
- 起動時点で期限切れに見えるデータは `store.startupExpiryCandidates` で確認できる。ワーカーの起動後、テーブルの保持期間と同じ時間が経過するまでは期限切れとして削除しない。読み取り中のファイルも読み取りが終わるまで削除しない

`Store.open()` の `retention.maxBytes` では、ストア全体で保持するデータファイルと Puffin (削除ベクター) の合計サイズの上限をバイト単位の正の安全な整数で指定します。`maxBytes` はカタログに保存しないため、ストアを開くたびに指定します。省略すると容量による削除をしません。テーブルごとには指定できず、`openTable()` / `openJsonTable()` の `retention` に指定すると `TypeError` になります。上限を超えると、全テーブルの古い完了済みの時間ウィンドウを 1 回の保守で 1 つ落とします。起動直後の猶予は時間による期限切れにだけ適用し、容量による削除は待ちません。

## コンパクション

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

手動では `automatic` や `minFileCount` にかかわらず 2 個からまとめられます。対象のテーブルを開き、読み取り中のスナップショットを閉じてから、追加した行を公開します。未公開のセグメントが残っていると `UnpublishedSegmentsError` になります。

```typescript
await store.commit();
const { compacted, replaced, path } = await store.compact();
```

- `automatic` の既定値は `true`。`minFileCount` は 2 以上 4294967295 以下の整数で指定する。ストア全体のファイル数ではなく、同じパーティション内で一度にまとめられる組ごとに判定する
- `targetFileSizeBytes` は自動と手動で共通。1 MiB 以上 128 MiB 以下の値をバイト単位の整数で指定する。追記時のファイルサイズの上限にもなる
- 一度にまとめるのは、同じパーティション内でスキーマが同じ、合計サイズが目標サイズ以下の連番のファイル 1 組。行 ID を復元できない古いカタログのテーブルは対象から外す
- `CompactionResult` の `compacted` は出力ファイル数、`replaced` は置き換えたファイル数、`path` は出力先を表す。ほかの組もまとめたい場合は `compacted` が 0 になるまで繰り返す。書き換えがなければ `path` は `undefined` になる
- 削除した行の位置は出力へ引き継ぐ。元のファイルは、どのスナップショットからも参照されなくなり、読み取りが終わってから削除する

## 行の読み取り

このストアで開いたテーブルの公開済みの行を読みます。直前に追記した行も含める場合は、先に `await store.commit()` を呼びます。

```typescript
// クイックスタートの rtc_stats を開いた状態で、受信パケット数で絞り込む
const rows = await store.read("rtc_stats", {
  where: { column: "packets_received", op: "gte", value: 1000n },
});

// 行数が多い場合は、全行を配列にせず 1 行ずつ処理する
for await (const row of store.readStream("rtc_stats", {
  where: { column: "jitter", op: "notNull" },
})) {
  console.log(row["kind"], row["jitter"]);
}
```

- スカラーカラムのテーブルでは、カタログに公開済みのユーザー定義カラムを返す。`where` に `ReadFilter` を渡すと、統計から一致する行がないと分かるファイルは読まない
  - 比較には `eq`、`lt`、`lte`、`gt`、`gte` を使う。`value` はカラムの型に合わせる。`int64` には `bigint` を渡す
  - NULL の判定には `isNull`、`notNull` を使い、`value` は指定しない。条件は `{ and: [...] }`、`{ or: [...] }`、`{ not: ... }` で組み合わせられる
- JSON テーブルでは、型付きカラムではなく、payload を `JSON.parse()` したオブジェクトを返す。JavaScript の安全な整数の範囲を超える値は読み取り時に丸められることがある。`where` を指定すると `RangeError` になる
- `readStream()` は反復中にスナップショットを保持し、`for await` を抜けると閉じる。ループ内で同じストアの `commit()` や `deleteWhere()` を呼ばない

## 行の削除

`store.deleteWhere(table, predicate)` は、述語に一致する行を削除し、削除した行数を返します。述語には、スカラーカラムのテーブルではユーザーが定義したカラム、JSON テーブルでは型付きのカラムだけを渡します。

```typescript
const deleted = await store.deleteWhere("rtc_stats", (row) => row["kind"] === "audio");
```

- 削除は行の位置を Puffin の Deletion Vectors に記録する。データファイルは書き換えない
- `read()`、`readStream()`、削除 manifest を解釈する Iceberg の読み取りでは削除した行を除外する。`snapshot.getFile()` で取得した Parquet を直接読むと、削除済みの行も含まれる
- 現在のカタログが参照するデータファイルを読む。1 ファイルあたり 100 万行、128 MiB を超えるファイルは対象にできない

## データ型

末尾に `?` を付けると、NULL を許容するカラムになります。

`store.openTable()` で使えるデータ型は次のとおりです。

| データ型 | Parquet の型 | JavaScript の値 |
| --- | --- | --- |
| `boolean` | BOOLEAN | `boolean` |
| `int32` | INT32 | `number` |
| `int64` | INT64 | `bigint` |
| `float32` | FLOAT | `number` |
| `float64` | DOUBLE | `number` |
| `binary` | BYTE_ARRAY | `Uint8Array` |
| `string` | BYTE_ARRAY (STRING) | `string` |

時刻はスカラー API の型にはない。時刻は `openJsonTable()` の型付きカラムとして保存する。

`store.openJsonTable()` の型付きのカラムで使えるデータ型は次のとおりです。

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
- VARIANT は、`store.openJsonTable()` の `payload` のカラムで使う。Variant Binary Encoding で書く。`openJsonTable()` の `shredded` に指定したトップレベルのスカラーカラムは、Shredding して `typed_value` に書く
- TIMESTAMP と VARIANT は、DuckDB 2.0.1 と DuckDB-Wasm で読めることを確認している
- `store.openTable()` では、TIMESTAMP と VARIANT をまだ指定できない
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

- 追加した行はいったんメモリに保持し、およそ 5 秒ごとに自動で保存する。すぐに読み取りたい場合は、`flush()` でワーカーへ送るだけでなく、`await store.commit()` で公開を待つ
  - 自動コミット、期限切れ判定、ファイル回収、自動コンパクションの周期は共通。`unsupportedOptions.backgroundTaskIntervalMs` の既定値は 5000 ミリ秒で、1 以上 2147483647 以下の整数を受け付ける。変更はサポート対象外である
- コミットが成功すると、対象の行が一度は Parquet ファイルとして公開されたことが分かる
  - I/O の失敗で行が失われた場合はコミットに失敗する
  - カタログへの公開に失敗したデータは、同じセッションの次のコミットで再試行する。ストアを閉じたときや再起動したときに削除されることがある
- 次の場合は行を保存できなかった理由を通知する
  - 完了していない書き込みが上限を超えた場合
  - I/O の失敗でセグメントを破棄した場合
  - JSON のテキストを行にできなかった場合。同じときに追加した他のテキストは保存される
- 同じタブで同じストアを二重に開くことはできない。複数のタブから同じディレクトリを開くと、すべてのタブが 1 つのエンジンを共有する
  - 共有するのは、同じスクリプト版のタブどうしだけである。アプリを更新した直後など、別の版のワーカーがストアを開いている間は、新しい版からは開けない
  - コミットの対象は、ワーカーがその時点までに受け取った行。ほかのタブからまだ送信されていない行は含まない
  - `retention`、`compaction`、`unsupportedOptions` の設定をすべてのタブでそろえる。ストアの保持期間を省略した場合と 30 日を明示した場合は、上限の扱いが異なるため共有できない。設定を変えるときは、すべてのタブでストアを閉じてから開き直す
  - 同じ名前のテーブルに互換性のない定義を指定すると、登録に失敗する
  - I/O の失敗でセグメントを破棄した場合は、開いているすべてのタブに通知する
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
  - `Store.storageStatus()` はオリジン全体の永続化の有無 (`persisted`)、使用量 (`usageBytes`)、容量の上限 (`quotaBytes`) を返す。ブラウザが容量の見積もりを返さない場合は `undefined` になる
- スキーマ
  - 登録したスキーマは Iceberg のメタデータとして保存する。ストアを開くたびに、`openTable()` か `openJsonTable()` で登録する
  - Iceberg は field ID でカラムを識別する。既存のカラムの型の変更、削除、並べ替えはできない。スカラーカラムのテーブルでは末尾への追加だけができる

## 低レベル API (`@shiguredo/ake/api`)

公開しているのは、Iceberg の可視性を変えない API だけである。

- `readParquetFooter`、`readParquetColumns`、`readParquetVariants`、`numRows`: ストアを開かずに、確定済みの Parquet を読む
- `buildIcebergTable`、`buildIcebergJsonTable`、`exportIceberg`、`writeIcebergTable`: スナップショットから Iceberg のメタデータを組み立て、書き出す。`exportIceberg` の `files` は version-hint.text も含む
- `wasmUrl`、`loadWasm`、`initWasm`: Wasm の読み込み。Node.js など `fetch` が `file://` を読めない環境で使う

低レベル `Store`、エンジン、OPFS、IndexedDB のカタログを直接操作する API は公開していない。これらは Store の可視性、リテンション、コンパクションの前提を壊し得るためである。通常の読み書きは `@shiguredo/ake` の `Store` を使う。

`buildIcebergTable`、`buildIcebergJsonTable`、`exportIceberg` の `options.snapshot` には `store.snapshot()` の戻り値をそのまま渡す。空のテーブルでも `records` に対象テーブルのカタログレコードが必要である。`schema` または `jsonSchema` には、その版のカラムの順序、名前、型、NULL を許容するかどうかが一致する定義を指定する。field ID はカタログから取得する。

複数の spec がある場合は `partitions` に ID 順の履歴を、`defaultSpecId` に現在の ID を指定する。`defaultSpecId` を省略すると履歴の最後の spec が使われる。削除ベクターの情報は `deleteFiles` で渡す。暗号化したストアの復号済みスナップショットは `TypeError` になる。一方、`readParquetColumns` などの Parquet 読み取り関数は暗号文を直接読めないので、`decrypt: true` で復号した `File` を渡す。`IcebergCatalog` や `openCatalog` は内部実装である。

リモートの manifest list を `previousManifests` で引き継ぐ場合は、その partition spec の field ID を `partitionFieldIds` に指定する。リモートの manifest list には partition field ID が含まれないため、指定を省略すると失敗する。対象は単一の partition spec のテーブルに限る。ローカルの `manifestsJson` をそのまま渡す場合は、エントリーに ID が含まれるため省略できる。

## DuckDB-Wasm の Iceberg 拡張を利用する

以下は平文の例である。暗号化した Parquet をそのまま渡すときは、DuckDB に `PRAGMA add_parquet_key` で鍵を登録し、`iceberg_scan` に `encryption_config = {footer_key: '登録名'}` を渡す。鍵の値を SQL に直接埋め込まない。`count(*)` は鍵がなくても行数を返せる場合があるため、復号の確認にはカラムの値を使う。DuckDB v2.0.1 で `opfs://` を読む場合は、`LOAD iceberg` の後に `SET iceberg_enable_manifest_cache = false` を実行する。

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
  // 追記や spec の変更で分かれた manifest と削除 manifest をすべて登録する
  const manifests = record.manifestBytesByPath ?? { [record.manifestPath]: record.manifestBytes };
  for (const [path, bytes] of Object.entries(manifests)) {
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
  try {
    await connection.query("LOAD iceberg");
    const result = await connection.query(
      `SELECT kind, count(*) AS rows
       FROM iceberg_scan('${record.tablePath}')
       GROUP BY kind`,
    );
    console.log(result.toArray());
  } finally {
    await connection.close();
  }
} finally {
  await snapshot.close();
}
```

`version-hint.text` は Iceberg の仕様ではなく、HadoopCatalog の慣習を DuckDB がカタログなしの読み取りで受け入れているものである。Ake はカタログに繋げない読み手のために、このファイルをカタログレコードに含める。中身は版番号だけで、改行を含めない。DuckDB は内容をトリムせずに使うためである。

hint を登録しておけば、`iceberg_scan()` に `version` を指定しなくても最新版を読める。

Iceberg のメタデータにはテーブルのスキーマが含まれるため、データファイルごとのスキーマの違いは意識しません。

スナップショットは取得した時点の一覧です。コンパクションやリテンションの後は、最新の一覧を取り直してください。

## Ake 自身で列を読む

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
  - `columns` の各要素は `fieldId`、`statistics`、Shredding した VARIANT の `shredding` (`{ name, type }` の並び) を持つ。`statistics` は `compressedBytes`、`numValues`、`nullCount`、`minValue`、`maxValue` を読める。`minValue` と `maxValue` は Parquet の PLAIN エンコードのバイト列である
- `numRows(source)` は行数だけを返す
- `readParquetColumns(source, options)` は指定した列だけを返す。`columns` を省略するとすべての列を読むが、VARIANT のカラムがある場合は `unsupportedColumn` になる。混在する場合は VARIANT 以外の列名を `columns` に指定する
- `readParquetVariants(source, options)` は VARIANT のカラムを、行ごとの JSON のテキストとして返す
- `values` は型ごとの配列である。`timestamp` は UTC マイクロ秒の `BigInt64Array`、`boolean` は 0/1 の `Uint8Array`。`timestampToDate(microseconds)` はマイクロ秒をミリ秒に切り捨てて `Date` に変換する
- 列の読み取りの既定の上限は `maxRows` が 100 万行、`maxBytes` が 128 MiB、`maxDecodedBytes` が 256 MiB、`maxPageBytes` と `maxFooterBytes` がそれぞれ 16 MiB。`maxRows` は行グループの境界で打ち切る。`truncated` で打ち切りを判別できる
- 読み取りの対象は Ake が書いた形式の Parquet である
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
