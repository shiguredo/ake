---
name: ake-js
description: "時雨堂の追記専用ストレージエンジン Ake のブラウザ向けライブラリ @shiguredo/ake の機能 / API リファレンス。ブラウザの Origin Private File System (OPFS) へ Apache Parquet のファイルとしてデータを保存する。Store / Table / JsonTable の使い方、設定、データ型、JSON の取り込み、コミットと失敗の通知、複数のタブからの利用、リテンション、コンパクション、DuckDB-Wasm からの読み出し、Parquet の対応範囲に関する質問時に使用。"
---

# ake-js

ブラウザで動作する追記専用のストレージエンジン Ake の、ブラウザ向けの TypeScript ライブラリ。データを Apache Parquet のファイルとして、Origin Private File System (OPFS) へ保存する。

## 特徴

- ブラウザで動作する
  - WebAssembly により動作し、OPFS へ保存する
  - 圧縮と書き込みは SharedWorker の中で行い、メインスレッドの処理を妨げない
  - 同じストアを複数のタブから開ける。すべてのタブが、1 つのエンジンを共有する
- Apache Iceberg
  - Iceberg v3 のテーブルとして保存する (v2 以前には対応しない)。field ID と identity partition を持つ
  - 一定間隔で自動的にスナップショットを公開する
  - カタログを可視性の正本とし、未公開のデータをスナップショットに出さない
  - スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
  - 古いカタログバージョンを期限切れにし、参照されなくなったデータを削除する
- リテンション
  - 指定した期間を過ぎたパーティションを、まとめてドロップする (行単位の削除ではない)
- 追記専用
  - 行の更新と行単位の削除は行わない (リテンションのドロップを除く)
- Apache Parquet
  - Zstandard による圧縮に対応する
  - 保存したファイルは、変換せずに DuckDB-Wasm と DuckDB で読める
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- コンパクション
  - 小さなファイルを、行を変えずに 1 つのファイルへまとめて書き直す
- 不完全なファイルを公開しない
  - Footer まで書き込んで同期した後に、確定済みの名前へ変更する

検索や集計の機能は持たない。列の読み出しは `@shiguredo/ake/api` で行える。保存したファイルは、DuckDB-Wasm、DuckDB、DuckLake で読むことを想定している。

## バージョン情報

| 項目 | 内容 |
| --- | --- |
| パッケージ名 | `@shiguredo/ake` |
| バージョン | 2026.1.0-canary.5 |
| ライセンス | Apache-2.0 |
| 対象のブラウザ | Google Chrome 最新版、Apple Safari 27 以降 |
| 使うブラウザの機能 | Origin Private File System (OPFS)、File System API、SharedWorker、Web Locks API |

Rust から使う場合は、`ake` クレートを使う (`skills/ake-rs/SKILL.md`)。`ake` と `@shiguredo/ake` は、常に同じバージョンでリリースする。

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
  SchemaMismatchError,
  SnapshotOpenError,
  SnapshotVersionNotFoundError,
  UnsupportedIcebergFormatError,
  UnpublishedSegmentsError,
  isStoreRetentionConflictError,
} from "@shiguredo/ake";
import type {
  BatchOf,
  CatalogRecord,
  ColumnType,
  CompactionResult,
  DroppedRows,
  IcebergSnapshot,
  JsonColumn,
  JsonColumnType,
  JsonSchema,
  RetentionDrop,
  RetentionDropFailed,
  RetentionOptions,
  RowOf,
  Schema,
  SegmentInfo,
  Snapshot,
  StartupExpiryCandidates,
  StorageStatus,
  StoreOptions,
} from "@shiguredo/ake";
```

| API | 内容 |
| --- | --- |
| `Store.open(options)` | Iceberg のストアを開く。`autoCommitIntervalMs`、`autoCompactMinSegments`、`snapshotRetentionCount`、`partitionMs`、`retention` を指定できる。`Promise<Store>` を返す |
| `Store.destroy(directory, catalogName?)` | OPFS のディレクトリと IndexedDB のカタログを削除する。開いているストアがあるとリジェクトする |
| `Store.storageStatus()` | ストレージが永続化されているかどうかと、容量の見積もりを返す。ストアを開いていなくても呼べる |
| `store.table(name, schema)` | 型付きのカラムを持つテーブルを取得する。初めての名前なら作り、登録が成功してから解決する。保持期間は `Store.open()` の `retention` で指定する |
| `store.jsonTable(name, schema)` | JSON のテキストを行として取り込むテーブルを取得する。登録が成功してから解決する |
| `store.commit()` | それまでに追加した行を公開する。`autoCommitIntervalMs` の期限が来る前でも公開できる。`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする |
| `store.compact()` | 登録しているテーブルの小さなファイルをまとめ、カタログを新しいスナップショットに切り替える。1 回でまとめられる範囲を 1 つ書き換えるため、残っていれば繰り返し呼ぶ。未公開のセグメントがあると `UnpublishedSegmentsError`、`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする |
| `store.tables()` | カタログに登録されているテーブルの名前を返す |
| `store.versions(table)` | カタログに保持している、指定したテーブルのバージョンを古い順に返す |
| `store.snapshot(version?)` | スナップショットを取得する。`version` を指定すると、保持しているそのバージョンのスナップショットを返し、保持していなければ `SnapshotVersionNotFoundError` になる。`segments`、`records`、`getFile(segment)`、`close()` を持つ |
| `store.onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `store.onCommitError` | 自動コミットに失敗したときに呼ばれる関数を設定する。失敗したデータは次の周期で再試行する |
| `store.onStorageError` | ストレージの I/O に失敗したときに呼ばれる関数を設定する。容量不足は `name` が `QuotaExceededError` になる |
| `store.onRetentionDrop` | 期限切れのパーティションをドロップしたときに呼ばれる関数を設定する |
| `store.onRetentionDropFailed` | ドロップに失敗したときに呼ばれる関数を設定する |
| `store.startupExpiryCandidates` | 起動時に期限切れに見えたデータの概要を返す |
| `store.retention` | エンジンが実際に使っている保持期間を返す |
| `store.droppedRows` | 保存できずに捨てた行の数を返す |
| `store.close()` | ストアを閉じる。最後のタブは排他の解放を待つ。保存されていないデータは閉じる前に公開する |
| `isStoreRetentionConflictError(error)` | エラーが、既に開いているストアとの保持期間の不一致を表すかどうかを返す |
| `SnapshotOpenError` / `UnpublishedSegmentsError` / `SnapshotVersionNotFoundError` / `SchemaMismatchError` / `UnsupportedIcebergFormatError` | 呼び出し側が判別できるエラーである。`instanceof` で判定する。`UnsupportedIcebergFormatError` は、カタログの metadata.json が v3 ではないことを表す |
| `table.append(row)` | 行を 1 つ追加する |
| `table.appendBatch(batch)` | カラム単位の値の並びとして、複数の行をまとめて追加する |
| `table.flush()` | メインスレッドに溜まっている行を、すぐにワーカーへ送る |
| `jsonTable.appendJson(text)` | JSON のテキスト 1 件を、1 行として追加する |
| `jsonTable.flush()` | メインスレッドに溜まっているテキストを、すぐにワーカーへ送る |

- `append()`、`appendBatch()`、`appendJson()` は、応答を待たない
- 引数の検証は呼び出し時に同期的に行う。スキーマに合わない行、INT32 の範囲外の値、INT64 への number、NULL を許容しないカラムの欠落は例外になり、行は追加されない。`appendJson()` に文字列以外を渡した場合も例外になる
- ワーカーへ送った後に保存できなかった行は `store.onDropped` で知らされる。捨てた理由には、完了していない書き込みが上限を超えたこと、I/O の失敗でセグメントを破棄したこと、JSON をテキストから行にできなかったことがある
- 同じエンジンで登録済みの名前は、カラムの順序と種別を含めて定義が一致するときだけ取得できる。元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない
- テーブルの作成に失敗した場合、`table()` と `jsonTable()` が返した Promise がリジェクトする
- `snapshot()` が返す `IcebergSnapshot` は、`segments` (カタログが参照するファイルの一覧) と、`records` (テーブル名ごとのカタログレコード)、`getFile(segment)` (`File` を返す)、`close()` を持つ
- スナップショットは、取得したときに開いていたストアに属する。`getFile()` には、その一覧で得たセグメントをそのまま渡す。返された `File` は固定されないため、コンパクションやリテンションで読めなくなったときは一覧を取り直す
- `SegmentInfo` の `id` は同じストアを開いている間の識別子である。ストアを作り直すと再利用されることがある。`partitionMs` はパーティションの幅 (ミリ秒)、`partitionStartMs` はパーティションの開始時刻をエポックミリ秒で表す。`sequence`、`lastSequence`、`bytes`、`rows` は `bigint` である。過去の起動で書き込んだファイルの `rows` は `undefined` になる
- `CompactionResult` は、`compacted` (書き直してできたファイルの数) と `replaced` (置き換えた元のファイルの数) を持つ
- `StorageStatus` は、`persisted`、`usageBytes`、`quotaBytes` を持つ。値はオリジン全体のものである。容量は、ブラウザが返さない場合に `undefined` になる

## 設定

`Store.open()` には次の設定を渡せます。`directory` 以外は省略できます。

| 設定 | 既定値 | 内容 |
| --- | --- | --- |
| `directory` | なし | OPFS の直下に作る、ストアのディレクトリの名前 |
| `catalogName` | `ake-<directory>` | IndexedDB に作る Iceberg カタログの名前 |
| `autoCommitIntervalMs` | `5000` | 自動コミットの間隔 (ミリ秒)。0 以下で無効 |
| `autoCompactMinSegments` | `12` | 自動コンパクションを始めるセグメント数。0 以下で無効 |
| `snapshotRetentionCount` | `2` | 保持するカタログバージョンの数。1 以上の安全な整数を指定する。1 未満は `RangeError` になる。古いバージョンは期限切れになる |
| `partitionMs` | `3_600_000` | パーティションの幅 (ミリ秒)。正の安全な整数。保存形式 (Hive のパス) に入るため、既存のストアと違う幅では開けない。同じストアを開くタブは、すべて同じ値を指定する |
| `retention.maxAgeMs` | なし | テーブルごとに指定しなかったときの保持期間。単位はミリ秒。`partitionMs` 以上の安全な整数を指定する |
| `retention.tableMaxAgeMs` | なし | テーブル名ごとの保持期間 (ミリ秒)。`partitionMs` 以上であり、`maxAgeMs` がある場合はそれ以下でなければならない |
| `retention: false` | なし | リテンションなしを明示する。空のオブジェクトも同じ扱いである |

パーティションの幅はストアを開くときに確定します。設定は保存されないため、開くたびに指定します。既存のストアと違う幅では開けません。同じストアを複数のタブから開く場合は、すべてのタブで同じ値を指定します。保持期間はストアを開くときに確定し、設定は保存されません。2 つ目のタブが省略した場合は最初のタブの値を使い、明示的に違う値を指定した場合はリジェクトします。2 つ目のタブが別の値を指定したことは、`isStoreRetentionConflictError` で判別できます。

ディレクトリとテーブルの名前には、1 バイト以上 64 バイト以下の ASCII 英数字、`_`、`-` だけを使えます。

カラム名には `partition_ms`、`partition_start_ms`、`_ake_partition_start_ms` を使えません (大文字小文字を区別しない)。パーティションの列として予約されているためです。データファイルには、ユーザーのカラムの後ろに `_ake_partition_start_ms` (INT64) のカラムが入ります。

## リテンション

指定した期間を過ぎたパーティションを、まとめてドロップします。行を 1 つずつ削除することはしません。

リテンションは低レベル API (`@shiguredo/ake/api`) の `Store` でだけ使えます。Iceberg のストア
(`@shiguredo/ake`) では、パーティションの削除が保持している過去のスナップショットのファイルも
消してしまうため、`retention` を指定すると `RangeError` でリジェクトします。

```typescript
import { Store } from "@shiguredo/ake/api";

const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 60 * 60 * 1000,
    tableMaxAgeMs: {
      debug_logs: 24 * 60 * 60 * 1000,
    },
  },
});

const debugLogs = await store.table("debug_logs", {
  timestamp_ms: "float64",
  message: "string",
});
debugLogs.append({ timestamp_ms: Date.now(), message: "started" });
await store.commit();

store.onRetentionDrop = (drop) => {
  console.log(drop.table, drop.segments, drop.bytes);
};
store.onRetentionDropFailed = (failed) => {
  console.log(failed.table, failed.segments, failed.bytes);
};
```

- 保持期間は、ストアを開くときに確定する。開いた後に変えることはできない
- 保持期間は、パーティションの終了時刻から数える
- 保持期間は `partitionMs` 以上で指定する。テーブルごとの保持期間は、ストア全体の設定があるときはその値以下にする
- アクティブパーティションはドロップしない。書き込みや同期が終わっていないセグメントがあるパーティションも、セグメントが確定するまで待つ
- 起動直後は、実時刻の上で期限切れに見えるデータも、起動からその保持期間と同じだけ単調時計が進むまでドロップしない。保持期間に達する前に再起動を繰り返すと、復旧したデータのドロップは遅れる
- ドロップはティックで 1 件ずつ行う。失敗したパーティションは待ち行列の末尾へ戻り、次のティック以降に再試行する
- ドロップの対象になったパーティションのセグメントは、物理的な削除が終わる前でも確定済みの一覧から外れる
- ディレクトリの削除は原子的ではない。途中で失敗すると一部のファイルが残ることがあり、次の起動で見つかる場合がある
- `onRetentionDrop` が受け取る `droppedBeforeMs` は、ドロップしたパーティションの終了時刻であり、保持期間の境界ではない
- `commit()` の完了は、行が一度は確定済みのセグメントとして公開されたことを示す。公開後にドロップされても、コミットの結果は変わらない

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
- VARIANT は、`store.jsonTable()` の `payload` のカラムで使う。Variant Binary Encoding で書き、Shredding は行わない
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
    - 永続化を要求しないようにするには、低レベル API の `EngineRunner` を使う
  - 永続化されているかどうかと、容量の見積もりは、`Store.storageStatus()` で取得できる
- スキーマ
  - 登録したスキーマは Iceberg のメタデータとして保存する。ストアを開くたびに、`table()` か `jsonTable()` で登録する
  - カタログに保存しているスキーマと違うスキーマで登録すると、`SchemaMismatchError` でリジェクトする
    - Iceberg のスキーマは field ID でカラムを識別するため、違うスキーマを受け入れると、過去のデータを誤って読む
  - 同じエンジンの実行中に、スキーマを変えることはできない

## コンパクション

Ake は、追加したデータを既定でおよそ 5 秒ごとに自動でコミットし、Iceberg の新しいスナップショットとして公開する。タブを閉じる前に確実に保存したい場合は `commit()` の完了を待つ。コンパクションでは、小さなファイルを 1 つにまとめて書き直し、カタログを新しいスナップショットへ切り替える。コンパクション自体では行は失われないが、リテンションでパーティションがドロップされることはある。

- 小さなファイルが 12 個たまるたびに、自動で 1 つにまとめる (`autoCompactMinSegments`)
- `store.compact()` で、好きなときにまとめることもできる
- 古いカタログバージョンは `snapshotRetentionCount` に基づいて期限切れになる

```typescript
// まとめられるファイルがなくなるまで、まとめて書き直す
const result = await store.compact();
console.log(result.compacted, result.replaced);
```

- まとめる対象
  - 同じテーブルの同じパーティションにあり、連番が隣り合う、確定済みのセグメント
  - `segmentMaxBytes` より小さく、まとめた後の合計が `segmentMaxBytes` 以下になるもの
  - スキーマが同じもの。過去のパーティションのセグメントも対象になる

- まとめ方
  - 元のセグメントを読み、行を 1 つのセグメントへ書き直す。ローグループと圧縮もまとまる
  - 書き直したセグメントは、まとめた連番の範囲を名前に持つ (`000002-000005.parquet`)
  - 新しいカタログバージョンを公開した後に、元のセグメントを一覧から外す。ファイルの削除は GC に任せる
- 途中で終了した場合
  - 公開する前に終了した場合は、元のセグメントがそのまま残る
  - 公開した後、元のセグメントを削除し終える前に終了した場合は、次に開いたときに削除する。範囲つきの名前から、置き換え済みであることが分かる
  - どの時点で終了しても、コンパクション自体では行は失われない (リテンションが有効な場合、期限切れの時間区間はドロップされ得る)
- 自動のコンパクション
  - 他より極端に大きなセグメントは、対象から外す。大きくなったセグメントを、小さなセグメントが少したまるたびに丸ごと書き直さないためである
  - まもなくドロップされるパーティションは、対象から外す。書き直しても、すぐに削除されるためである
- 読めるファイル
  - ake が書いた形のファイルだけを読む。それ以外の形のファイルは、対象から外す
- 取得済みの一覧
  - `snapshot()` で取得済みの一覧、カタログレコード、`File` は、取得した世代に属する。コンパクション、期限切れ、リテンションのドロップの後は取得し直す

## 低レベル API (`@shiguredo/ake/api`)

`EngineRunner`、`OpfsStorage`、`loadWasm`、`initWasm`、`AkeEngine`、`wasmUrl`、Parquet の読み取り API を公開する。パーティションの幅、起動時の時計、ティック、コンパクションを細かく制御できる。

- `EngineRunner.start(wasm, storage, options, listener)` は、`runner`、起動時に削除を依頼した不完全なセグメントの数 (`deletedIncompleteSegments`)、`startupExpiryCandidates` を返す
- `EngineRunner` は `createTable`、`createJsonTable`、`append`、`appendJson`、`appendJsonEncoded`、`commit`、`compact`、`segments`、`tick`、`pump`、`close` を持つ
  - `rewrite(tables?)` は入力を残したままセグメントをまとめ直し、`removeSealed(paths)` は一覧から外し、`finalize(paths)` は一覧から外して削除を依頼する。Iceberg のカタログを自分で更新する場合に使う
- `OpfsStorage.open(directory)` はストアの排他ロックを取得する。`close()` で解放する
- `StorageBackend` を実装して別のストレージを使う場合は、`deleteDirectory` を含むすべてのメソッドを実装する。排他は呼び出し側で行う
- `runner.tick(monotonicMs)` で単調時計を通知する。時間による row group の出力、セグメントのローテーション、期限切れの判定とドロップ、自動のコンパクションはこの通知で進む。パーティションの切り替えは、追記のときにも起きる
- `append`、`appendJson`、`appendJsonEncoded` の最後の引数にも、同じ単調時計の値を渡す
- `listener.onPartitionDropped` / `onPartitionDropFailed` でドロップを通知する
- `initWasm(wasm)` は Wasm のバイト列からインスタンスを準備する。Node.js など `fetch` で配布物の Wasm を読めない環境で使う
- `AkeEngine` は Wasm のエンジンを直接扱う。`wasmUrl` は配布物に含まれる Wasm の URL である

`EngineOptions` の `partitionMs`、`initialClock`、`retention` 以外は必須である。

| 設定 | 型 | 内容 |
| --- | --- | --- |
| `partitionMs` | `number` | パーティションの幅 (ミリ秒)。既定値は `3_600_000` |
| `initialClock` | `{ wallMs: number; monotonicMs: number }` | 起動時の実時刻と単調時計。省略すると `Date.now()` と `performance.now()` を使う |
| `retention` | `RetentionOptions` | ストア全体とテーブルごとの保持期間。省略するとドロップしない |
| `rowGroupTargetBytes` | `number` | row group の目標サイズ (バイト) |
| `rowGroupIntervalMs` | `number` | row group を書き出す間隔 (ミリ秒) |
| `segmentMaxBytes` | `number` | セグメントの最大サイズ (バイト) |
| `segmentIntervalMs` | `number` | セグメントを切り替える間隔 (ミリ秒) |
| `maxPendingIoBytes` | `number` | 完了していない書き込みの上限 (バイト) |
| `compactionMinSegments` | `number` | 自動コンパクションの下限。0 で無効、1 を指定した場合は 2 として扱う |
| `compression` | `Compression` | ページの圧縮方式 |
| `statistics` | `boolean` | カラム統計情報を生成するか |

```typescript
import { EngineRunner, OpfsStorage, loadWasm } from "@shiguredo/ake/api";

const wasm = await loadWasm();
const storage = await OpfsStorage.open("ake");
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
    partitionMs: 3_600_000,
    initialClock: { wallMs: Date.now(), monotonicMs: performance.now() },
    retention: { maxAgeMs: 7 * 24 * 3_600_000 },
  },
  {
    onSegmentFailed: (path, lostRows) => {
      console.log("segment failed:", path, lostRows);
    },
    onPartitionDropped: (dropped) => {
      console.log(dropped.table, dropped.partitionStartMs, dropped.segments, dropped.bytes);
    },
    onPartitionDropFailed: (failed) => {
      console.log(failed.table, failed.partitionStartMs, failed.segments, failed.bytes);
    },
  },
);

console.log(startupExpiryCandidates);

runner.tick(performance.now());
await runner.pump();
await runner.compact();
await runner.close();
```

低レベル API のセグメントのパスは、内部の Hive 形式である。高レベル API はこのパスを公開しない。

```text
tables/<テーブル名>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/000000.parquet         確定済みのセグメント
tables/<テーブル名>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/000001.parquet.tmp     書き込み中のセグメント
tables/<テーブル名>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/000002-000005.parquet  連番 2 から 5 のセグメントをまとめたもの
```

## DuckDB-Wasm から読む

保存したデータは、Iceberg のテーブルとして DuckDB-Wasm で読めます。Iceberg のメタデータと manifest はバッファとして、Parquet のデータファイルはファイルとして登録し、Iceberg の拡張で問い合わせます。

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";
import { segmentRelativePathOf } from "@shiguredo/ake/api";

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
  - VARIANT の Shredding
  - VARIANT の `metadata` 以外のカラムの辞書エンコーディング

## そのほかの対応していないもの

- JSON の入れ子の中の値を、型付きのカラムへ写すこと
- 別のパーティションのセグメントをまたいだコンパクション
- 書き込み中のセグメントの、異常終了後の復旧
