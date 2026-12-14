# Ake の API リファレンス

Ake は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析するためのストアである。公開 API は 2 つのエントリポイントに分かれる。

- 高レベル `@shiguredo/ake`: 通常の利用者向け。テーブルの追記、削除、読み取りに Iceberg の構造や内部のパスは必要ない
- 低レベル `@shiguredo/ake/api`: ストアを開かない Parquet の読み取りと、Iceberg のメタデータの組み立て・書き出し。Iceberg の可視性を壊し得る操作は公開しない

## 高レベル `@shiguredo/ake`

高レベルの `Store` は、Iceberg のメタデータを内部で管理する。追加した行は一定間隔で自動的に Iceberg のスナップショットとして公開される。カタログ、データファイル、Deletion Vectors の管理は `Store` が行うため、通常の利用者は Iceberg を意識する必要はない。

Iceberg のスナップショット、manifest、Deletion Vectors を直接扱うのは、DuckDB-Wasm などの外部エンジンへテーブルを渡す場合だけである。通常の読み取りには `read()`、削除には `deleteWhere()` を使う。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  // パーティションの終了から 90 日間、debug_logs だけは 1 日間データを保持する
  retention: {
    maxAgeMs: 90 * 24 * 3_600_000,
    tableMaxAgeMs: { debug_logs: 24 * 3_600_000 },
  },
  // 小さなファイルを自動でまとめる
  compaction: {
    automatic: true,
    targetFileSizeBytes: 64 * 1024 * 1024,
  },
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
```

### `Store.open(options)`

ストアを開く。引数の型は `StoreOptions` で、必須の設定は `directory` だけである。同じディレクトリを複数のタブから開くと、すべてのタブが 1 つのエンジンを共有する。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `directory` | `string` | OPFS の直下に作るディレクトリの名前 |
| `retention` | `RetentionOptions \| false` | パーティションの終了時刻から数えるデータの保持期間 (ミリ秒)。`maxAgeMs` はストア全体、`tableMaxAgeMs` はテーブルごとに指定する。省略時と `false`、`{}` の場合は経過時間ではデータを削除しない |
| `compaction` | `CompactionOptions` | `automatic` は自動実行の有無 (既定は `true`)。`targetFileSizeBytes` は自動と手動に共通の目標サイズ (1 MiB 以上 128 MiB 以下の整数をバイトで指定、既定は 64 MiB)。追記時のファイルサイズの上限にも使う |
| `unsupportedOptions` | `UnsupportedOptions` | サポート対象外の内部設定。通常は指定しない |

`retention` は古いデータをパーティション単位で削除し、`compaction` は小さなファイルをまとめる。期限切れのパーティションを除いた新しい版を公開すると、そのデータを参照する過去の版も失効する。どの版からも参照されなくなり、読み取りも終わったファイルを OPFS から削除する。起動直後は、復旧したデータに保持期間と同じ長さの猶予を置く。

保持期間は、正の安全な整数をミリ秒で指定する。全体の値がある場合は、テーブルごとの値をそれ以下にする。全体の値がない場合は、指定したテーブルだけが対象になる。時間 transform を持たないパーティションは、受け付けた時刻を持たないため期限切れにしない。詳しくは [リテンション仕様](RETENTION.md) を参照する。

パーティションの幅は、`table()` と `jsonTable()` の `partition` でテーブルごとに決める。`hour` は 1 時間、`day` は 1 日、`month` は暦の 1 か月である。保持期間が時間 transform のウィンドウの最小幅 (`month` では 28 日) より短いテーブルは、`table()`、`jsonTable()`、`alterPartition()` が `RetentionShorterThanPartitionUnitError` で拒否する。

同じディレクトリを同時に開くタブでは、`unsupportedOptions` も含め、既定値を補った後の設定が一致しなければならない。設定が異なると `Store.open()` はリジェクトする。変更するには、すべてのタブでストアを閉じてから開き直す。

アプリの更新後、別の版のワーカーがストアを開いている間は、新しい版から同じストアを開けない。古いタブをすべて閉じるか更新し、排他が解放されてから開き直す。

#### `unsupportedOptions` (サポート対象外)

`unsupportedOptions` は Ake の内部設定の既定値を上書きする。通常は指定しない。**変更はサポート対象外で、変更後の動作や性能は保証しない。** 問題が起きた場合は、まず `unsupportedOptions` を外して再現するか確認する。

| 設定 | 既定値 | 指定できる値と影響 |
| --- | --- | --- |
| `snapshotRetention` | 最新 2 版と公開から 5 日以内の版 | `SnapshotRetentionOptions \| false`。`minCount` は現行版を含む最小保持数 (1 以上)、`maxAgeMs` は公開からの保持期間 (ミリ秒で指定、1 時間以上)。どちらも安全な整数。`false` は版数と公開からの経過時間による失効だけを無効にする |
| `backgroundTaskIntervalMs` | `5000` | 1 以上 2,147,483,647 以下の整数 (ミリ秒)。自動コミット、期限切れの判定、ファイル回収、自動コンパクションの共通周期。短くすると処理の負荷が増え、長くすると公開や回収が遅れる |
| `autoCompactionMinFileCount` | `12` | 2 以上 4,294,967,295 以下の整数。同じパーティションで一度にまとめられるファイル数の下限。小さくすると書き直しが増え、大きくすると小さなファイルが残りやすい。手動の `compact()` には影響しない |

`retention` によるデータの削除は、履歴の保持条件より優先する。`unsupportedOptions.snapshotRetention` が `false` でも、期限切れのデータを参照する版は失効する。期限切れのデータを参照しない版は、通常の履歴の保持条件に従う。

### `Store`

戻り値の `Store` は次のものを持つ。

| API | 内容 |
| --- | --- |
| `table(name, schema, options?)` | テーブルを取得して登録する。登録が成功してから解決する。同じエンジンで登録済みの名前は、定義が同じか、既存のスキーマへの末尾の追加であるときだけ取得できる。同じ名前を JSON テーブルとして登録済みの場合は `TableKindMismatchError` でリジェクトする。NULL を許容しないカラムを追加する場合は、`options.defaults` に既定値を指定する。追加したカラムは、既存の行では既定値、既定値がなければ NULL になる。既定値のない必須カラムの追加と、それ以外のスキーマの変更は `SchemaMismatchError` でリジェクトする |
| `jsonTable(name, schema, options?)` | JSON のテキストを行として取り込むテーブルを取得して登録する。登録が成功してから解決する。同じ名前をスカラーカラムのテーブルとして登録済みの場合は `TableKindMismatchError` でリジェクトする。`options.partition` には時間 transform だけを指定でき、省略すると `hour` になる。保持期間がその時間 transform のウィンドウの最小幅より短い場合は `RetentionShorterThanPartitionUnitError` でリジェクトする。カタログまたは共有しているエンジンの既存の登録のスキーマと違う場合は `SchemaMismatchError` でリジェクトする |
| `read(table, options?)` | 現在のカタログが参照する行を返す。スカラーカラムのテーブルでは、ユーザーが定義したカラムの行を返す。JSON テーブルでは、payload の JSON をそのまま返す。`options.where` にフィルタを渡すと、統計から一致する行がないと分かるファイルを読まず、残りのファイルでも行を絞り込む。JSON テーブルでは `where` を受け付けない。Deletion Vectors に記録された行は除く |
| `readStream(table, options?)` | 現在のカタログが参照する行を、1 ファイルずつ読みながら返す非同期の反復子を返す。`options.where` は `read` と同じである。すべての行をメモリに載せない。JSON テーブルでも `read()` と同じ payload を返す。JSON テーブルでは `where` を受け付けない |
| `deleteWhere(table, predicate)` | 述語に一致する行を削除し、削除した行数を返す。スカラーカラムのテーブルと、JSON テーブルの型付きカラムを対象にする。このストアの `snapshot()` を開いたまま呼ぶと、待たずに `SnapshotOpenError` でリジェクトする |
| `alterPartition(name, partition)` | テーブルの partition spec を変更し、新しい spec の ID を返す。指定が履歴の既存の spec と同じ場合は、履歴を増やさずにその spec へ切り替える。詳細は「パーティションの変更」を参照 |
| `onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `onCommitError` | 自動コミットや自動保守に失敗したときに呼ばれる関数を設定する。次の周期で再試行する |
| `onStorageError` | ストレージの I/O に失敗したときに呼ばれる関数を設定する。`name`、`message`、`path` を受け取る。容量不足は `name` が `QuotaExceededError` になる |
| `droppedRows` | 保存できずに捨てた行の数 |
| `retention` | 実際に使うデータの保持設定。無効なら `undefined` |
| `unsupportedOptions` | 既定値を補ったサポート対象外の内部設定。`store.unsupportedOptions.snapshotRetention` は `minCount` と `maxAgeMs` を持つオブジェクト、または `false` |
| `startupExpiryCandidates` | エンジンの起動時刻では期限切れに見えるが、猶予期間が過ぎるまで残す現行データの概要。`partitions`、`segments`、`bytes` を持つ |
| `commit()` | 変更のあったテーブルを Iceberg のカタログへ公開する。通常は自動で公開されるため、明示的に公開する場合だけ呼ぶ。このストアの `snapshot()` を開いたまま呼ぶと、待たずに `SnapshotOpenError` でリジェクトする。公開に失敗したデータは同じセッションの次のコミットで再試行されるが、ストアを閉じたときや再起動したときの GC で削除されることがある |
| `compact()` | カタログを切り替えながら、登録しているテーブルの小さなセグメントをまとめる。Deletion Vectors があるテーブルも、削除位置を出力の行位置へ引き継いでコンパクションする。行リネージを持たない古いカタログのテーブルは、行 ID を復元できないため対象から外す。1 回の呼び出しでまとめられる範囲を 1 つ書き換えるため、まとめられるファイルが残っていれば繰り返し呼ぶ。未公開のセグメントがあると `UnpublishedSegmentsError`、`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする。通常は自動で行われるため、明示的に行う場合だけ呼ぶ |
| `tables()` | カタログに登録されているテーブルの名前を返す |
| `snapshotVersions(table)` | カタログに保持している、指定したテーブルのバージョンを古い順に返す |
| `snapshot(version?)` | 現在のカタログが参照するセグメントとカタログレコードを返す。DuckDB-Wasm などに渡す Iceberg の情報が必要な場合に使う。バージョンを指定すると、保持しているその時点のスナップショットを返す。詳細は「スナップショット」を参照 |
| `snapshotAt(timestampMs)` | 現行版から欠番なくさかのぼれる版のうち、指定した時刻以前の最新のスナップショットを返す。登録しているどのテーブルにも該当する版がない場合だけ `SnapshotAtNotFoundError` になる |
| `withSnapshot(operation)` | スナップショットを開いてコールバックへ渡し、終了時に必ず閉じる。DuckDB-Wasm 連携で `close()` の呼び忘れを避ける場合に使う |
| `close()` | ストアを閉じる。残っているデータを Iceberg として公開してから閉じる。最後の公開に失敗した場合は、未公開のデータを消さないよう GC を行わない。最後のタブは排他の解放を待つ |
| `Store.destroy(directory, catalogName?)` | OPFS のディレクトリと IndexedDB のカタログを削除する静的メソッド。開いているストアがあるとリジェクトする |
| `Store.storageStatus()` | ストレージの利用状況を返す静的メソッド |

`table` の第 3 引数の `defaults` は、カラム名から既定値への対応である。既定値は、行を追加するときに NULL を許容しないカラムの値を省略した場合と、カラムを追加する前の行を埋める場合に使う。既定値は Iceberg のメタデータには書かず、カラムを追加するときの書き直しで実体の値にする。

このタブの登録もカタログのレコードも無い初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、`table()` は共有しているエンジンのスキーマを末尾への追加で広げる。この場合も NULL を許容しない追加カラムには既定値が要る。不足している場合は、エンジンのスキーマを変えずに `SchemaMismatchError` でリジェクトする。末尾へのカラム追加でないスキーマでは、エンジンのスキーマを変えずに `SchemaMismatchError` でリジェクトする。partition spec だけが違う場合は `PartitionSpecMismatchError` でリジェクトする。

スキーマの不一致と partition spec の不一致が同時にある場合は、スキーマの不一致 (`SchemaMismatchError`) を先に返す。スキーマはテーブルの同一性を決める基本の定義であり、カタログとの照合でもスキーマを先に判定する。NULL を許容しない追加カラムの既定値の不足もスキーマの不一致に含むため、partition spec の不一致より先に返す。partition spec だけが違う場合にだけ `PartitionSpecMismatchError` になる。`jsonTable()` でも同じ順序で判定し、JSON テーブルのスキーマ (カラム定義と Shredding の構成) の不一致を partition spec の不一致より先に返す。

未公開のスキーマ変更がある間に同じテーブルを `table()` で登録し直すと、以前に指定した既定値を引き継ぐ。2 回目の登録で既定値を省略しても、commit 時に未公開のセグメントを新しいスキーマで書き直すための既定値は失われない。

`table` と `jsonTable` は非同期である。テーブルの作成に失敗した場合は、返された Promise がリジェクトする。

スキーマは Iceberg のメタデータとして保存する。同じテーブルを開くときは、`table()` または `jsonTable()` で登録する。スナップショットの `records` は、登録したテーブルだけを含む。

### 自動コミットと自動コンパクション

既定ではおよそ 5 秒ごとに、追加した行を Iceberg のスナップショットとして公開する。追記がなくても期限切れの判定とファイルの回収を行う。その後、公開済みのファイルをまとめられるか確認する。前の処理が終わっていない場合や、このタブでスナップショットを開いている場合は次の周期に回す。

自動コンパクションは、既定では一度にまとめられるファイルが 12 個以上あるときに行う。同じテーブルの同じ partition spec とパーティションに属し、連番が隣り合い、合計サイズが目標サイズ以下になる組を探す。別のパーティションのファイルを足して 12 個になってもまとめない。手動の `compact()` は 2 個からまとめられる。

`compaction: { automatic: false }` で自動コンパクションだけを止められる。手動の `compact()` は引き続き使え、`targetFileSizeBytes` も指定できる。自動コミット、期限切れの判定、ファイルの回収は止まらない。

バックグラウンド処理に失敗すると、`onCommitError` にエラーを渡して次の周期で再試行する。`close()` は、残っているデータを公開してから閉じる。

### Iceberg を扱う API

通常の利用では、Iceberg を意識する必要はない。スナップショットとカタログを直接扱う API は、Iceberg の構造を触る上級者向けの API である。DuckDB-Wasm にテーブルを渡す場合など、必要な場合だけ使う。

- `snapshot()`、`snapshotAt()`、`withSnapshot()`、`snapshotVersions()`
- 型の `CatalogSnapshot`、`CatalogRecord`、`CatalogDeleteFile`

### カタログ

カタログは `ake-<directory>` という名前で IndexedDB に保存する。同じディレクトリを別名のカタログで開いたり、同じカタログで別のディレクトリを開いたりすることはできない。

### 読み取りのフィルタ

`read` と `readStream` の `where` は、カラムの比較と論理演算の組み合わせを受け付ける。

```typescript
const rows = await store.read("events", {
  where: { column: "value", op: "gt", value: 3 },
});

for await (const row of store.readStream("events", {
  where: {
    and: [
      { column: "value", op: "gte", value: 1 },
      { column: "level", op: "notNull" },
    ],
  },
})) {
  console.log(row);
}
```

比較は `eq`、`lt`、`lte`、`gt`、`gte` である。値の型はカラムの型に合わせる。`int64` には `bigint` を渡す。NULL は比較に一致しないため、NULL の判定には `isNull` と `notNull` を使う。`not` は統計による絞り込みを行わない。

`snapshot().records` は、テーブル名ごとの現在の `CatalogRecord` を返す。`version`、`metadataPath`、`manifestListPath`、`manifestPath`、`versionHintPath`、`versionHint`、`metadataBytes`、`manifestListBytes`、`manifestBytes`、`manifestsJson`、`manifestBytesByPath`、`dataFiles`、必要なら `deleteManifestPath`、`deleteManifestBytes`、`deleteFiles` を持つ。`manifestsJson` は manifest list のエントリーを JSON にしたもので、`manifestBytesByPath` は manifest list が参照する manifest のパスごとの内容である。partition spec の履歴があるテーブルでは、manifest が spec ごとに分かれるため、`manifestBytesByPath` にすべての spec の manifest が入る。DuckDB などへ渡す場合は、`manifestBytesByPath` のすべての manifest と `versionHintPath` を仮想 FS に登録する。`dataFiles` の各要素は、`path`、`relativePath`、`sizeInBytes`、`recordCount`、`firstRowId`、`partitionStartMs`、`statistics`、`splitOffsets`、`addedSnapshotId`、`dataSequenceNumber` を持つ。`firstRowId` 以降の項目は、古い記録にはない場合がある。`statistics` はカラムの統計、`splitOffsets` は Parquet の行グループの開始オフセット、`addedSnapshotId` と `dataSequenceNumber` はそのファイルが追加されたスナップショットの ID と sequence number である。

`versionHintPath` と `versionHint` は、DuckDB などカタログに繋げない読み手が `version` を指定せずに最新版を読むためのポインタである。内容は版番号だけで、改行を含めない。Iceberg の仕様ではなく、DuckDB が採用している慣習である。`versionHintPath` は、指す先の metadata と manifest を登録した後に最後に登録する。

`deleteFiles` の各要素は、`puffinPath`、`puffinRelativePath`、`puffinSizeInBytes`、`referencedDataFile`、`contentOffset`、`contentSizeInBytes`、`cardinality`、`partitionStartMs`、`addedSnapshotId`、`dataSequenceNumber` を持つ。`puffinPath` は DuckDB などの仮想ファイルシステムへ登録するときの名前である。

各スナップショットの manifest には、そのスナップショットで追加されたファイルを `ADDED`、以前からあるファイルを `EXISTING` として、ファイルが追加されたときのスナップショット ID と sequence number を書く。

新しいスナップショットを公開するときに、そのテーブルの履歴を整理する。期限切れのデータを参照する版は必ずカタログから外す。その他の版は、既定では現行版を含む最新 2 版と、公開から 5 日以内の版を残す。履歴の保持条件を変更して開き直した場合は、次にそのテーブルの版を公開するときに反映する。

保持している版の一覧は `snapshotVersions(table)` で取得できる。欠番より前の版も、保持していれば `snapshot(version)` で読める。Iceberg の `snapshot-log` には、最後の欠番より後の連続した版だけを記録する。

どの版からも参照されなくなったデータファイルと Puffin は、エンジンの一覧から外し、OPFS から回収する。読み取り中は削除せず、削除に失敗したファイルは次の保守で再試行する。

### スナップショット

`snapshot(version?)` は、取得した時点の Iceberg スナップショットを `CatalogSnapshot` として返す。`version` を指定すると、カタログに保持しているそのバージョンのスナップショットを返す。保持していないバージョンを指定すると `SnapshotVersionNotFoundError` になる。

`snapshotAt(timestampMs)` は、テーブルごとに、現行版から欠番なくさかのぼれる範囲で指定した時刻以前の最新の版を返す。時刻の比較には、メタデータに記録した公開時刻を使う。たとえば第 1 版、第 3 版、第 4 版が残っているとき、第 3 版の公開より前の時刻を指定しても、第 1 版は返さない。第 1 版を読むには `snapshot(1)` を使う。

指定した時刻より後に作られたテーブルや、該当する版がないテーブルは結果に含めない。登録しているどのテーブルにも該当する版がない場合だけ `SnapshotAtNotFoundError` になる。

`CatalogSnapshot` は `Snapshot` を拡張し、次を持つ。

- `segments`: 現在のカタログが参照するセグメントの一覧
- `records`: テーブル名ごとのカタログレコード
- `getFile(segment)`: セグメントの `File` を返す
- `getDeleteFile(deleteFile)`: 削除ベクターの Puffin の `File` を返す
- `close()`: スナップショットを閉じる

スナップショットを開いている間は、そのストアの `commit()` と `compact()` は `SnapshotOpenError` でリジェクトする。同じタブで自分が保持している読み取りロックを待ち続けないようにするためである。読み終わったら `close()` を呼ぶ。

`close()` の呼び忘れを避ける場合は `withSnapshot()` を使う。コールバックが例外を投げた場合もスナップショットを閉じる。

```javascript
const count = await store.withSnapshot(async (snapshot) => {
  return snapshot.segments.length;
});
```

通常の行の読み取りには `read()` を使う。`snapshot()` は、DuckDB-Wasm へ Iceberg のメタデータと Deletion Vectors を渡すなど、Iceberg の構造を扱う場合だけ使う。

### エラー

呼び出し側が判別できるエラーは次のとおりである。

| エラー | 内容 |
| --- | --- |
| `SnapshotOpenError` | このストアの `snapshot()` を開いたまま、`commit()`、`compact()`、`alterPartition()`、`deleteWhere()` を呼んだ |
| `UnpublishedSegmentsError` | 未公開のセグメントがあるため、`compact()` を行えなかった |
| `SnapshotVersionNotFoundError` | 指定したバージョンのスナップショットをカタログに保持していない |
| `SnapshotAtNotFoundError` | 現行版から欠番なくさかのぼれる範囲に、指定した時刻以前のスナップショットがない |
| `SchemaMismatchError` | カタログに保存しているスキーマ、または共有しているエンジンの既存の登録のスキーマと違うスキーマで、同じテーブルを登録しようとした。NULL を許容しない追加カラムに既定値が無い場合を含む |
| `PartitionSpecMismatchError` | カタログに保存している partition spec の履歴、または共有しているエンジンの既存の登録の partition spec と、登録しようとしている指定が違う。別のタブが公開した履歴と整合しない場合も含む |
| `TableKindMismatchError` | 同じ名前のテーブルを、スカラーカラムのテーブルと JSON テーブルの別の種別で登録しようとした。このタブが登録済みの場合、共有しているエンジンに別の種別の登録がある場合、カタログの metadata.json が別の種別のテーブルである場合を含む |
| `RetentionShorterThanPartitionUnitError` | 保持期間が、テーブルの partition spec の時間 transform のウィンドウの最小幅より短い |
| `UnsupportedFormatError` | カタログに保存している metadata.json の format version が 3 ではない |

同じ名前を別の種別で登録しようとした場合は、スキーマの不一致や partition spec の不一致より先に `TableKindMismatchError` になる。種別は、このタブの登録、カタログの metadata.json、共有しているエンジンの登録の順に判定し、どれかが別の種別であればエンジンとカタログの登録を変更しない。JSON テーブルは payload を VARIANT のカラムとして持つため、カタログの metadata.json に `variant` のカラムがあれば JSON テーブルと判定する。

`segments` の各要素 `SegmentInfo` は、`id`、`path`、`table`、`partitionStartMs`、`partitionIsTime`、`partitionName`、`partitionSpecId`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。`partitionIsTime` は時間 transform のコンポーネントを持つパーティションかどうかであり、`partitionStartMs` はそのウィンドウの開始時刻である。`partitionName` は保存パスのパーティションのディレクトリ名であり、spec 1 以降は `v<specId>_` の接頭辞を含む。`partitionSpecId` はセグメントが使った partition spec の ID である。値 transform のパーティションでは `partitionStartMs` が 0 になり、transform に応じて `partitionIdentity` (`bigint`)、`partitionStringIdentity` (`string`)、`partitionBucket` (`number`)、`partitionVoid` (`true`)、`partitionNull` (`true`) のどれか 1 つを持つ。`partitionNull` は、値 transform のソースのカラムが NULL である行のパーティションである。`rows` は行数が分からない場合に `undefined` になる。

スナップショットは、取得したときに開いていたストアに属する。`getFile(segment)` には、その一覧で得た `SegmentInfo` をそのまま渡す。元のストアやスナップショットを閉じ始めたら取得できない。スナップショットを閉じた後は GC でファイルが削除されることがあるため、ファイルを読み終えるまでスナップショットを開いておく。

スナップショットを閉じるまで、コンパクションによるファイルの削除は待たされる。読み終わったらすぐに `close()` を呼ぶ。

### テーブル

`table()` の第 3 引数の `partition` には `"hour"`、`"day"`、`"month"` を指定する。省略すると `"hour"` になる。値 transform を使う場合は `{ column: "kind", transform: "identity" }`、`{ column: "kind", transform: "bucket[16]" }`、`{ column: "kind", transform: "void" }` を指定する。`column` はスキーマにあるカラムで、NULL を許容していてもよい。`identity` は Int64 と String のカラムを使え、`bucket[N]`、`void` は Int64 のカラムだけを使える。NULL の行は transform を適用せず、そのフィールドを `null` のコンポーネントにする (`void` は NULL の行も含めたすべての行を 1 つのコンポーネントにする)。`bucket[N]` の N は 1 以上 `2147483647` 以下の整数である。時間 transform に `column` は指定できない。

`partition` には指定の配列も渡せる。配列の場合は、並び順のまま複数フィールドのパーティションになり、行ごとに全フィールドのキーを並べた複合キーでパーティションが決まる。例えば `[{ transform: "hour" }, { column: "kind", transform: "identity" }]` を指定すると、受け付けた時刻のパーティションと `kind` の値の組ごとにデータファイルが分かれる。時間 transform のフィールドは 1 つまでで、同じソースと同じ transform の組を 2 回は指定できない。保存パスは、各コンポーネントを型付きで表した名前を `.` で結合したものになる (`tables/<テーブル名>/p/t3600000.s_YWJj/`)。

再オープン時に metadata.json の partition spec と食い違う指定をすると `PartitionSpecMismatchError` になる。リテンションは、時間 transform のフィールドを持つ spec に適用される。時間 transform と値 transform の複合フィールドの spec でもリテンションを併用でき、値 transform だけの spec は時間では期限切れにならない。`jsonTable()` は時間 transform の指定だけを受け付ける。

### パーティションの変更

`store.alterPartition(table, partition)` で、実行中のテーブルの partition spec を変更できる。履歴に同じ spec が無ければ末尾へ追加し、あればその spec へ切り替えて、現在の spec の ID (0 から始まる連番) を返す。

```typescript
const table = await store.table("events", { id: "int32", kind: "string" });
table.append({ id: 1, kind: "a" });
await store.commit();

// 時間 transform から kind の identity transform へ変える
const specId = await store.alterPartition("events", { column: "kind", transform: "identity" });
table.append({ id: 2, kind: "b" });
await store.commit();
```

- 変更時に開いているセグメントを確定し、以降の行の追加は新しい spec で行う。既存のデータファイルは作成時の spec ID のまま残り、変更後のスナップショットでも読める。
- 保存パスは spec 0 では従来の形 (`tables/<テーブル名>/p/<キー>/`) を保ち、spec 1 以降は `v<specId>_` の接頭辞を付ける (`tables/<テーブル名>/p/v1_s_YWJj/`)。
- metadata.json の `partition-specs` は履歴全体になり、`default-spec-id` が現在の spec になる。manifest は spec ごとに分かれ、manifest list のエントリーにも spec ID と spec ごとの要約が入る。
- 変更だけを行い、行を追加しない場合も、次の `commit()` で metadata.json を新しい spec の履歴に更新する。
- リテンションは、時間 transform のフィールドを持つ spec に適用される。値 transform だけの spec は時間では期限切れにならない。JSON テーブルのパーティションは変更できない
- 再オープン後は、`table()` に現在の spec を渡す。履歴は metadata.json から復元し、古い spec のデータファイルも作成時の spec のまま読む。現在の spec と違う指定を渡すと `PartitionSpecMismatchError` になる。
- 同じストアを開いた複数のタブはエンジンを共有する。commit、`deleteWhere()`、`compact()`、リテンションによる新しい版の公開の前にカタログの履歴を読み直し、別のタブが公開した spec を取り込む。`alterPartition()` は、別のタブが spec を変更してまだ公開していない場合、エンジンを変更せずに `PartitionSpecMismatchError` にする
- 別のタブが spec やスキーマを公開した後に履歴を取り込むと、このタブの低レベルのテーブル登録もカタログの定義に合わせ直る。
  - spec の履歴だけが伸びて現在の spec が変わらない場合は、`Table` をそのまま使い続けられる。`table()` を呼び直す必要はない。
  - 現在の spec も変わった場合も、`Table` をそのまま使い続けられる。`Table` は spec を保持せず、エンジンの現在の spec で追記するためである。呼び直す場合は、現在の spec の partition を渡して `table()` を呼び直し、返された `Table` を使う。
  - スキーマが広がった後も古い `Table` へ追記すると、追加したカラムの値が無い行はワーカーが拒否し、`onDropped` で通知する。別のタブが広げたスキーマを取り込んだときに、古い `Table` に溜まっていた未送信の行も、置き換えるときに送られ、同じ理由で捨てられることがある。
  - このタブが `table()` でスキーマを広げる場合、呼び出す前に古い `Table` へ溜めていた行は、追加したカラムを既定値で埋めて保持する。
  - このタブの登録もカタログのレコードも無い初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、`table()` は共有しているエンジンのスキーマを広げる。そのとき確定する旧スキーマの未公開セグメントも、commit 時に新しいスキーマで書き直す。NULL を許容しない追加カラムに既定値が無ければ、エンジンのスキーマを変えずに `SchemaMismatchError` になる。末尾へのカラム追加でないスキーマも `SchemaMismatchError` になり、partition spec だけが違う場合は `PartitionSpecMismatchError` になる。

`table()` が返す `Table` は次のものを持つ。

- `append(row)`: 行を追加する
- `appendBatch(columns)`: カラム単位で行を追加する
- `flush()`: ここまでの行をエンジンへ送る。Iceberg への公開は自動コミットか `Store.commit()` で行う

`jsonTable()` が返す `JsonTable` は `appendJson(text)` で JSON のテキストを追加し、`flush()` でエンジンへ送る。JSON テーブルの VARIANT は Iceberg v3 の variant として保存する。

`jsonTable()` に渡す定義は、`columns` (キーから型付きのカラムへの対応)、`payload` (JSON 全体を入れる VARIANT のカラムの名前)、`shredded` (省略可) を持つ。`shredded` に並べたキーの値は、VARIANT のカラムの `typed_value` としても書き、列指向の表現とカラム統計で読めるようにする (Parquet の Variant Shredding)。`shredded` の構成は metadata.json の properties に記録し、再起動後に別の構成で開くと `SchemaMismatchError` になる。`shredded` は `columns` で宣言したキーだけを指定でき、`boolean`、`int64`、`float64`、`string` のカラムに限る。時刻のカラムは、VARIANT の値として時刻ではなく文字列や数値を持つため指定できない。読む側は Shredding を意識せず、`read()` でも DuckDB でも元の JSON として読める。

```javascript
const table = await store.jsonTable("http_log", {
  columns: {
    event_time: { key: "time", type: "timestampRfc3339" },
    status: { key: "status", type: "int64?" },
    path: { key: "path", type: "string?" },
  },
  payload: "payload",
  // status と path を VARIANT の typed_value にも書く
  shredded: ["status", "path"],
});
```

JSON テーブルのパーティションも、時間 transform のフィールドを 1 つだけ持つ spec である。保持期間を指定する場合は、`options.partition` の時間 transform のウィンドウの最小幅 (`hour` は 1 時間、`day` は 1 日、`month` は 28 日) 以上にする。値 transform と複数フィールドは受け付けないため、パーティションの変更もできない。

Shredding の定義は Parquet のスキーマの一部であり、Iceberg のスキーマには現れない。同じテーブルへ書き込むときは、同じ `shredded` を指定する。定義を変えると、Parquet のスキーマが違うファイルが同じテーブルに混ざり、コンパクションが `SchemaMismatchError` で止まる。詳しくは [Variant の Shredding](iceberg/variant_shredding.md) を参照する。

元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない。

### 行の削除

`deleteWhere(table, predicate)` は、述語に一致する行を削除し、削除した行数を返す。述語には、スカラーカラムのテーブルではユーザーが定義したカラム、JSON テーブルでは型付きのカラムだけを渡す。JSON テーブルの VARIANT の payload は渡さない。このストアの `snapshot()` を開いたまま呼ぶと、カタログを更新できないため `SnapshotOpenError` でリジェクトする。削除の間はカタログの書き込みロックを保持するため、スナップショットを閉じてから呼ぶこと。

```javascript
const deleted = await store.deleteWhere(
  "rtc_stats",
  (row) => row.kind === "audio",
);
```

削除は行の位置を Puffin の Deletion Vectors に記録する。データファイルは書き換えない。Deletion Vectors の保存形式と削除 manifest は [Deletion Vectors](iceberg/deletion_vectors.md) を参照する。

### 行の読み取り

`read(table)` は、現在のカタログが参照するデータファイルを読み、Deletion Vectors に記録された位置の行を除いて返す。

```javascript
const rows = await store.read("rtc_stats");
// 削除した行は含まれない
for (const row of rows) {
  console.log(row);
}
```

スカラーカラムのテーブルでは、行はユーザーが定義したカラムだけを持ち、`_row_id` などの内部のカラムは含まない。JSON テーブルでは、行は payload の JSON の値そのものである。行の順序は、カタログに記録されたデータファイルの順序と、そのファイル内の行位置の昇順である。Deletion Vectors を持たないテーブルも同じ API で読める。JSON テーブルの payload がオブジェクトでない場合はエラーになる。payload は `JSON.parse` で読むため、数値は IEEE-754 の倍精度になる。`2^53` を超える整数は丸まるため、そのような値は文字列として入れる。

`readStream()` はファイルの境界で待つため、削除ベクターやファイルの読み取りに失敗すると、それまでに返した行の後にエラーになる。反復が終わるとスナップショットを閉じる。JSON テーブルでも `read()` と同じ payload を返し、`where` は受け付けない。カラムの追加をコミットする前でも、読み取りはカタログに保存しているスキーマで行うため、追加前のファイルを読める。

データファイル 1 つあたり 100 万行、128 MiB を超える場合は、読み取りの上限を超えたことを示すエラーになる。`snapshot()` の `getFile()` は Parquet をそのまま返すため、Deletion Vectors を適用した行が必要な場合は `read()` を使う。Deletion Vectors の保存形式、削除 manifest、コンパクション、GC の詳細は [Deletion Vectors](iceberg/deletion_vectors.md) を参照する。

## 低レベル `@shiguredo/ake/api`

公開しているのは、Iceberg の可視性を変えない API だけである。

- ストアを開かずに、確定済みの Parquet を読む API
- スナップショットから Iceberg のメタデータを組み立て、書き出す API
- Wasm の読み込み (`wasmUrl`、`loadWasm`、`initWasm`)

低レベル `Store`、エンジン、OPFS、IndexedDB のカタログを直接操作する API は公開していない。これらは Store の可視性、リテンション、コンパクションの前提を壊し得るため、内部専用である。通常の読み書きは `@shiguredo/ake` の `Store` を使う。

### Iceberg のメタデータ

- `buildIcebergTable(options)`: スナップショットから metadata.json と manifest を組み立てる
- `buildIcebergJsonTable(options)`: JSON テーブル版
- `exportIceberg`、`writeIcebergTable`: 組み立てたメタデータを OPFS に書き出す。`exportIceberg` が返す `files` は version-hint.text も含む

`options.snapshot` には、`Store.snapshot()` が返すスナップショットを渡せる。`IcebergCatalog`、`openCatalog`、`toIcebergCatalogRecord` は内部実装である。

### Wasm の読み込み

`wasmUrl` は配布物に含まれる Wasm の URL、`loadWasm(url?)` は読み込んだバイト列を返す。`initWasm(wasm)` は、Node.js など `fetch` が `file://` を読めない環境で、読み込んだバイト列からインスタンスを準備する。ブラウザでは Parquet の読み取り API が自分で読み込むため、呼ぶ必要はない。初期化に失敗した場合は次の呼び出しでやり直せる。

### Parquet の読み取り

ストアを開かずに、確定済みの Parquet ファイルを読む API である。`File`、`Blob`、`ArrayBuffer`、`Uint8Array` を受け取る。OPFS の排他ロックを取らないため、記録中のタブがあっても読める。

読めるのは、ake が書いた形の Parquet ファイルだけである。任意の Parquet ファイルを読む汎用の Reader ではない。対応していない形は `ParquetReadError` の `kind` が `unsupported`、壊れたファイルは `invalid` で拒否する。

```typescript
import {
  numRows,
  readParquetColumns,
  readParquetFooter,
  readParquetVariants,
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

#### `readParquetVariants(source, options)`

VARIANT のカラムを読み出す。`columns` に VARIANT のカラム名を 1 つ以上指定する。戻り値は `{ numRows, columns, truncated }` である。`columns` の各要素は `{ name, type: "variant", values }` を持ち、`values` は行ごとの JSON のテキストである。`maxRows` などの上限と `signal` は `readParquetColumns` と同じである。

VARIANT のカラムは `readParquetColumns` では列として読めない。Footer には `variant` として現れる。VARIANT を含めないよう `columns` を明示するか、`readParquetVariants` を使う。`readParquetVariants` は VARIANT を JSON のテキストとして返す。

#### エラー

`ParquetReadError` の `kind` で失敗の種類を判別できる。オプションの値が不正な場合は、
`ParquetReadError` ではなく `RangeError` を投げる。次のヘルパも用意している。

- `isUnsupportedParquetError(error)`: 未対応の形式
- `isInvalidParquetError(error)`: 壊れたファイル
- `isTooLargeParquetError(error)`: 読み取りの上限超過
- `isUnknownParquetColumnError(error)`: 存在しないカラム
- `isUnsupportedParquetColumnError(error)`: 存在するが読めないカラム

#### 読み取りの前提

確定済みの `.parquet` は、Footer まで書いてから rename して公開される。そのため、確定済みのファイルを読むだけならロックは不要である。ただし、ストアを開かずに読み取る場合は、読み取り中にコンパクションやリテンションでファイルが削除されることがある。読み取りに失敗した場合は、一覧を取り直してから再試行する。`.tmp` は読まないこと。コミット済みのファイルだけを読むことは、呼び出し側の責務である。

#### `timestampToDate(microseconds)`

UTC のマイクロ秒を `Date` にする。`Date` はミリ秒までしか表せないため、1 ms 未満は過去側へ切り下げられる。

## 関連ドキュメント

- [Ake リテンション仕様](RETENTION.md)
- [ベンチマーク](BENCHMARK.md)
