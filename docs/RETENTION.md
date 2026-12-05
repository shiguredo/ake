# Ake リテンション仕様

## 1. 目的と範囲

Ake の主目的は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析できることである。リテンションはストレージを有限に保つ補助機能であり、次の制約を守る。

- 行の不変性を壊さない。行単位の更新・削除は行わない
- 追記性能、コミットの耐久性、DuckDB クエリ、複数タブ、復旧を壊さない

リテンションは、指定した期間を過ぎたパーティションを丸ごとドロップする。ドロップは行単位の削除とは区別されるライフサイクル操作である。

## 2. 用語

- パーティション: 追記先を時間で区切った単位。幅は `partition_ms` で決まる
- アクティブパーティション: 現在の追記先のパーティション
- ドロップ: 期限切れのパーティションのセグメントとディレクトリをまとめて削除すること
- ロジカルウォール: リテンションの判定に使う時刻。外部から注入された実時刻 (`wall_ms`) を、前方ジャンプの制限を適用して進めた値
- スナップショット: ある時点で確定済みだったセグメントの一覧

## 3. ストレージのレイアウト

```text
tables/<table>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/<segment>.parquet
```

- `partition_ms` はパーティションの幅 (ミリ秒)、`partition_start_ms` はパーティションの開始時刻 (エポックミリ秒)
- `partition_ms` はリテンションの有無にかかわらず常に使う
- `partition_ms` を変えると、パスに埋め込まれた幅と一致しなくなるため、既存ストアを開けなくなる

DuckDB-Wasm からは、`hive_partitioning` を有効にすると、パスの `key=value` のディレクトリ名がカラムとして読める。実際のパスは `partition_ms` と `partition_start_ms` の 2 段であり、両方がカラムになる。高レベル API は開始時刻だけを公開するため、次の例では開始時刻の 1 段を使う。

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.snapshot();
const names: string[] = [];
for (const [index, segment] of snapshot.segments.entries()) {
  // File は、ファイル全体をメモリへ読み込まずに登録できる
  const file = await snapshot.getFile(segment);
  // ディレクトリ名を `key=value` にすると、DuckDB がパーティションの値をカラムとして読める
  const name = `partition_start_ms=${segment.partitionStartMs}/segment-${index}.parquet`;
  await database.registerFileHandle(name, file, DuckDBDataProtocol.BROWSER_FILEREADER, true);
  names.push(`'${name}'`);
}
await snapshot.close();

const connection = await database.connect();
const result = await connection.query(
  `SELECT kind, partition_start_ms, count(*) AS rows
   FROM read_parquet([${names.join(", ")}], hive_partitioning = true)
   GROUP BY kind, partition_start_ms`,
);
```

## 4. リテンションの判定

- ストア全体のリテンションは `retention.max_age_ms` で指定する。最初に開くタブが省略した場合、ストア全体としてはドロップしない。2 つ目のタブが省略した場合は、最初に開いたエンジンの値を使う
- テーブルごとのリテンションは、`create_table_with_retention` (Rust) または `Store.table(name, schema, { retention })` (高レベル JS) で指定する
- テーブルごとのリテンションは、ストア全体のリテンション以下でなければならない。ストア全体の設定が無い場合は上限が無く、テーブルごとの設定だけでドロップする
- `max_age_ms >= partition_ms` でなければならない。`max_age_ms == partition_ms` は許すが、実際に残る期間は最大 2 パーティション分の時間になる
- 期限切れの条件は、`partition_start_ms + partition_ms <= logical_wall_ms - max_age_ms` を満たし、かつアクティブパーティションでないことである
- 行の寿命はパーティション内の位置に依存し、最大で `max_age_ms + partition_ms` にティック間隔を加えた時間まで残る。パーティションの後半に追加した行ほど短くなる

## 5. ドロップの実行

- 定期のドロップは `Event::TickWall` でのみ実行する。`Event::Tick` はパーティションの切り替えもドロップもしない。起動時の復旧では、`Event::TickWall` なしで最大 8 個の削除を依頼する
- 1 回のティックで削除を依頼するパーティションは最大 8 個である。超えた分は後続のティックで 8 個ずつ処理する
- 削除に失敗したパーティションは後続の `Event::TickWall` で再試行し、失敗を通知する。1 ティックで再試行するのは最大 4 個であり、残りの枠はまだ試していないパーティションに回す
- リテンションの期間を過ぎた (次の 1 パーティション幅の間に削除される) パーティションは、自動のコンパクションの対象にしない。書き直しても、すぐに削除されるためである
- ドロップの対象になったパーティションには新しいセグメントを作らない

## 6. 保護されるデータ

- アクティブパーティションはドロップしない。書き込み先であるため
- 書き込みや同期が終わっていないセグメントがあるパーティションはドロップしない。セグメントが確定するまで待つ
- コンパクションの入力に期限切れのパーティションが含まれる場合、そのコンパクションを中止してからパーティションをドロップする
- ドロップはパーティション単位であり、パーティション内の行の一部だけを残すことはない

## 7. 起動時の復旧

- 復旧時は、ストア全体のリテンションだけを使って期限切れを判定する。テーブルごとのリテンションは、その接続でテーブルを作った後に適用される
- 起動時にドロップ待ちだった期限切れデータの概要は、`startupDrops` で返す。パーティション数、セグメント数、バイト数を持つ
- `startupDrops` は、ストア全体のリテンションで期限切れになったパーティションの概要であり、テーブルごとの短いリテンションによるドロップは含まない
- 復旧時に発行する削除は最大 8 個である。低レベル API の listener には起動時のドロップも通知され、`startupDrops` と重複して受け取る。高レベル `Store` のタブには、起動完了前のため届かない。8 個を超える分は後続のティックでドロップされ、ドロップの通知が届き得る
- 2 つ目のタブの `startupDrops` は 0 になる。エンジンを起動したタブだけが概要を持つ

## 8. 時計

- エンジンは時計を持たない。時刻は `Event::TickWall { monotonic_ms, wall_ms }` で注入する
- 実時刻の前方ジャンプは、単調時計の進みに `max_wall_jump_ms` を加えた範囲に制限する。既定値は 60 秒
- `initial_wall_ms` は起動時の実時刻である。Rust の `EngineConfig` では 0 が既定値で、0 の場合は最初の `Event::TickWall` の実時刻を基準にする。低レベル JavaScript の `EngineOptions` では省略すると `Date.now()` になる。リテンションを有効にする場合は、起動時刻を設定する

## 9. API

### 高レベル JavaScript (`@shiguredo/ake`)

```ts
const store = await Store.open({
  directory: "my-store",
  retention: { maxAgeMs: 7 * 24 * 3_600_000 },
});

store.onRetentionDrop = (drop) => {
  console.log(drop.table, drop.droppedBeforeMs);
};

store.onRetentionDropFailed = (failed) => {
  console.log(failed.table, failed.droppedBeforeMs);
};

console.log(store.startupDrops);
```

- 公開の第 1 引数 (`StoreOptions`) に `partitionMs`、`maxWallJumpMs` を出さない。Hive / パスも出さない。内部設定の第 2 引数でのみ指定できる。ただし `SegmentInfo.partitionStartMs` は、DuckDB でパーティションの値を読むために出す
- `SegmentInfo` は `id`、`table`、`partitionStartMs`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。ファイルは `Snapshot.getFile()` で解決する
- ドロップのイベントは `table`、`segments`、`bytes`、`droppedBeforeMs` を返す
- 2 つ目のタブは、`maxAgeMs` を省略した場合は最初に開いたエンジンの値を使い、明示的に違う値を指定した場合はリジェクトする
- `Store.destroy(directory)` は、開いているストアがあるとリジェクトする

### 低レベル JavaScript (`@shiguredo/ake/api`)

```ts
import { EngineRunner, OpfsStorage, loadWasm } from "@shiguredo/ake/api";

const wasm = await loadWasm();
const storage = await OpfsStorage.open("my-store");
const { runner, startupDrops } = await EngineRunner.start(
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
    initialWallMs: Date.now(),
    maxWallJumpMs: 60_000,
    retentionMaxAgeMs: 7 * 24 * 3_600_000,
  },
  {
    onSegmentFailed: (path, lostRows) => {
      console.log(path, lostRows);
    },
    onPartitionDropped: (dropped) => {
      console.log(dropped.table, dropped.partitionStartMs);
    },
    onPartitionDropFailed: (failed) => {
      console.log(failed.table, failed.partitionStartMs);
    },
  },
);

console.log(startupDrops);

runner.tick(monotonicMs, wallMs);
await runner.compact();
const segments = runner.segments();
```

- `partitionMs`、`initialWallMs`、`maxWallJumpMs`、`retentionMaxAgeMs` を明示できる
- `onPartitionDropped` と `path` / パーティション付きの `SegmentInfo` を公開する
- `tick` と `compact` を手動で呼べる
- `retentionMaxAgeMs` は `EngineOptions` の入力であり、0 の場合はドロップしない。実効値は高レベル API の `Store.retentionMaxAgeMs` で取得する
- `OpfsStorage.open` はストアの排他ロックを取得し、`close` で解放する
- 高レベル `Store` はこの低レベル API の上に実装する
- `StoreInternalOptions` は E2E / benchmark / examples 用の内部設定であり、公開 API としては扱わない

### Rust

```rust
let mut config = EngineConfig::new();
config.partition_ms = 3_600_000;
config.initial_wall_ms = now;
config.max_wall_jump_ms = 60_000;
config.retention = Some(Retention { max_age_ms: 7 * 24 * 3_600_000 });

SegmentInfo {
    path,
    table,
    partition_ms,
    partition_start_ms,
    sequence,
    last_sequence,
    num_bytes,
    num_rows,
}

Event::TickWall { monotonic_ms, wall_ms }
Notification::PartitionDropped { table, partition_start_ms, segments, bytes }
Notification::PartitionDropFailed { table, partition_start_ms, segments, bytes }
```

- `create_table_with_retention(name, schema, retention)` でテーブルごとのリテンションを指定できる
- `Engine::new` は `InvalidPartitionMs` と `RetentionShorterThanPartition` を返す
- `create_table_with_retention` は `RetentionShorterThanPartition`、`TableRetentionExceedsStore`、`ReservedColumnName`、`NotReady`、`InvalidName`、`DuplicateTable` を返す
- `ReservedColumnName` は、`partition_ms` と `partition_start_ms` を大文字小文字を区別せず予約しているため返る

## 10. 通知

| 通知 | 内容 |
| --- | --- |
| `PartitionDropped` | 期限切れのパーティションをドロップした。`table`、`partition_start_ms`、`segments`、`bytes` を持つ |
| `PartitionDropFailed` | ドロップに失敗した。後続の `Event::TickWall` で再試行する |
| `onRetentionDrop` | 高レベルのドロップ通知。`table`、`segments`、`bytes`、`droppedBeforeMs` を持つ |
| `onRetentionDropFailed` | 高レベルの、ドロップに失敗したときの通知。後続のティックで再試行する |

- `droppedBeforeMs` は、ドロップしたパーティションの終了時刻 (`partition_start_ms + partition_ms`) である。リテンションの境界ではない
- 利用者のコールバックの例外で、エンジンやストアの処理を止めない

## 11. 不変条件

- アクティブパーティションはドロップしない
- 書き込みや同期が終わっていないセグメントがあるパーティションは、セグメントが確定するまでドロップしない
- ドロップはパーティション単位であり、行単位の削除はしない
