# Ake リテンション仕様

## 1. 目的

Ake の主目的は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析できることである。リテンションは、ストレージを有限に保つための補助機能である。行の不変性、追記の性能、コミットの耐久性、複数のタブからの利用、復旧を壊さないことを条件とする。

通常は `@shiguredo/ake` の `Store` を使う。Iceberg のカタログが参照するデータを安全に回収する。低レベル API と Rust のリテンションは、カタログを使わずに Parquet を直接管理する用途に限る。同じディレクトリに両方のリテンションを設定しない。

Ake は行単位の更新と削除を行わない。リテンションは、指定した期間を過ぎたパーティションを丸ごとドロップするライフサイクル操作として実装する。

### Iceberg ストアで使う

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

- 保持期間は行の時刻カラムではなく、受け付けたパーティションの終了時刻から数える。既定のパーティション幅は 1 時間である
- `retention` を省略するか `false` を渡すと、経過時間ではデータを削除しない。設定は保存しない。同じストアを同時に開くタブでは同じ設定を渡す
- パーティションの期限が来ると、Ake はそのデータファイルを参照しない Iceberg の削除スナップショットを公開する。古いスナップショットも、期限切れのパーティションを参照していれば `snapshotRetentionCount` にかかわらず期限切れになる。全データが期限切れになっても、テーブルは空の状態で残る
- 版の切り替えとファイルの削除待ちを IndexedDB にまとめて記録する。読み取り中のファイルは削除せず、参照されなくなった Parquet だけを OPFS から削除する。コンパクションで置き換えたファイルも、過去版の参照がなくなった後に同じ方法で回収する
- 追記がなくても、保守周期で回収する。すでに参照を外したファイルの削除は、開き直したときにも再試行する。ブラウザが閉じている間、スナップショットが開いている間、タブの処理が一時停止している間、削除の I/O が失敗している間は回収が遅れる

判定には、ストアのワーカーが起動したときの実時刻に、その後の単調時計の経過を加えた時刻を使う。起動後に実時計が変わっても判定には影響しない。復旧したデータは、実時計が大きく進んだ状態で起動したときにすぐ失わないよう、ワーカーの起動から少なくとも保持期間と同じ長さの猶予を置く。起動時点で期限切れに見えた現行スナップショットのデータ量は `store.startupExpiryCandidates` で確認できる。猶予が過ぎる前に再起動を繰り返すと、復旧したデータの回収は遅れる。

Iceberg のスナップショットの期限切れだけでは、最新の版に含まれる行は消えない。`retention` はデータを最新の版から外した上で、Iceberg のメンテナンスと同じく参照のなくなったファイルを回収する。詳しくは [Apache Iceberg のメンテナンス](https://iceberg.apache.org/docs/latest/maintenance/) を参照する。

以降の節では、カタログを使わない低レベル API と Rust のリテンションを説明する。

## 2. 用語

- パーティション: 一定の時間幅に受け付けた行をまとめる単位
- アクティブパーティション: 現在の追記先のパーティション
- ドロップ: 期限切れのパーティションを確定済みの一覧から外し、ディレクトリを削除すること
- ロジカルウォール: リテンションの判定に使う時刻。起動時の実時刻に、起動からの単調時計の経過を加えた値
- 期限切れ候補: 起動した実時刻の上では期限切れに見えるが、起動直後の猶予のため残しているパーティション

## 3. 保存形式

パーティションは、パーティションの幅と開始時刻をディレクトリ名に持つ [Apache Hive 形式](https://hive.apache.org/) で保存する。

```text
tables/<table>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/<segment>.parquet
```

`partition_ms` はパーティションの幅、`partition_start_ms` はパーティションの開始時刻である。`partition_start_ms` は `partition_ms` の倍数になる。リテンションを指定していないストアでも、パーティションは常にこの形式で作る。

パーティションの幅を変えると、パスに埋め込まれた幅と設定が一致しなくなるため、既存のストアは開けなくなる。復旧は、ファイルを列挙できなかった場合、旧レイアウトのセグメントを見つけた場合、幅が設定と違う場合、開始時刻が幅の倍数でない場合に失敗する。復旧に失敗したエンジンは利用できない。

DuckDB は、`hive_partitioning` を有効にすると、パスにある `key=value` のディレクトリ名をカラムとして読める。`partition_ms` と `partition_start_ms` は、このためのパーティションの列として予約している。テーブルのカラム名には使えない。

### 低レベル API のパスを DuckDB で扱う

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
// runner と storage は起動済みの EngineRunner と、それが使う OpfsStorage
const names: string[] = [];
for (const segment of runner.segments().filter((item) => item.table === "logs")) {
  const file = await storage.getFile(segment.path);
  await database.registerFileHandle(segment.path, file, DuckDBDataProtocol.BROWSER_FILEREADER, true);
  names.push(`'${segment.path}'`);
}

const connection = await database.connect();
const result = await connection.query(
  `SELECT partition_start_ms, count(*) AS rows
   FROM read_parquet([${names.join(", ")}], hive_partitioning = true)
   GROUP BY partition_start_ms`,
);
```

高レベル API で DuckDB にファイルを渡す例は [README](../README.md#duckdb-wasm-から読む) を参照する。

## 4. 設定

保持期間は、ストアを開くときに確定する。開いた後に変えることはできず、次に開くときに指定し直す。設定は保存しない。パーティションの幅も、ストアを開くときに確定する。

- パーティションの幅は `partitionMs` で指定する。省略すると 1 時間になる。幅は保存形式 (Apache Hive 形式のパス) に入るため、ストアを作った後に変えることはできず、既存のストアと違う幅では開けない。同じストアを開くタブは、すべて同じ値を指定する
- ストア全体の保持期間は `maxAgeMs` で指定する。省略すると、ストア全体としてはドロップしない
- テーブルごとの保持期間は `tableMaxAgeMs` で指定する。ここにないテーブルは、ストア全体の保持期間を使う
- 保持期間は、どちらもパーティションの幅以上でなければならない
- ストア全体の保持期間がある場合、テーブルごとの保持期間はそれ以下でなければならない
- ストア全体の保持期間がない場合、上限はない。テーブルごとの保持期間を指定したテーブルだけをドロップする

```typescript
import { Store } from "@shiguredo/ake/api";

const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 3_600_000,
    tableMaxAgeMs: {
      debug_logs: 24 * 3_600_000,
    },
  },
});
```

`retention` を省略した場合、最初に開いたタブではドロップしない。`false` を指定すると、リテンションなしを明示したものとして扱う。空のオブジェクトも `false` と同じである。

同じディレクトリを開いているタブがある場合、後から開くタブは同じエンジンを共有する。保持期間を省略すると起動済みの設定を引き継ぎ、違う設定を明示すると接続できない。既存の設定に保持期間がある場合に `false` を指定したときも同じである。保持期間の不一致は `isStoreRetentionConflictError` で判別できる。実際に使っている設定は `store.retention` で取得できる。

`EngineRunner` と Rust でも、保持期間はエンジンの起動時に確定する。テーブルを作るときに保持期間を指定することはできない。復旧したデータの期限切れの判定にも、この設定を使う。

## 5. 判定

エンジンはティックごとの実時刻を受け取らない。起動時の実時刻 `initial_wall_ms` に、起動からの単調時計の経過を加えた値をロジカルウォールとして使う。低レベル JavaScript では、`initialClock` の `wallMs` と `monotonicMs` がこの起点になる。

起動後に実時刻が変わっても、ロジカルウォールには反映しない。単調時計の値は起動時や前に受け付けた値を下回ってはならない。下回る値は拒否し、状態は変えない。行を受け付ける時刻も同じ時計で測り、次のパーティションに達していれば、追記先をその場で切り替える。

期限切れの条件は、パーティションの終了時刻に保持期間を加えた値がロジカルウォール以下であることである。パーティションの終了時刻は `partition_start_ms + partition_ms` になる。ただし、次の 2 つのパーティションは除く。

- アクティブパーティション
- 書き込みや同期が終わっていないセグメントがあるパーティション

保持期間はパーティションの終了時刻から数える。その中で早く追加した行ほど、期限の判定まで長く残る。稼働中に追加した行では、保持期間から、保持期間にパーティションの幅を加えた時間までが判定の目安になる。その後のティックで判定するため、実際に一覧から外れる時刻やファイルの削除が終わる時刻の上限ではない。

### 起動直後の猶予

起動した直後は、保存されているデータが実時刻の上で期限切れに見えても、物理的にドロップしない。エンジンが起動してから、そのテーブルの保持期間と同じだけ単調時計が進むまでは残す。実時刻が大きく進んだ状態で再起動しても、データをすぐには失わないためである。

この猶予の間、期限切れに見えるパーティションは確定済みの一覧に残り、読み取りの対象にもなる。猶予の経過とパーティションの期限の両方を満たすと、ドロップの対象になる。保持期間に達する前に再起動を繰り返すと、復旧したデータのドロップは遅れる。稼働中に追加した行では、パーティションの期限が来る時点で猶予も過ぎているため、追加の待ち時間にはならない。

起動した時点で期限切れに見えたデータの概要は、JavaScript では `startupExpiryCandidates`、Rust では `Notification::Ready` の `expiry_candidate_*` で知らせる。起動時点の集計であり、ドロップの完了件数でも、現在残っている件数でもない。同じエンジンを共有するタブは同じ値を受け取る。

未来の開始時刻を持つパーティションのセグメントがストアにあっても、起動した実時刻から決めたパーティションがアクティブになる。ファイルの存在によってアクティブパーティションを先へ進めることはない。時計がその開始時刻に達したら、復旧した連番の続きから書く。

## 6. ドロップの実行

期限切れの判定とドロップの依頼は、ティックのときだけ行う。Rust では `Event::Tick`、`EngineRunner` では `tick()` を使う。低レベルの `Store` ではワーカーが定期的にティックを送る。

- 同時に依頼するディレクトリの削除は 1 件だけであり、1 回のティックで依頼する削除も 1 件だけにする。残りは後続のティックで処理する
- 失敗したパーティションは待ち行列の末尾へ戻す。特定のパーティションが後続を追い越し続けないようにするためである
- ドロップの対象になったパーティションには、新しいセグメントを作らない

同じ起動の間は、ドロップの対象になったパーティションのセグメントを、確定済みの一覧からまとめて外す。ディレクトリの削除が終わっていなくても、`segments()` や `snapshot()` には現れない。物理的な削除はディレクトリを再帰的に消す操作であり、原子的ではない。途中で失敗すると、一部のファイルだけが残ることがある。失敗は通知し、次のティック以降に再試行する。物理的な削除が終わるまでの時間に上限はない。

ディレクトリの削除を終える前にエンジンが終了すると、残ったファイルが次の起動の一覧に現れることがある。残ったデータにも、新しいエンジンの設定と猶予を適用する。

コンパクション中のパーティションが期限切れになると、そのパーティションの書き直しを中止してからドロップする。JavaScript でまとめ直しを依頼している場合は、期限切れになっていないセグメントの処理を続ける。Rust では、物理的なドロップの結果とは別に `Notification::CompactionCancelledByRetention` を通知する。

自動のコンパクションは、書き直してもすぐにドロップされるパーティションを最初から対象にしない。

## 7. 通知と概要

| 名前 | 内容 |
| --- | --- |
| `PartitionDropped` | 期限切れのパーティションをドロップした。`table`、`partition_start_ms`、`segments`、`bytes` を持つ |
| `PartitionDropFailed` | ドロップに失敗した。失敗したパーティションは待ち行列の末尾へ戻り、次のティック以降に再試行する |
| `startupExpiryCandidates` / `Ready` | 起動した時点で期限切れに見えるが、猶予のため残しているデータの概要。低レベル JavaScript では `startupExpiryCandidates`、Rust では `Notification::Ready` の `expiry_candidate_partitions`、`expiry_candidate_segments`、`expiry_candidate_bytes` で受け取る |

低レベルの `Store` の `onRetentionDrop` と `onRetentionDropFailed` は、テーブル名、セグメント数、バイト数、対象のパーティションの終了時刻を渡す。終了時刻は `droppedBeforeMs` であり、保持期間の境界ではない。

コミットはリテンションとは別である。`commit()` の完了は、依頼した時点までの行が一度は確定済みのセグメントとして公開されたことを示す。公開の後にリテンションでドロップされても、コミットの結果は変わらない。

## 8. API

### 低レベル JavaScript の `Store` (`@shiguredo/ake/api`)

```typescript
import { Store } from "@shiguredo/ake/api";

const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 3_600_000,
    tableMaxAgeMs: {
      debug_logs: 24 * 3_600_000,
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
  console.log(drop.table, drop.segments, drop.bytes, drop.droppedBeforeMs);
};
store.onRetentionDropFailed = (failed) => {
  console.log(failed.table, failed.segments, failed.bytes);
};

console.log(store.retention);
console.log(store.startupExpiryCandidates);
```

パーティションの幅を指定する場合は、`partitionMs` を使う。既定値は 1 時間であり、保持期間はこの値以上にする。

2 つ目のタブで、既に開いているストアと違う保持期間を明示した場合を判別できる。

```typescript
import { Store, isStoreRetentionConflictError } from "@shiguredo/ake/api";

try {
  await Store.open({
    directory: "ake",
    retention: { maxAgeMs: 24 * 3_600_000 },
  });
} catch (error) {
  if (isStoreRetentionConflictError(error)) {
    console.log("retention differs from the already open store");
  }
}
```

### 低レベル JavaScript の `EngineRunner` (`@shiguredo/ake/api`)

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

console.log(startupExpiryCandidates);

runner.tick(performance.now());
```

`tick` と `append`、`appendJson`、`appendJsonEncoded` には、`initialClock.monotonicMs` を起点にした同じ単調時計の値を渡す。値は起点以上で、前に渡した値以上でなければならない。

### Rust

Rust のエンジンは自身で時計を読まない。実時刻に合わせて保存する場合は、起動時に実時刻と単調時計を取得して渡す。`initial_wall_ms` のデフォルト値は 0 であり、そのまま使うと Unix エポックを起点とするパーティションに書く。将来、実時刻を指定して開き直すと、そのデータは起動時の猶予を過ぎた後にドロップの対象になり得る。

```rust
use std::collections::BTreeMap;

use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::event::Event;
use ake::notification::Notification;

let mut config = EngineConfig::new();
config.partition_ms = 3_600_000;
// 起動した時点の実時刻と単調時計の値
config.initial_wall_ms = now_wall_ms;
config.initial_monotonic_ms = now_monotonic_ms;
config.retention = Retention {
    max_age_ms: Some(7 * 24 * 3_600_000),
    table_max_age_ms: BTreeMap::from([("debug_logs".to_string(), 24 * 3_600_000)]),
};

let mut engine = Engine::new(config)?;
// Action::List と Event::Listed を処理して起動時の復旧を終えた後、
// Notification::Ready で期限切れ候補の概要を受け取れる
if let Some(Notification::Ready {
    expiry_candidate_partitions,
    expiry_candidate_segments,
    expiry_candidate_bytes,
    ..
}) = engine.poll_notification()
{
    println!(
        "{expiry_candidate_partitions} partitions, {expiry_candidate_segments} segments, {expiry_candidate_bytes} bytes"
    );
}

// table と batch は作成済みとする。行を追加するときも、同じ単調時計の値を渡す
engine.append(table, &batch, now_monotonic_ms)?;
engine.handle_event(Event::Tick {
    now_ms: next_monotonic_ms,
})?;
```

- 起動時に、保持期間がパーティションの幅未満なら `RetentionShorterThanPartition`、テーブルごとの期間がストア全体の期間を超えていれば `TableRetentionExceedsStore`、保持期間を指定したテーブル名が不正なら `InvalidName` を返す
- `SegmentInfo` は `path`、`table`、`partition_ms`、`partition_start_ms`、`sequence`、`last_sequence`、`num_bytes`、`num_rows` を持つ
- ドロップの通知は `Notification::PartitionDropped` と `Notification::PartitionDropFailed` である

## 9. Iceberg カタログとの関係

- 期限切れの判定とドロップは、エンジンが確定済みの一覧に対して行う
- ドロップしたセグメントは、次にカタログを公開するまで Iceberg の現在のスナップショットに残る
  - IcebergStore は、ドロップの後に commit する (自動コミットを含む) と、新しいスナップショットを公開する
- カタログのどのバージョンからも参照されなくなったファイルは、ストアを閉じたときの GC で削除する
  - ほかのタブが同じストアを開いている間は、GC を実行しない
- 保持している過去のバージョンが参照するファイルは、GC でも削除しない

## 10. 不変条件

- アクティブパーティションはドロップしない
- 書き込みや同期が終わっていないセグメントがあるパーティションは、セグメントが確定するまでドロップしない
- ドロップはパーティション単位であり、行単位の削除はしない
- 同じ起動の間は、ドロップの対象になったパーティションのセグメントを一覧に残さない
- 物理的な削除を終える時刻は保証しない。ドロップ完了は削除が成功してから通知する
- 単調時計は後退させない
