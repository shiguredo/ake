# Ake の API リファレンス

Ake は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析するためのストアである。公開 API は 2 層に分かれる。

- 高レベル `@shiguredo/ake`: 通常の利用者向け。テーブルの書き込みとスナップショットの読み取りに、内部のパスは必要ない
- 低レベル `@shiguredo/ake/api`: パーティションの幅、起動時の時計、I/O、コンパクションを細かく制御したい利用者向け

## 高レベル `@shiguredo/ake`

```typescript
import { Store, isStoreRetentionConflictError } from "@shiguredo/ake";

const store = await Store.open({
  directory: "ake",
  retention: { maxAgeMs: 7 * 24 * 3_600_000 },
});

const stats = await store.table("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
});

stats.append({ timestamp_ms: Date.now(), kind: "audio" });
await store.commit();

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
| `partitionMs` | `number` | パーティションの幅 (ミリ秒)。正の安全な整数。既定は `3_600_000` (1 時間)。既存のストアと違う幅では開けない。同じストアを開くタブは、すべて同じ値を指定する |
| `retention` | `false \| RetentionOptions` | ストア全体とテーブルごとの保持期間。省略した場合は、最初に開くタブではドロップしない |

`RetentionOptions` は次のものを持つ。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `maxAgeMs` | `number` | テーブルごとに指定しなかったときの保持期間。単位はミリ秒。`partitionMs` 以上の安全な整数を指定する。デフォルトでは未設定 |
| `tableMaxAgeMs` | `Readonly<Record<string, number>>` | テーブル名ごとの保持期間。単位はミリ秒。`partitionMs` 以上の安全な整数で、`maxAgeMs` がある場合はその値以下 |

`Store.open` の引数は `{ directory: string; partitionMs?: number; retention?: false | RetentionOptions }` である。

パーティションの幅は、ストアを開くときに確定する。幅は保存形式 (Hive のパス) に入るため、開いた後に変えることはできず、既存のストアと違う幅ではリジェクトする。保持期間も、ストアを開くときに確定する。開いた後に変えることはできない。設定は保存しないため、次に開くときに指定し直す。テーブルを作るときに保持期間を指定することはできない。

同じストアを開いているタブがある場合、エンジンの設定は最初に開いたタブのものを使う。`partitionMs` は、すべてのタブで同じ値を指定する。2 つ目のタブが `retention` を省略すると、既存の設定を引き継ぐ。`false` を指定すると、リテンションなしを明示したものとして扱う。空のオブジェクトも `false` と同じである。明示した設定が既存の設定と違う場合はリジェクトし、そのことは `isStoreRetentionConflictError` で判別できる。

アプリの更新後、別の版のワーカーがストアを開いている間は、新しい版から同じストアを開けない。古いタブをすべて閉じるか更新し、排他が解放されてから開き直す。

```typescript
const store = await Store.open({
  directory: "ake",
  retention: {
    maxAgeMs: 7 * 24 * 3_600_000,
    tableMaxAgeMs: { debug_logs: 24 * 3_600_000 },
  },
});
```

### `Store`

戻り値の `Store` は次のものを持つ。

| API | 内容 |
| --- | --- |
| `table(name, schema)` | テーブルを取得する。登録が成功してから解決する。同じエンジンで登録済みの名前は、カラムの順序と種別を含めて定義が一致するときだけ取得できる |
| `jsonTable(name, schema)` | JSON のテキストを行として取り込むテーブルを取得する。登録が成功してから解決する |
| `onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `onRetentionDrop` | 期限切れのパーティションをドロップしたときに呼ばれる関数を設定する。`table`、`segments`、`bytes`、`droppedBeforeMs` を受け取る |
| `onRetentionDropFailed` | ドロップに失敗したときに呼ばれる関数を設定する。受け取る内容は `onRetentionDrop` と同じで、ドロップは次のティック以降に再試行する |
| `startupExpiryCandidates` | 起動時に期限切れに見えたデータの概要。`partitions`、`segments`、`bytes` を持つ。同じエンジンを共有するタブには同じ値を返し、ドロップ後も変化しない |
| `retention` | エンジンが実際に使っている保持期間。指定していない場合は `undefined`。2 つ目のタブが省略した場合は、最初に開いたタブの値になる |
| `droppedRows` | 保存できずに捨てた行の数 |
| `commit()` | 追加した行を Parquet として確定する |
| `compact()` | 小さなセグメントをまとめる。重なった依頼は処理と結果を共有する。処理中に期限切れになった入力は飛ばし、残りをまとめる |
| `snapshot()` | 確定済みのセグメントの一覧を取得する |
| `close()` | ストアを閉じる。最後のタブは排他の解放を待つ。ストレージの後始末に失敗した場合は、閉じた上でリジェクトする |
| `Store.destroy(directory)` | ストアのディレクトリと、その中のすべてのファイルを削除する静的メソッド。開いているストアがあるとリジェクトする |
| `Store.storageStatus()` | ストレージの利用状況を返す静的メソッド |
| `isStoreRetentionConflictError(error)` | エラーが、既に開いているストアとの保持期間の不一致を表すかどうかを返す |

`table` と `jsonTable` は非同期である。テーブルの作成に失敗した場合は、返された Promise がリジェクトする。

スキーマは保存しない。すべてのタブを閉じてエンジンを起動し直すと、以前とは別の定義を登録できる。その場合、同じテーブルに異なるスキーマの Parquet ファイルが混在する。

`onRetentionDrop` が受け取る `droppedBeforeMs` は、ドロップしたパーティションの終了時刻である。保持期間の境界ではない。

`commit()` の完了は、依頼した時点までの行が一度は確定済みのセグメントとして公開されたことを示す。公開の後にリテンションでドロップされても、コミットの結果は変わらない。

### テーブル

`table()` が返す `Table` は次のものを持つ。

- `append(row)`: 行を追加する
- `appendBatch(columns)`: カラム単位で行を追加する
- `flush()`: ここまでの行をエンジンへ送る。確定は `Store.commit()`

`jsonTable()` が返す `JsonTable` は `appendJson(text)` で JSON のテキストを追加し、`flush()` でエンジンへ送る。

元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない。

### スナップショット

`snapshot()` は、取得した時点で確定済みだったセグメントの一覧を返す。`segments` の各要素 `SegmentInfo` は、`id`、`table`、`partitionMs`、`partitionStartMs`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。

スナップショットは、取得したときに開いていたストアに属する。`getFile(segment)` には、その一覧で得た `SegmentInfo` をそのまま渡す。元のストアや一覧を閉じ始めたら取得できない。返された `File` は固定されないため、コンパクションやリテンションで読めなくなったときは一覧を取り直す。

## 低レベル `@shiguredo/ake/api`

```typescript
import { EngineRunner, OpfsStorage, loadWasm } from "@shiguredo/ake/api";
```

### `loadWasm(url?)`

エンジンの Wasm を読み込む。`url` を省略すると配布物に含まれる Wasm を使う。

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
- `segments()`: 確定済みのセグメントを返す
- `close()`: エンジンを閉じる

### `AkeEngine` と `wasmUrl`

`AkeEngine` は Wasm のエンジンを直接扱う低レベル API である。`wasmUrl` は配布物に含まれる Wasm の URL である。通常は `EngineRunner` を使う。

復旧に失敗すると、`EngineRunner.start` は理由を含むエラーでリジェクトする。理由には、ファイルを列挙できなかったこと、旧レイアウトのセグメントがあったこと、パーティションの幅が設定と違うこと、開始時刻が幅の倍数でないことが含まれる。

低レベル API は内部の Hive 形式のパスを扱う。セグメントのパスは `tables/<table>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/<segment>.parquet` である。

### `StorageBackend`

ストレージの実装が満たすインターフェースである。`create`、`list`、`read`、`write`、`sync`、`rename`、`delete`、`deleteDirectory`、`close` を持つ。`deleteDirectory` はディレクトリの中のファイルを再帰的に削除する。リテンションのドロップはこのメソッドを使うため、独自の実装では必ず実装する。

I/O は依頼順に、前の操作の結果を返してから次を実行する。ドロップの後に先行する書き込みが完了すると、ドロップしたパーティションにファイルが残るためである。`EngineRunner` が依頼順を守る。独自のバックエンドを併用する場合は、その経路の操作も同じ順序で実行する。

## 関連ドキュメント

- [Ake リテンション仕様](RETENTION.md)
- [ベンチマーク](BENCHMARK.md)
