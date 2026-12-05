# Ake の API リファレンス

Ake は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析するためのストアである。公開 API は 2 層に分かれる。

- 高レベル `@shiguredo/ake`: 通常の利用者向け。Hive、パーティション、パスを意識させない
- 低レベル `@shiguredo/ake/api`: パーティションの幅、初期の実時刻、前方ジャンプ制限、時計の通知、コンパクションを細かく制御したい利用者向け

## 高レベル `@shiguredo/ake`

```typescript
import { Store } from "@shiguredo/ake";
```

### `Store.open(options, internal?)`

ストアを開く。`internal` は内部設定 (E2E / benchmark 用) であり、公開 API としては扱わない。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `directory` | `string` | OPFS の直下に作るディレクトリの名前 |
| `retention.maxAgeMs` | `number` | 期限切れにするまでのリテンションの期間 (ミリ秒)。パーティション幅 (既定値は 1 時間) 以上。実際に残るのは最大 `maxAgeMs + 1 時間 + ティック間隔`。省略するとストア全体としてはドロップしない |

戻り値の `Store` は次のものを持つ。

- `table(name, schema, options?)`: テーブルを取得する。`options.retention.maxAgeMs` でテーブルごとのリテンションを指定できる。省略するとストア全体の設定を使う。パーティション幅以上、かつストア全体のリテンション以下でなければならない (ストア全体の設定が無い場合は上限なし)。2 つ目のタブも同じ値を指定する必要がある
- `jsonTable(name, schema, options?)`: JSON のテキストを行として取り込むテーブルを取得する。リテンションの指定は `table()` と同じ
- `onDropped`: 保存できずに捨てた行の通知
- `onRetentionDrop`: 期限切れのパーティションをドロップしたときの通知。`table`、`droppedBeforeMs`、`segments`、`bytes` を持つ。`droppedBeforeMs` はドロップしたパーティションの終了時刻であり、リテンションの境界ではない
- `onRetentionDropFailed`: ドロップに失敗したときの通知。次のティックで再試行する
- `onTableError`: テーブルの作成に失敗したときの通知。`name` と `message` を持つ
- `startupDrops`: 起動時にストア全体のリテンションでドロップ待ちだった期限切れデータの概要。`partitions`、`segments`、`bytes` を持つ。テーブルごとの短いリテンションによるドロップは含まない。2 つ目のタブでは 0 になる。復旧時にドロップ待ちだったものが 8 個を超える場合、超えた分は後続のティックで 8 個ずつドロップされ、`onRetentionDrop` で通知され得る。復旧時に発行した最大 8 個は概要に含まれ、高レベル API のイベントでは通知されない
- `snapshot()`: 確定済みのセグメントの一覧を返す。`Snapshot.getFile(segment)` でセグメントのファイルを取得する
- `Store.storageStatus()`: ストレージの利用状況を返す静的メソッド
- `retentionMaxAgeMs`: エンジンが実際に使っているストア全体のリテンションの期間 (ミリ秒)。指定していない場合は `undefined`
- `droppedRows`: 保存できずに捨てた行の数
- `commit()`: 追加した行を Parquet として確定する
- `compact()`: 小さなセグメントをまとめる。呼び出さない場合は自動でも行うが、自動の場合はリテンションの期間を過ぎた (次の 1 パーティション幅の間に削除される) パーティションを対象にしない。入力のパーティションが期限切れになるとリジェクトする
- `close()`: ストアを閉じる
- `Store.destroy(directory)`: ストアのディレクトリと、その中のすべてのファイルを削除する静的メソッド。開いているストアがあるとリジェクトする

### テーブル

`Store.table()` は次のものを持つ。

- `append(row)`: 行を追加する
- `appendBatch(columns)`: カラム単位で行を追加する
- `flush()`: ここまでの行をエンジンへ送る。確定は `Store.commit()`

`Store.jsonTable()` が返す `JsonTable` は `appendJson(text)` で JSON のテキストを追加し、`flush()` でエンジンへ送る。`snapshot()` が返す `Snapshot.segments` の各要素 (`SegmentInfo`) は `id`、`table`、`partitionStartMs`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。

## 低レベル `@shiguredo/ake/api`

```typescript
import { EngineRunner, OpfsStorage, loadWasm } from "@shiguredo/ake/api";
```

### `loadWasm(url?)`

エンジンの Wasm を読み込む。`url` を省略すると配布物に含まれる Wasm を使う。

### `OpfsStorage.open(directory)`

OPFS のストアのルートを開く。同じディレクトリを同時に開いてよいエンジンは 1 つだけであり、他のワーカーやエンジンが開いている場合はリジェクトする。`StorageBackend` を実装して別のストレージを使うこともできるが、その場合は排他を呼び出し側で行う。

### `EngineRunner.start(wasm, storage, options, listener)`

エンジンを起動する。戻り値は `runner` と `startupDrops`、`deletedIncompleteSegments` を持つ。排他は `OpfsStorage.open` が行う。

`EngineOptions` は次を持つ。

| 設定 | 型 | 説明 |
| --- | --- | --- |
| `rowGroupTargetBytes` | `number` | ローグループの目標サイズ (バイト) |
| `rowGroupIntervalMs` | `number` | ローグループを書き出す間隔 (ミリ秒) |
| `segmentMaxBytes` | `number` | セグメントの最大サイズ (バイト) |
| `segmentIntervalMs` | `number` | セグメントを切り替える間隔 (ミリ秒) |
| `maxPendingIoBytes` | `number` | 同時に進行させる I/O の上限 (バイト) |
| `partitionMs` | `number` | パーティションの幅 (ミリ秒)。省略できます。変更すると既存ストアは開けません |
| `initialWallMs` | `number` | 起動時の実時刻 (エポックミリ秒)。省略すると `Date.now()` になります |
| `maxWallJumpMs` | `number` | 実時刻の前方ジャンプとして許容する最大のずれ (ミリ秒)。省略できます |
| `retentionMaxAgeMs` | `number` | ストア全体のリテンションの期間。省略または 0 の場合はドロップしません。テーブルごとの設定はこれ以下でなければなりません |
| `compactionMinSegments` | `number` | 自動でまとめるセグメント数の下限。0 で自動まとめを止める |
| `compression` | `Compression` | Parquet の圧縮方式 |
| `statistics` | `boolean` | Parquet に統計情報を書き込むかどうか |

`EngineListener` は次を持つ。

- `onSegmentFailed`: セグメントを保存できなかったときの通知
- `onPartitionDropped`: 期限切れのパーティションをドロップしたときの通知。`table`、`partitionStartMs`、`segments`、`bytes` を持つ
- `onPartitionDropFailed`: ドロップに失敗したときの通知

### `EngineRunner` のメソッド

- `createTable(name, fields, retentionMaxAgeMs?)`: テーブルを作る。`retentionMaxAgeMs` でテーブルごとのリテンションを指定できる。パーティション幅以上、かつストア全体のリテンション以下でなければならない
- `createJsonTable(name, columns, payload, retentionMaxAgeMs?)`: JSON を取り込むテーブルを作る
- `append(table, columns)`: 行を追加する
- `appendJson(table, texts)`: JSON のテキストを追加する
- `appendJsonEncoded(table, data, lengths)`: エンコード済みの JSON のテキストを追加する
- `commit()`: 行を確定する
- `tick(monotonicMs, wallMs?)`: 時刻を通知する。`wallMs` を省略すると `monotonicMs` を実時刻として使う。`initialWallMs` を省略すると起点が `Date.now()` になるため、`wallMs` を省略してもリテンションは進まない。ただし `initialWallMs: 0` の場合は単調時計で進む。リテンションを進めるには `wallMs` を明示する
- `pump()`: 進行中の I/O を進める
- `compact()`: 小さなセグメントをまとめる。入力のパーティションが期限切れになるとリジェクトする
- `segments()`: 確定済みのセグメントを返す
- `close()`: エンジンを閉じる

### `AkeEngine` と `wasmUrl`

`AkeEngine` は Wasm のエンジンを直接扱う低レベル API である。`wasmUrl` は配布物に含まれる Wasm の URL である。通常は `EngineRunner` を使う。

### `StorageBackend`

ストレージの実装が満たすインターフェースである。`create`、`list`、`read`、`write`、`sync`、`rename`、`delete`、`deleteDirectory`、`close` を持つ。`deleteDirectory` はディレクトリの中のファイルを再帰的に削除する。リテンションのドロップはこのメソッドを使うため、独自の実装では必ず実装する。

同じストアへの I/O は、同時に実行しないこと。エンジンは操作の完了順を前提にしておらず、削除の後に前の書き込みが完了すると、ドロップしたパーティションにファイルが残ることがある。`EngineRunner` は 1 つずつ実行する。

## 関連ドキュメント

- [Ake リテンション仕様](RETENTION.md)
- [ベンチマーク](BENCHMARK.md)
