---
name: ake-rs
description: "時雨堂の Sans I/O / no_std な追記専用ストレージエンジン ake (Rust クレート) の機能 / API リファレンス。追加された行を Apache Parquet のセグメントとして書き出す Engine の動かし方 (Action / Event / Notification)、EngineConfig、スキーマとカラムのバッチ、JSON の取り込み、コミット、リテンション、コンパクション、ParquetReader、ファイルの配置、エラーに関する質問時に使用。"
---

# ake-rs

Sans I/O / no_std な、追記専用のストレージエンジン。テーブルごとに追加された行を、Apache Parquet のセグメント (ファイル) として書き出す。

## 特徴

- Sans I/O
  - ファイル操作、時計、タイマーに触れず、実行すべき I/O を値として出力する
  - Tokio、同期 I/O、ブラウザの OPFS など、任意のストレージの上で動かせる
- no_std 対応
  - `alloc` だけで動く
- リテンション
  - 指定した期間を過ぎたパーティションを、まとめてドロップする
- 追記専用
  - 行の更新と行単位の削除は行わない (リテンションのドロップを除く)
- Streaming Write
  - ローグループを確定するたびに書き出し、ファイル全体をメモリに保持しない
- Apache Iceberg
  - Iceberg v3 の metadata.json、manifest list、manifest を組み立てる
  - Deletion Vectors の Puffin ファイルを組み立てる
- Apache Parquet
  - Zstandard による圧縮に対応する
  - 保存したファイルは、変換せずに DuckDB で読める
- JSON の取り込み
  - JSON のテキストを VARIANT のカラムに保存し、指定したキーを型付きのカラムにも写す
- コンパクション
  - 小さなセグメントを、行を変えずに 1 つのセグメントへまとめて書き直す
- 不完全なファイルを公開しない
  - Footer まで書き込んで同期した後に、確定済みの名前へ変更する

検索や集計の機能は持たない。保存したファイルは、DuckDB、DuckDB-Wasm、DuckLake で読むことを想定している。

## バージョン情報

| 項目 | 内容 |
| --- | --- |
| crate 名 | `ake` |
| バージョン | 2026.1.0-canary.6 |
| Rust Edition | 2024 |
| 最小 Rust バージョン | 1.95 |
| ライセンス | Apache-2.0 |
| 直接の依存 | `nojson` (JSON のパーサー)、`shiguredo_zstd` (Zstandard) |

ブラウザから使う場合は、`@shiguredo/ake` を使う (ake-js スキル)。`ake` と `@shiguredo/ake` は、常に同じバージョンでリリースする。

このクレートは re-export を行わない。型は、定義しているモジュールから直接 import する。

```rust
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::parquet::schema::{DataType, Field, Schema};
```

## モジュール構成

| モジュール | 役割 |
| --- | --- |
| `engine` | `Engine`。行の追加、コミット、コンパクション、I/O の依頼と結果の受け取り |
| `iceberg` | Iceberg v3 の metadata.json、manifest list、manifest の組み立て |
| `puffin` | Puffin ファイルと Deletion Vectors の組み立て |
| `config` | `EngineConfig`。エンジンの動作設定 |
| `action` | `Action`。エンジンが依頼する I/O 操作 |
| `event` | `Event` と `FileEntry`。外部からエンジンへ通知する出来事 |
| `notification` | `Notification`。エンジンから利用者への通知 |
| `segment` | `SegmentInfo`。確定済みのセグメントの情報 |
| `id` | `TableId`、`OperationId`、`CommitId` |
| `error` | `Error`。エンジンと JSON の変換が返すエラー |
| `json` | JSON のテキストを行にする `JsonMapping` / `JsonBatch` と、`parse` |
| `timestamp` | 時刻の表記を、マイクロ秒へ変換する関数 |
| `parquet::schema` | `Schema`、`Field`、`DataType` |
| `parquet::column` | `Column`、`ColumnBatch`、`Values`、`VariantValue` |
| `parquet::compression` | `Compression` |
| `parquet::encoder` | `ParquetEncoder`、`EncoderOptions`。Parquet のバイト列への逐次エンコード |
| `parquet::reader` | `ParquetReader`。ake が書いた Parquet ファイルの読み出し |
| `parquet::variant` | `Variant` (値の木) と、VARIANT のカラムへ渡すバイト列への `encode`、Shredding する `encode_shredded` |
| `parquet::error` | Parquet のエンコードと読み出しが返すエラー |

## クイックスタート

エンジンは I/O を行わない。`poll_action()` で得た操作を呼び出し側が実行し、その結果を `handle_event()` で通知する。次の例は、メモリ上のバイト列をストレージに見立てている。同じ内容が `examples/memory_store.rs` にあり、`cargo run --example memory_store` で実行できる。

```rust
use std::collections::BTreeMap;

use ake::action::Action;
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};

/// エンジンが依頼する I/O を、依頼がなくなるまでメモリ上で実行する。
fn run(engine: &mut Engine, files: &mut BTreeMap<String, Vec<u8>>) -> Result<(), Error> {
    while let Some(action) = engine.poll_action() {
        let operation = action.operation();
        let event = match action {
            Action::List { .. } => {
                let entries = files
                    .iter()
                    .map(|(path, bytes)| FileEntry {
                        path: path.clone(),
                        size: bytes.len() as u64,
                    })
                    .collect();
                Event::Listed { operation, entries }
            }
            Action::Create { path, .. } => {
                files.insert(path, Vec::new());
                Event::IoCompleted { operation }
            }
            Action::Write { path, bytes, .. } => {
                files.entry(path).or_default().extend(bytes);
                Event::IoCompleted { operation }
            }
            // メモリ上のストレージでは、同期すべきものがない
            Action::Sync { .. } => Event::IoCompleted { operation },
            Action::Rename { from, to, .. } => {
                if let Some(bytes) = files.remove(&from) {
                    files.insert(to, bytes);
                }
                Event::IoCompleted { operation }
            }
            // セグメントをまとめて書き直すときに、確定済みのセグメントの全体を読む
            Action::Read { path, .. } => match files.get(&path) {
                Some(bytes) => Event::ReadCompleted {
                    operation,
                    bytes: bytes.clone(),
                },
                None => Event::IoFailed { operation },
            },
            Action::Delete { path, .. } => {
                files.remove(&path);
                Event::IoCompleted { operation }
            }
            Action::DeleteDirectory { path, .. } => {
                let prefix = format!("{path}/");
                files.retain(|key, _| !key.starts_with(&prefix));
                Event::IoCompleted { operation }
            }
        };
        engine.handle_event(event)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ストレージに見立てた、パスごとのバイト列
    let mut files = BTreeMap::new();
    let mut engine = Engine::new(EngineConfig::new())?;

    // 起動時の復旧 (ファイルの列挙) が終わると、テーブルを作れるようになる
    run(&mut engine, &mut files)?;
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::Ready { .. })
    ));

    let schema = Schema::new(vec![
        Field::new("timestamp_ms", DataType::Int64),
        Field::nullable("rtt_ms", DataType::Float64),
    ])?;
    let table = engine.create_table("rtc_stats", schema)?;

    // 2 行目の rtt_ms は NULL
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1_000, 2_000, 3_000]),
        Column::float64(vec![12.5, 0.0, 13.0]).with_validity(vec![true, false, true])?,
    ])?;
    // 起動時の単調時計の値は 0 である
    engine.append(table, &batch, 0)?;

    // コミットすると、追加した行が確定済みのセグメントとして公開される
    let commit = engine.commit()?;
    run(&mut engine, &mut files)?;
    while let Some(notification) = engine.poll_notification() {
        match notification {
            Notification::SegmentSealed { segment } => println!("sealed: {}", segment.path),
            Notification::CommitCompleted { commit: completed } => assert_eq!(completed, commit),
            other => println!("{other:?}"),
        }
    }

    assert!(files.contains_key(
        "tables/rtc_stats/p/0/000000.parquet"
    ));
    Ok(())
}
```

## エンジンの動かし方

1. `Engine::new(config)` でエンジンを作る
2. `poll_action()` で得た `Action` を、得た順に実行する
3. 実行した結果を、`handle_event()` で通知する
4. `poll_notification()` で `Notification` を受け取る

- エンジンは、最初に `Action::List` を出力する。その結果を通知して `Notification::Ready` を受け取るまで、テーブルの作成や行の追加はできない (`Error::NotReady`)
- エンジンは時計を持たない。時刻の経過は `Event::Tick { now_ms }` で通知する。エンジンは通知された単調時計だけをもとに、ローグループの出力、セグメントのローテーション、パーティションの切り替え、リテンションの判定、自動のコンパクションを判断する
- 単調時計は、起動時の `initial_monotonic_ms` 以上で、前に受け付けた値以上でなければならない。小さくすると `Error::MonotonicTimeWentBackwards` になり、状態は変化しない
- 行を追加するときにも単調時計を渡す。値がパーティションの境界を越えていれば、その場でパーティションを切り替え、追加する行を新しいパーティションへ入れる
- 起動直後は、実時刻の上で期限切れに見える復旧データをドロップしない。起動から保持期間と同じだけ単調時計が進むまでは残し、対象の概要を `Notification::Ready` で知らせる
- 1 つのストアに書き込めるエンジンは 1 つだけである。排他は呼び出し側が行う

| `Engine` のメソッド | 内容 |
| --- | --- |
| `new(config) -> Result<Engine, Error>` | エンジンを作る。設定が不正な場合はエラーを返す |
| `new_keeping_superseded_segments(config) -> Result<Engine, Error>` | 起動時の復旧で、置き換え済みのセグメントを削除せずに残すエンジンを作る。過去のスナップショットが参照するファイルを、復旧の時点では削除できない呼び出し側が使う |
| `create_table(name, schema) -> Result<TableId, Error>` | テーブルを作る。パーティションは `hour` の 1 つだけになる。保持期間は `EngineConfig::retention` で指定する |
| `create_table_with_partition(name, schema, partition) -> Result<TableId, Error>` | 1 つの partition spec を持つテーブルを作る |
| `create_table_with_partitions(name, schema, partitions) -> Result<TableId, Error>` | partition spec の履歴を持つテーブルを作る。既存のストアを開き直すときに、カタログに記録した履歴を渡す。復旧で見つけたセグメントの spec ID と履歴を照合する |
| `alter_table(table, schema) -> Result<(), Error>` | テーブルのスキーマを、末尾へのカラム追加で広げる。開いているセグメントは先に確定する |
| `alter_partition(table, partition) -> Result<u32, Error>` | partition spec を履歴の末尾へ追加し、現在の spec にして、その ID を返す。履歴に同じ spec があれば追加せずに切り替える。開いているセグメントは先に確定する |
| `append(table, &batch, monotonic_ms) -> Result<(), Error>` | 単調時計の値を添えて行を追加する。エラーを返した場合、バッチは取り込まれていない |
| `append_to_partition(table, partition_start_ms, &batch) -> Result<(), Error>` | 追記先の時間パーティションを明示して行を追加する。受け付けた時刻の時間 transform 1 フィールドだけの spec のテーブルでだけ使える。値 transform のフィールドを持つ spec と複数フィールドの spec では、追記先が行の値から決まるため `ExplicitPartitionNotSupported` になる。`partition_start_ms` は時間 transform のウィンドウに整列していなければ `UnalignedPartition` になる |
| `append_owned(table, batch, monotonic_ms) -> Result<(), Error>` | バッチの所有権を受け取って行を追加する。意味とエラーは `append` と同じだが、エラーを返したときはバッチを失う |
| `commit() -> Result<CommitId, Error>` | それまでに追加した行の確定を依頼する |
| `compact() -> Result<bool, Error>` | コンパクションを始める。進行中のコンパクションがある場合と、まとめられるセグメントがない場合は `false` を返す。復旧が完了していない場合は `Error::NotReady` を返す |
| `rewrite() -> Result<bool, Error>` | 小さなセグメントをまとめて書き直すが、元のセグメントは削除しない。カタログを新しいスナップショットへ切り替えるまで、元のスナップショットを読める状態に保つ |
| `rewrite_tables(tables) -> Result<bool, Error>` | 指定したテーブルのセグメントだけを書き直す。それ以外は `rewrite` と同じである |
| `rewrite_tables_with_lineage(tables, lineage) -> Result<bool, Error>` | 行リネージを保ちながら、指定したテーブルのセグメントを書き直す |
| `rewrite_segments_with_schema(table, paths, schema, lineage, defaults) -> Result<bool, Error>` | 指定したセグメントを、末尾へカラムを追加したスキーマで書き直す。追加したカラムは NULL で埋める。元のセグメントは公開まで一覧に残す。`lineage` は `Option<BTreeMap<String, (i64, i64)>>` であり、`Some` なら行 ID とデータ sequence number を引き継ぎ、`None` なら行リネージのカラムを書かない。まだカタログへ公開していないセグメントは行 ID を持たないため `None` を渡す |
| `remove_sealed(paths) -> Result<usize, Error>` | 指定したパスを確定済みの一覧から外す。ファイルは削除しない |
| `finalize(paths) -> Result<usize, Error>` | `rewrite` で残した元のセグメントを、一覧から外して削除を依頼する |
| `is_compacting() -> bool` | コンパクションが進行中かどうかを返す |
| `handle_event(event) -> Result<(), Error>` | I/O の結果や時刻の経過を通知する |
| `poll_action() -> Option<Action>` | 実行すべき I/O 操作を 1 つ取り出す |
| `poll_notification() -> Option<Notification>` | 通知を 1 つ取り出す |
| `segments() -> &[SegmentInfo]` | 確定済みのセグメントの一覧を返す |
| `table_schema(table) -> Result<&Schema, Error>` | テーブルのスキーマを返す。partition spec のソースのカラム名を解決するために使う |
| `partition_specs(table) -> Result<&PartitionSpecs, Error>` | テーブルの partition spec の履歴と、現在の spec ID を返す。エンジンを共有する利用者が、spec を変更する前に、記録している履歴と照合するために使う |
| `startup_expiry_candidates() -> StartupExpiryCandidates` | 起動した実時刻の上で期限切れに見えるパーティションの概要を返す。テーブルを登録した分を数える |
| `pending_io_bytes() -> u64` | 完了していない書き込みのバイト数を返す |

### Action

エンジンが依頼する I/O 操作。どの操作も `operation` (操作の ID) を持ち、`action.operation()` で取り出せる。パスはストアのルートからの相対パスで、区切り文字は `/` である。途中のディレクトリが存在しない場合は、呼び出し側が作る。

| Action | 内容 | 成功の通知 |
| --- | --- | --- |
| `List` | ストアにあるすべてのファイルを列挙する | `Event::Listed` |
| `Create { path }` | 空のファイルを作る。同じパスのファイルが既にある場合は、中身を空にする | `Event::IoCompleted` |
| `Write { path, offset, bytes }` | ファイルの末尾にバイト列を書き込む。`offset` は、書き込む前のファイルサイズと常に等しい | `Event::IoCompleted` |
| `Sync { path }` | ファイルに書き込んだ内容を、ストレージへ同期する | `Event::IoCompleted` |
| `Rename { from, to }` | ファイルの名前を変える。書き込み中のセグメントを公開するために使う | `Event::IoCompleted` |
| `Read { path }` | ファイルの全体を読む。コンパクションで使う | `Event::ReadCompleted` |
| `Delete { path }` | ファイルを削除する。対象が存在しない場合は、成功として扱ってよい | `Event::IoCompleted` |
| `DeleteDirectory { path }` | ディレクトリを再帰的に削除する。リテンションのドロップで使う | `Event::IoCompleted` |

- `Write` は、すべてのバイトを書き込めた場合だけ成功を通知する。一部しか書き込めなかった場合は、失敗を通知する
- 失敗は、どの操作でも `Event::IoFailed` で通知する

### Event

| Event | 内容 |
| --- | --- |
| `Tick { now_ms }` | 単調時計が進んだ。`initial_monotonic_ms` 以上で、前に受け付けた値以上でなければならない。パーティションの切り替え、期限切れの判定とドロップ、自動のコンパクションはこの通知で進む |
| `IoCompleted { operation }` | I/O 操作が成功した |
| `IoFailed { operation }` | I/O 操作が失敗した |
| `Listed { operation, entries }` | `Action::List` が成功した。`entries` は `FileEntry { path, size }` の並びである |
| `ReadCompleted { operation, bytes }` | `Action::Read` が成功した |

### Notification

| Notification | 内容 |
| --- | --- |
| `Ready { deleted_incomplete_segments, deleted_superseded_segments }` | 起動時の復旧が完了した。削除を依頼した、不完全なセグメントと置き換え済みのセグメントの数を持つ |
| `PartitionDropped { table, partition_start_ms, partition_end_ms, segments, bytes }` | 期限切れのパーティションをドロップした。`partition_end_ms` は次のウィンドウの開始時刻である |
| `PartitionDropFailed { table, partition_start_ms, partition_end_ms, segments, bytes }` | ドロップに失敗した。次の `Event::Tick` 以降に再試行する |
| `RecoveryFailed { reason }` | 起動時の復旧に失敗した。`reason` は `RecoveryFailure` である。このエンジンは利用できない |
| `SegmentSealed { segment }` | セグメントを確定済みとして公開した |
| `SegmentFailed { table, path, lost_rows }` | I/O の失敗によりセグメントを破棄した。このセグメントに追加した行は、すべて失われる |
| `CommitCompleted { commit }` | コミットが完了した。依頼した時点までに追加した行は、すべて確定済みのセグメントになっている |
| `CommitFailed { commit }` | コミットが失敗した。対象のセグメントのうち、少なくとも 1 つが破棄された |
| `CompactionCompleted { segment, replaced }` | コンパクションが完了した。`replaced` は、置き換えた元のセグメントである |
| `CompactionFailed { skipped }` | 読み書きの失敗やスキーマ不一致によりコンパクションを中止した。元のセグメントは変わらない |
| `CompactionCancelledByRetention` | 入力が期限切れになり、コンパクションを中止した。物理的なドロップの結果は別に通知する |

`RecoveryFailure` は `ListFailed` と `LegacyLayout { path }` を持つ。時間 transform のウィンドウへの整列は、テーブルの作成時に `PartitionKindMismatch` として検証する。

`SegmentInfo` は、`path`、`table`、`partition`、`sequence`、`last_sequence`、`num_bytes`、`num_rows` を持つ。`partition` は時間 transform の開始時刻か、値 transform (`identity`、`bucket[N]`、`void`) の結果であり、`partition_start_ms()`、`partition_identity_value()`、`partition_string_identity_value()`、`partition_bucket_value()`、`partition_is_void()`、`partition_is_null()` で取り出す。`partition_is_null()` は、値 transform のソースのカラムが NULL である行のパーティションであることを表す。まとめたセグメントでは、`sequence` が範囲の最初の連番、`last_sequence` が最後の連番になる。起動時に見つけた過去のセグメントの `num_rows` は `None` である。

`PartitionDropped` と `PartitionDropFailed` の `table` は `String`、`SegmentFailed` の `table` は `TableId` である。`PartitionDropped.bytes` と `PartitionDropFailed.bytes` は、合計が `u64` の上限を超えると飽和する。起動した実時刻の上で期限切れに見えるパーティションの概要は、`Engine::startup_expiry_candidates` で取得する。`CompactionFailed.skipped` は `Option<String>` である。

## 設定

`EngineConfig::new()` で既定値の設定を作り、フィールドを書き換える。

| フィールド | 既定値 | 内容 |
| --- | --- | --- |
| `initial_wall_ms` | 0 | 起動時の実時刻 (エポックミリ秒)。ロジカルウォールの起点になる。0 も有効な値である |
| `initial_monotonic_ms` | 0 | 起動したときの単調時計の値 (ミリ秒)。`Event::Tick` と `append` に渡す値の起点になる |
| `retention` | 空 | 保持期間。`Retention { max_age_ms, table_max_age_ms }` を持ち、既定ではストア全体でもテーブルごとでもドロップしない |
| `row_group_target_bytes` | 256 KiB | ローグループを出力する目安のサイズ |
| `row_group_interval_ms` | 5 秒 | ローグループを出力する間隔 |
| `segment_max_bytes` | 32 MiB | セグメントの最大サイズの目安。最後に書き出した row group の分だけ超えることがある |
| `segment_interval_ms` | 5 秒 | セグメントをローテーションする間隔 |
| `max_pending_io_bytes` | 16 MiB | 完了していない書き込みのバイト数の上限。超えている間は、行の追加を `Error::Backpressure` で拒否する |
| `compaction_min_segments` | 12 | コンパクションを自動で始める、まとめられるセグメントの数。0 の場合は自動では始めない。1 を指定した場合は 2 として扱う。自動では、保持期間を過ぎ、猶予が 1 パーティション幅以内に終わるパーティションを対象にしない |
| `encoder.statistics` | `true` | ローグループ単位のカラム統計情報を生成するかどうか |
| `encoder.compression` | `Compression::Zstd` | ページの圧縮方式。`Compression::Zstd` または `Compression::Uncompressed` |
| `encoder.max_row_group_bytes` | 1 GiB | 未確定のローグループとしてバッファリングできる概算サイズの上限 |

- テーブル名には、1 バイト以上 64 バイト以下の ASCII 英数字、`_`、`-` だけを使える
- カラム名には `partition_ms` と `partition_start_ms` を使えない (大文字小文字を区別しない)。以前の Hive 形式のパスを DuckDB の `hive_partitioning` で読むときに現れる名前であるため、予約されている
- 確定していないセグメントの行は、異常終了で失われる。`segment_interval_ms` を短くすると失われる行は減るが、小さなセグメントが増える。増えたセグメントは、コンパクションでまとめる

## リテンション

指定した期間を過ぎたパーティションを、まとめてドロップする。行単位の削除はしない。

保持期間は、エンジンを作るときに `EngineConfig::retention` で確定する。開いた後に変えることはできない。テーブルを作るときに保持期間を指定することはできない。

```rust
use std::collections::BTreeMap;

use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;

let mut config = EngineConfig::new();
// 起動した時点の実時刻と単調時計の値
config.initial_wall_ms = now_wall_ms;
config.initial_monotonic_ms = now_monotonic_ms;
config.retention = Retention {
    max_age_ms: Some(7 * 24 * 3_600_000),
    table_max_age_ms: BTreeMap::from([("debug_logs".to_string(), 24 * 3_600_000)]),
};
let mut engine = Engine::new(config)?;
```

- ストア全体の保持期間は `max_age_ms` で指定する。`None` の場合は、ストア全体としてはドロップしない
- テーブルごとの保持期間は `table_max_age_ms` で指定する。ここにないテーブルは、ストア全体の保持期間を使う
- テーブルごとの保持期間は、パーティションの幅以上であり、ストア全体の保持期間がある場合はそれ以下でなければならない。ストア全体の設定がない場合は上限がない
- 起動時に、テーブルごとの期間がストア全体の期間を超えていれば `TableRetentionExceedsStore`、保持期間を指定したテーブル名が不正なら `InvalidName` を返す。保持期間がテーブルの時間 transform の幅未満なら、テーブルの作成と復旧のときに `RetentionShorterThanPartitionUnit` を返す
- 設定は保存しない。エンジンを作るたびに指定する
- 判定
  - ロジカルウォールは、起動時の実時刻に、起動後に単調時計が進んだ分を加えた値である。起動後に実時刻が変わっても反映しない
  - ロジカルウォールがパーティションの終了時刻から保持期間以上進み、起動後も同じ期間だけ単調時計が進んだときに期限切れになる
  - アクティブパーティションはドロップしない。書き込みや同期が終わっていないセグメントがあるパーティションも、セグメントが確定するまで待つ
  - 判定とドロップは `Event::Tick` でだけ行う。1 回のティックで依頼する削除は 1 件だけであり、同時に依頼する削除も 1 件だけである
  - 削除に失敗した場合は `Notification::PartitionDropFailed` を通知し、待ち行列の末尾に戻して次の `Event::Tick` 以降に再試行する
  - 物理的な削除はディレクトリを再帰的に消す操作であり、原子的ではない。途中で失敗すると一部のファイルが残ることがあり、次の起動で見つかる場合がある
- 起動時
  - 復旧したデータが実時刻の上で期限切れに見えても、起動した直後には物理的なドロップを行わない。起動からそのテーブルの保持期間と同じだけ単調時計が進むまで残す
  - 猶予の間も、対象のセグメントは確定済みの一覧に残る。猶予が過ぎると、通常の期限切れの判定と同じ条件でドロップする
  - 起動した時点で期限切れに見えるものの、猶予のため残しているデータの概要は、テーブルを登録した後に `Engine::startup_expiry_candidates` で返す。ドロップが完了した件数ではない
  - 復旧に失敗した場合は `Notification::RecoveryFailed` を通知し、そのエンジンは利用できない
- 自動のコンパクションは、まもなくドロップされるパーティションを対象にしない。書き直しても、すぐに削除されるためである
- `commit()` の完了は、依頼した時点までの行が一度は確定済みのセグメントとして公開されたことを示す。公開後にドロップされても、コミットの結果は変わらない

## テーブルと行

スキーマは `Schema::new(fields)` で作る。カラムは `Field::new(name, data_type)` (NULL を許容しない) か、`Field::nullable(name, data_type)` (NULL を許容する) で定義する。

| `DataType` | Parquet の型 | `Column` のコンストラクタ |
| --- | --- | --- |
| `Boolean` | BOOLEAN | `Column::boolean(Vec<bool>)` |
| `Int32` | INT32 | `Column::int32(Vec<i32>)` |
| `Int64` | INT64 | `Column::int64(Vec<i64>)` |
| `Float32` | FLOAT | `Column::float32(Vec<f32>)` |
| `Float64` | DOUBLE | `Column::float64(Vec<f64>)` |
| `Binary` | BYTE_ARRAY | `Column::binary(Vec<Vec<u8>>)` |
| `String` | BYTE_ARRAY (STRING) | `Column::string(Vec<String>)` |
| `Timestamp` | INT64 (TIMESTAMP、UTC、マイクロ秒) | `Column::timestamp(Vec<i64>)` |
| `Variant` | VARIANT (`metadata` と `value` を持つグループ) | `Column::variant(Vec<VariantValue>)` |

- 行は、カラム単位の値の並びである `ColumnBatch::new(columns)` として追加する。カラムの並びと型は、スキーマと一致していなければならない
- 行のないバッチは、セグメントを開かない。スキーマの検証だけを行う
- NULL の行は、`column.with_validity(Vec<bool>)` で指定する。`false` の行が NULL になる。NULL の行の値は保存されない
- `Timestamp` は、UTC の 1970-01-01T00:00:00 からのマイクロ秒である。DuckDB では `TIMESTAMP WITH TIME ZONE` として読める
- スキーマは保存しない。エンジンを起動するたびに、テーブルを作るときに渡したものを使う

## JSON の取り込み

JSON のテキスト 1 件を、1 行として取り込める。`JsonMapping` で、JSON の最上位のキーから型付きのカラムへの対応を決め、`JsonBatch` でテキストをバッチにする。テキストの全体は VARIANT のカラムに入るため、行ごとに形が違っていてもよい。

```rust
use ake::json::{JsonColumn, JsonMapping, JsonType, TimestampFormat};

let mapping = JsonMapping::new(
    vec![JsonColumn::new(
        "event_time",
        "time",
        JsonType::Timestamp(TimestampFormat::Rfc3339),
    )],
    "payload",
)?;
let table = engine.create_table("events", mapping.schema().clone())?;

let mut batch = mapping.batch();
// 行にできないテキストはエラーになり、バッチには入らない
batch.push(r#"{"time":"2026-12-01T09:00:00+09:00","status":200}"#)?;
engine.append(table, &batch.finish(), now_monotonic_ms)?;
```

- `JsonColumn::new(name, key, json_type)` は NULL を許容しないカラム、`JsonColumn::nullable(...)` は NULL を許容するカラムである
- テーブルのカラムは、型付きのカラムが指定した順に並び、最後に VARIANT のカラムが並ぶ

| `JsonType` | カラムのデータ型 | 受け付ける JSON の値 |
| --- | --- | --- |
| `Boolean` | `Boolean` | 真偽値 |
| `Int64` | `Int64` | 小数点も指数も含まない数値 |
| `Float64` | `Float64` | 数値 |
| `String` | `String` | 文字列 |
| `Timestamp(TimestampFormat::Rfc3339)` | `Timestamp` | RFC 3339 の文字列 (`"2026-12-01T09:00:00.123+09:00"`) |
| `Timestamp(TimestampFormat::UnixSeconds)` | `Timestamp` | 1970-01-01T00:00:00 (UTC) からの秒数 |
| `Timestamp(TimestampFormat::UnixMillis)` | `Timestamp` | 1970-01-01T00:00:00 (UTC) からのミリ秒数 |

- 数値
  - `Int64` と `Timestamp` は原文の文字列から変換する。`9007199254740993` のような 53 bit を超える整数も、`1796083200123.456` のような小数つきのミリ秒も丸められない
  - `Float64` へ写す場合は f64 に変換するため、53 bit を超える整数は丸められる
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

変換だけを行う関数もある。

| 関数 | 内容 |
| --- | --- |
| `ake::json::parse(text) -> Result<Variant, Error>` | JSON のテキストを、Variant の値の木にする |
| `ake::parquet::variant::encode(&variant) -> Result<VariantValue, Error>` | 値の木を、VARIANT のカラムへ渡すバイト列にする |
| `ake::timestamp::from_rfc3339(text) -> Option<i64>` | RFC 3339 の文字列を、マイクロ秒にする |
| `ake::timestamp::from_unix_seconds(number) -> Option<i64>` | 秒数を表す JSON の数値の形の文字列を、マイクロ秒にする |
| `ake::timestamp::from_unix_millis(number) -> Option<i64>` | ミリ秒数を表す JSON の数値の形の文字列を、マイクロ秒にする |

- `from_unix_seconds` と `from_unix_millis` の引数は、指数表記を含む JSON の数値の形でなければならない。先頭の `+`、0 埋め、`.5` のような形は受け付けない

## コミットと失敗

- 追加した行は、いったんメモリ上に溜められる
- `commit()` は `CommitId` を返す。`Notification::CommitCompleted` を受け取った時点で、依頼した時点までに追加した行は、確定済みのセグメントになっている
- コミットしなくても、セグメントは `segment_interval_ms` または `segment_max_bytes` でローテーションされ、確定済みのセグメントとして公開される
- I/O に失敗したセグメントは、再試行せずに破棄する。失われた行数は `Notification::SegmentFailed` で通知する
- 完了していない書き込みが `max_pending_io_bytes` を超えている間、`append()` は `Error::Backpressure` を返す。そのバッチは取り込まれていない

## コンパクション

短い間隔でローテーションやコミットをすると、小さなセグメントがたくさんできる。コンパクションは、それらを 1 つのセグメントへ書き直す。行は失われず、内容も変わらない。ただしリテンションが有効な場合、期限切れのパーティションはドロップされ得る。

- 始め方
  - `Event::Tick` のときに、まとめられるセグメントが `compaction_min_segments` 以上あれば、自動で始まる
  - `engine.compact()` で、好きなときに始められる。設定に関係なく呼べる
- まとめる対象
  - 同じテーブルの同じパーティションにあり、連番が隣り合う、確定済みのセグメント
  - `segment_max_bytes` より小さく、まとめた後の合計が `segment_max_bytes` 以下になるもの
  - スキーマが同じもの。過去のパーティションのセグメントも対象になる
- まとめ方
  - 元のセグメントを読み (`Action::Read`)、行を 1 つのセグメントへ書き直す。ローグループと圧縮もまとまる
  - 書き直したセグメントは、まとめた連番の範囲を名前に持つ (`000002-000005.parquet`)
  - 書き直したセグメントを公開した後に、元のセグメントの削除を依頼する
- 読み込み方
  - 元のセグメントは 1 ローグループずつ読み、書き直し先へ追加する。途中で失敗した場合は、公開前の出力を破棄するため、行が一部だけ公開されることはない
- 途中で終了した場合
  - 公開する前に終了した場合は、元のセグメントがそのまま残る
  - 公開した後、元のセグメントを削除し終える前に終了した場合は、次の起動で削除を依頼する。範囲つきの名前から、置き換え済みであることが分かる
  - どの時点で終了しても、コンパクション自体では行は失われない (リテンションが有効な場合、期限切れのパーティションはドロップされ得る)
- Iceberg のカタログと組み合わせる場合
  - `rewrite` は元のセグメントを一覧に残す。カタログを新しいスナップショットへ切り替えた後に `finalize` で削除する
  - `new_keeping_superseded_segments` は、復旧の時点で置き換え済みのセグメントを削除しない
- 自動のコンパクション
  - 他より極端に大きなセグメントは、対象から外す。大きくなったセグメントを、小さなセグメントが少したまるたびに丸ごと書き直さないためである
  - まもなくドロップされるパーティションは、対象から外す。書き直しても、すぐに削除されるためである
- 読めるファイル
  - ake が書いた形のファイルだけを読む。それ以外の形のファイルは、対象から外す (`Notification::CompactionFailed` の `skipped`)

## Iceberg のメタデータ

`iceberg::build_snapshot` は、確定済みのセグメントと Deletion Vectors から、metadata.json、manifest list、manifest のバイト列を組み立てる。

- `format-version` は 3 を書く
- 追記だけのスナップショットは、`previous_manifests` で渡したデータ用 manifest を引き継ぎ、新しいデータ用 manifest を足す
- 書き直しと削除のスナップショットは、データ用と削除用の manifest を作り直す
- 履歴のスナップショットにも `parent-snapshot-id` を書く
- 行リネージの `first-row-id` と `next-row-id` を書く
- スナップショットの summary に、データファイルと Deletion Vectors の集計を書く
- 組み立てたバイト列をどこへ保存するかは、呼び出し側が決める

## Deletion Vectors

`puffin::write_deletion_vector` は、行の位置から Deletion Vectors の Blob を組み立てる。`puffin::write_puffin` は、Blob を Puffin ファイルにまとめる。

- 位置は 64 bit で受け付ける。重複を除いて昇順に並べる
- 4096 個以下は配列コンテナ、それより多ければビットセットコンテナを使う
- 空の位置や、64 bit の符号なし整数として表現できない位置では `None` を返す
- Footer には、Blob のオフセットと長さ、参照するデータファイル、cardinality を書く

## 保存したファイルを読む

`ParquetReader` は、ake が書いた Parquet ファイルを読む。コンパクションが使っているものと同じである。ake が書く形を前提にしており、対応していない形のファイルは `ake::parquet::error::Error::UnsupportedFile` で拒否する。

```rust
use ake::parquet::reader::ParquetReader;

let reader = ParquetReader::new(&bytes)?;
println!("rows: {}", reader.num_rows());
for index in 0..reader.num_row_groups() {
    // 第 2 引数は、読んでよい行数の上限である
    let batch = reader.read_row_group(index, 1 << 20)?;
    println!("row group {index}: {} rows", batch.num_rows());
}
```

- `bytes` は、ファイルの全体である
- `read_row_group()` は、行数に比例したメモリを使う。壊れたファイルで大量のメモリを確保しないよう、行数の上限を呼び出し側が決める。1 ページ 1.5 GiB、読み出した値の推定バイト数 3 GiB を超える場合はエラーになる
- Footer のサイズも制限したい場合は、`ParquetReader::new_with_footer_limit()` を使う
- NULL を許容するカラムは、NULL の行がなくても有効フラグを持つ

Footer だけを読みたい場合と、指定したカラムだけを読みたい場合は、次の API を使う。

```rust
use ake::parquet::reader::{ReadLimits, read_footer};

// ファイルの末尾と、ファイル全体の長さから Footer を読む
let footer = read_footer(&tail, file_len, 16 << 20)?;
println!("rows: {}", footer.num_rows());

// 指定したカラムだけを読む
let batch = reader.read_columns(
    &["kind", "timestamp_ms"],
    &ReadLimits::new(1_000_000, 256 * 1024 * 1024, 16 * 1024 * 1024),
)?;
for column in &batch.columns {
    println!("{}: {:?}", column.name, column.data_type);
}
```

- `read_footer()` はデータ本体を読まない。`tail` はファイルの末尾で、Footer のメタデータと末尾 8 バイトを含む
- `read_columns()` は `ProjectedBatch` を返す。カラム名・型・NULL の許容・値・有効フラグを持つ
- `ReadLimits` の `max_rows` は行グループの境界で打ち切る。`ProjectedBatch` の `truncated` フィールドで判別できる
- `max_decoded_bytes` は 1 ファイルで読み出した値が占める推定バイト数の合計、`max_page_bytes` は 1 ページの展開後のバイト数の上限である

## Parquet を直接エンコードする

`ake::parquet::encoder::ParquetEncoder` は、`Schema` と `EncoderOptions` から作り、`ColumnBatch` を追加して Parquet のバイト列を逐次出力する。`Engine` を使わずに Parquet を書きたい場合に使う。

| メソッド | 内容 |
| --- | --- |
| `new(schema, options)` | エンコーダーを作る |
| `append_batch(&batch)` | バッチを追加する |
| `append_batch_owned(batch)` | バッチの所有権を受け取って追加する |
| `flush_row_group()` | 未確定の row group を書き出す |
| `drain()` | 出力済みのバイト列を取り出す |
| `finish()` | Footer を書き出す。以降は操作できない |
| `buffered_rows()` / `buffered_bytes()` | バッファリングしている行数と概算バイト数 |
| `bytes_written()` / `bytes_drained()` | 書き出したバイト数と取り出したバイト数 |
| `num_row_groups()` | 書き出した row group の数 |

## ファイルの配置

パスはストアのルートからの相対パスである。

```text
tables/<テーブル名>/p/<epoch_ms>/000000.parquet         確定済みのセグメント
tables/<テーブル名>/p/<epoch_ms>/000001.parquet.tmp     書き込み中のセグメント
tables/<テーブル名>/p/<epoch_ms>/000002-000005.parquet  連番 2 から 5 のセグメントをまとめたもの
```

- パスは不透明な保存形式であり、パーティションの幅は含まれない。幅はテーブルの partition spec の時間 transform から取る。Int64 の identity transform のパーティションは `tables/<table>/p/i64_<16 桁 16 進>/`、String の identity transform は `tables/<table>/p/s_<URL-safe base64>/`、bucket transform は `tables/<table>/p/bucket_<値>/`、void transform は `tables/<table>/p/void/`、値 transform のソースのカラムが NULL である行は `tables/<table>/p/null/` になる
- セグメントは `.tmp` で終わる名前で書き込み、Footer まで書き終えて同期した後に、`.parquet` へ名前を変更する
  - `.parquet` で終わるファイルは、常に完全な Parquet ファイルである
- 同期は書き込みの成功を、名前の変更は同期の成功を確認してから依頼する
- 起動時に見つけた `.tmp` のファイルは、異常終了で残った不完全なセグメントとして、削除を依頼する
- 連番はテーブルとパーティションごとに決まる。同じパーティションでは続きから使い、新しいパーティションでは 0 から始める
- 復旧は、ファイルを列挙できなかった場合と、旧 4 要素レイアウトのセグメントを見つけた場合に失敗する。時間 transform のウィンドウへの整列は、テーブルの作成時に検証する
- 未来の開始時刻を持つパーティションのセグメントがあっても、起動した実時刻から決めたパーティションがアクティブになる。ファイルの存在によってアクティブパーティションを先へ進めない。時計がその開始時刻に達したら、復旧した連番の続きから書く
- 起動時に期限切れに見えたセグメントも、猶予中は確定済みの一覧に含まれる。ドロップの対象になると、物理的な削除より先に一覧から外れる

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
  - VARIANT の Shredding を `Column::variant()` から自動で行うこと (必要な場合は `encode_shredded` でバイト列を作る)
  - VARIANT の `metadata` 以外のカラムの辞書エンコーディング

## エラー

エンジンと JSON の変換は `ake::error::Error` を返す。Parquet のエンコードと読み出しは `ake::parquet::error::Error` を返す。

| `ake::error::Error` | 内容 |
| --- | --- |
| `InvalidName` | テーブル名として使えない名前である |
| `RetentionShorterThanPartitionUnit` | 保持期間が、テーブルの時間 transform のウィンドウの幅より短い |
| `TableRetentionExceedsStore` | テーブルごとのリテンションが、ストア全体のリテンションより長い |
| `ReservedColumnName` | 予約されたカラム名を使っている |
| `DuplicateTable` | 同じ名前のテーブルが既にある |
| `UnknownTable` | 存在しないテーブルを指定した |
| `SchemaChangeNotAppendOnly` | 既存のカラムを変更・削除するスキーマ変更である |
| `NotReady` | 起動時の復旧が完了していない、または復旧に失敗している |
| `CompactionInProgress` | コンパクションが進行中のため、セグメントを一覧から外せない。完了を待ってから、もう一度呼ぶ |
| `MonotonicTimeWentBackwards` | 単調時計が、前に受け付けた値より小さかった。状態は変化しない |
| `Backpressure` | 完了していない書き込みが上限を超えているため、行を追加できない |
| `SequenceExhausted` | セグメントの連番を使い切ったため、新しいセグメントを開けない |
| `UnalignedPartition` | 追記先に指定したパーティションの開始時刻が、時間 transform のウィンドウに整列していない |
| `PartitionBeingDropped` | 期限切れで削除待ちのパーティションへ行を追加しようとした |
| `InvalidPartitionSpec` | パーティションの指定が正しくない |
| `UnknownPartitionSource` | 値 transform のソースのカラムの位置がスキーマの範囲を超えている |
| `PartitionSourceNotInt64` | bucket / void のソースのカラムが Int64 ではない |
| `PartitionSourceNotIdentityType` | identity transform のソースのカラムが Int64 でも String でもない |
| `ExplicitPartitionNotSupported` | 値 transform のテーブルに、追記先の時間パーティションを明示した |
| `PartitionKindMismatch` | 復旧で見つけたセグメントのパーティションの種類が、テーブルの spec と違う |
| `UnknownOperation` | 依頼していない、または既に結果を受け取った I/O 操作の結果を通知された |
| `UnexpectedEvent` | I/O 操作の種類に合わない形式で結果を通知された |
| `InvalidJson` | JSON として解釈できない |
| `JsonNumberOutOfRange` | JSON の数値が、保存できる範囲を超えている |
| `DuplicateJsonKey` | JSON のオブジェクトが、同じキーを 2 つ以上持っている |
| `JsonNotObject` | 型付きのカラムへ写す JSON が、オブジェクトではない |
| `JsonValueMissing` | NULL を許容しないカラムへ写す値が、JSON にない、または `null` である |
| `JsonTypeMismatch` | JSON の値の種類が、写す先のカラムのデータ型に合わない |
| `InvalidJsonTimestamp` | JSON の値を時刻として解釈できない |
| `InvalidJsonShredding` | JSON の Shredding の指定が正しくない |
| `Parquet` | セグメントのエンコード、JSON からのスキーマ構築、Variant のエンコードに失敗した |

`ake::parquet::error::Error` は次の variant を持つ。

| `ake::parquet::error::Error` | 内容 |
| --- | --- |
| `EmptySchema` | スキーマにカラムがない |
| `EmptyColumnName` | カラム名が空文字列である |
| `DuplicateColumnName` | カラム名が重複している |
| `RowCountMismatch` | バッチ内でカラムの行数が揃っていない |
| `ValidityLengthMismatch` | 有効フラグの個数が値の個数と一致しない |
| `ColumnCountMismatch` | バッチのカラム数がスキーマと一致しない |
| `ColumnTypeMismatch` | バッチのカラムのデータ型がスキーマと一致しない |
| `UnexpectedNull` | NULL を許容しないカラムに NULL の行が含まれている |
| `RowGroupTooLarge` | 未確定の row group が上限サイズを超える |
| `FooterTooLarge` | Footer のメタデータが表現できるサイズを超えている |
| `Finished` | `finish()` 済みのエンコーダーに対して操作した |
| `DuplicateVariantKey` | Variant のオブジェクトに同じキーが 2 つ以上ある |
| `VariantTooDeep` | Variant の入れ子が深すぎる |
| `VariantDecimalOutOfRange` | Variant の 10 進数が表現できる範囲を超えている |
| `VariantTooLarge` | Variant をエンコードした結果が表現できる大きさを超える |
| `InvalidFile` | 読もうとしたバイト列が Parquet ファイルとして正しくない |
| `UnsupportedFile` | 読もうとしたファイルが対応していない形である |
| `TooManyRows` | 読もうとした row group の行数が上限を超えている |
| `RowGroupOutOfRange` | 存在しない row group を指定した |
| `UnknownColumn` | 存在しないカラム名を読もうとした |
| `FooterSizeLimitExceeded` | Footer のメタデータが読み取りの上限を超えている |
| `PageTooLarge` | ページの展開後のサイズが上限を超えている |
| `DecodedBytesLimitExceeded` | 読み出した値の推定バイト数が上限を超えている |

## そのほかの対応していないもの

- JSON の入れ子の中の値を、型付きのカラムへ写すこと
- 別のパーティションのセグメントをまたいだコンパクション
- 書き込み中のセグメントの、異常終了後の復旧
