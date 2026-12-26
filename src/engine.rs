//! ストレージエンジン本体の状態遷移を実装する。

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use hashbrown::HashMap;

use crate::parquet::column::ColumnBatch;
use crate::parquet::encoder::ParquetEncoder;
use crate::parquet::schema::{DataType, Field, Schema};

use crate::action::Action;
use crate::config::EngineConfig;
use crate::error::Error;
use crate::event::{Event, FileEntry};
use crate::iceberg::schema::{
    PartitionTransform, ResolvedSchema, is_append_only, resolve_field_ids,
};
use crate::id::{CommitId, OperationId, TableId};
use crate::notification::{Notification, RecoveryFailure, StartupExpiryCandidates};
use crate::partition::{
    PartitionComponent, PartitionKey, PartitionSource, PartitionSpec, PartitionSpecs,
};
use crate::partition_path;
use crate::segment::SegmentInfo;

mod compaction;

use compaction::Compaction;

/// エンジン全体の状態。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// 起動時のファイル列挙の結果を待っている。
    Recovering,
    /// テーブルの作成や行の追加を受け付けている。
    Ready,
    /// 起動時の復旧に失敗し、利用できない。
    Failed,
}

/// テーブル 1 つ分の状態。
struct Table {
    name: String,
    schema: ResolvedSchema,
    /// テーブルのパーティション spec の履歴と、現在の spec ID。
    ///
    /// 古いデータファイルは作成時の spec ID のまま読む。行の追加には現在の spec を使う。
    /// spec を変えると、以降の追記は新しい spec になり、既存のセグメントは作成時の spec を
    /// 持ち続ける。
    partitions: PartitionSpecs,
    /// 行の追加を受け付けているセグメント。キーはパーティションキーである。
    ///
    /// パーティションをまたいで複数のセグメントを同時に開いたままにする。パーティションの
    /// キーも含めて覚えておくのは、パーティションを切り替えた後に古いセグメントの結果が
    /// 届いても、新しいパーティションのセグメントと取り違えないためである。
    open: BTreeMap<PartitionKey, SegmentKey>,
    /// 現在の spec の時間 transform の、アクティブなウィンドウの開始時刻 (エポックミリ秒)。
    ///
    /// 時間 transform のウィンドウはテーブルごとに違うため、テーブルが持つ。現在の spec に
    /// 時間 transform のフィールドが無い場合 (値 transform だけの spec) は `None` であり、
    /// 時間では切り替えない。
    active_time_start_ms: Option<u64>,
}

/// 進行中のセグメントを識別するキー。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SegmentKey {
    table: TableId,
    /// パーティションキー。
    partition: PartitionKey,
    sequence: u64,
}

/// 進行中のセグメントの段階。
///
/// 公開までの I/O を一度に依頼せず、前の段階の成功を確認してから次の段階へ進む。
/// 書き込みに失敗したファイルを誤って公開しないためである。
enum Phase {
    /// 行の追加を受け付けている。
    Open {
        encoder: ParquetEncoder,
        /// バッファリング中のローグループに最初の行を追加した時刻。
        row_group_started_at_ms: u64,
    },
    /// Footer までの書き込みを依頼し、すべての完了を待っている。
    Writing,
    /// ストレージへの同期を依頼し、完了を待っている。
    Syncing,
    /// 確定済みの名前への変更を依頼し、完了を待っている。
    Renaming,
}

/// 進行中のセグメント 1 つ分の状態。
struct Segment {
    phase: Phase,
    /// ファイルの作成を依頼済みかどうか。
    created: bool,
    /// 完了していないファイルの作成と書き込みの数。
    pending_writes: usize,
    /// セグメントを開いた時刻。
    opened_at_ms: u64,
    /// このセグメントに追加した行数。
    rows: u64,
    /// Footer まで含めたファイルサイズ。確定へ進むまでは 0 である。
    bytes: u64,
}

/// 完了を待っている I/O 操作の種類。
#[derive(Debug, Clone, PartialEq, Eq)]
enum OperationKind {
    /// 起動時のファイル列挙。
    List,
    /// セグメントに対する作成・書き込み・同期・名前の変更。
    Segment(SegmentKey),
    /// 結果を問わない後始末 (不完全なセグメントや、置き換え済みのセグメントの削除)。
    Cleanup,
    /// コンパクションのための、元のセグメントの読み込み。値はコンパクションの通し番号である。
    CompactionRead(u64),
    /// コンパクションのための、書き直したセグメントに対する作成・書き込み・同期・名前の変更。
    /// 値はコンパクションの通し番号である。
    CompactionWrite(u64),
    /// 期限切れのパーティションのディレクトリ削除。
    DeleteDirectory,
}

/// 完了を待っている I/O 操作 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
struct Operation {
    kind: OperationKind,
    /// 書き込みの場合のバイト数。それ以外は 0 である。
    bytes: usize,
}

/// 完了を待っているコミット 1 つ分の情報。
struct PendingCommit {
    id: CommitId,
    /// 公開を待っているセグメント。
    waiting: BTreeSet<SegmentKey>,
}

/// 削除待ちの期限切れパーティション。
///
/// 待ち行列へは期限切れを検出した順に積む (FIFO)。削除に失敗したものは、結果を通知した
/// ときに待ち行列の末尾へ戻す。
#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingDrop {
    /// テーブル名。
    table: String,
    /// 削除するパーティションのキー。
    ///
    /// spec ID を含むため、spec を変えたテーブルでも、削除するディレクトリを一意にできる。
    partition: PartitionKey,
    /// パーティションの終了時刻 (次のウィンドウの開始時刻、エポックミリ秒)。
    ///
    /// 通知で知らせる、ドロップしたパーティションの範囲に使う。
    partition_end_ms: u64,
    /// 削除するセグメントの数。
    segments: usize,
    /// 削除するセグメントの合計バイト数。
    bytes: u64,
    /// 削除に失敗した回数。
    attempts: u32,
    /// 再試行までに飛ばすティックの数。
    skip_ticks: u32,
}

/// パーティションの開始時刻を持つ、データファイルの末尾のカラム名
pub const PARTITION_START_COLUMN: &str = crate::iceberg::schema::PARTITION_COLUMN_NAME;

/// ユーザーのスキーマに、データファイルへ書くパーティションのカラムを加える
///
/// ユーザーのカラムとパーティション用のカラムは、どちらも明示的な field ID を持つ。
/// パーティション用のカラムは、Iceberg のスキーマではユーザーのカラムの後ろに置く。
fn storage_schema(schema: &ResolvedSchema) -> Schema {
    let mut fields: Vec<_> = schema
        .fields()
        .iter()
        .map(Field::to_parquet_field)
        .collect();
    fields.push(
        Field::nullable(PARTITION_START_COLUMN, DataType::Timestamp)
            .with_field_id(schema.partition_column_id()),
    );
    Schema::new(fields).expect("never fails: the partition column is reserved")
}

/// 作成、カラム追加、書き直しのいずれでも、Iceberg と同じ規則で field ID を決める。
fn normalize_schema(
    schema: Schema,
    partition_column_id: Option<i32>,
    current: Option<&Table>,
) -> Result<ResolvedSchema, Error> {
    // 予約カラムが加わるとデータファイル用の内部スキーマを組み立てられなくなる
    ensure_no_reserved_columns(&schema)?;
    // Iceberg の論理スキーマには VARIANT の切り出し定義がない。エンジンでは
    // 既存の値を位置で引き継ぐため、キー、型、並びも同じでなければならない。
    if let Some(table) = current
        && (!is_append_only(table.schema.fields(), schema.fields())
            || table
                .schema
                .fields()
                .iter()
                .zip(schema.fields())
                .any(|(old, new)| old.variant_shredding() != new.variant_shredding()))
    {
        return Err(Error::SchemaChangeNotAppendOnly {
            name: table.name.clone(),
        });
    }
    resolve_field_ids(
        schema,
        partition_column_id,
        current.map(|table| &table.schema),
    )
    .map_err(|reason| Error::InvalidSchema { reason })
}

/// 保持期間の設定を起動時に検証する。
///
/// ストア全体の設定がある場合は、テーブルごとの設定はそれを超えてはならない。保持期間が
/// テーブルの時間 transform の幅以上であることは、テーブルの時間単位が分かるテーブルの作成と
/// 復旧のときに検証する。
fn validate_retention(config: &EngineConfig) -> Result<(), Error> {
    for (name, max_age_ms) in &config.retention.table_max_age_ms {
        if !partition_path::is_valid_name(name) {
            return Err(Error::InvalidName {
                name: name.to_string(),
            });
        }
        if let Some(store_max_age_ms) = config.retention.max_age_ms
            && *max_age_ms > store_max_age_ms
        {
            return Err(Error::TableRetentionExceedsStore {
                max_age_ms: *max_age_ms,
                store_max_age_ms,
            });
        }
    }
    Ok(())
}

/// テーブルのパーティションの指定を、スキーマと突き合わせて検証する。
///
/// 値 transform のソースはユーザーのカラムでなければならない。identity transform は Int64
/// か String のカラムを受け付け、bucket / void は Int64 のカラムだけを受け付ける。
/// NULL を許容するカラムも受け付け、NULL の行はそのフィールドを NULL のコンポーネントに
/// する。時間 transform のソースは受け付けた時刻から作る合成カラムだけである。
///
/// フィールドは 1 つ以上 [`partition_path::MAX_PARTITION_FIELDS`] 以下であり、受け付けた時刻を
/// 使う時間 transform のフィールドは 1 つまでである。同じソースと transform の組を 2 回
/// 指定すると、パーティションのフィールド名が重複するため拒否する。
fn validate_partition_spec(
    schema: &ResolvedSchema,
    partition: &PartitionSpec,
) -> Result<(), Error> {
    let fields = partition.fields();
    if fields.is_empty() {
        return Err(Error::InvalidPartitionSpec {
            reason: "a partition spec requires at least one field",
        });
    }
    if fields.len() > partition_path::MAX_PARTITION_FIELDS {
        return Err(Error::InvalidPartitionSpec {
            reason: "the partition spec has too many fields",
        });
    }
    if partition.time_field_count() > 1 {
        return Err(Error::InvalidPartitionSpec {
            reason: "a partition spec allows at most one received-time field",
        });
    }
    // 同じソースと同じ transform の組は、パーティションのフィールド名が重複する
    for (index, field) in fields.iter().enumerate() {
        if fields[..index].contains(field) {
            return Err(Error::InvalidPartitionSpec {
                reason: "the partition spec has a duplicate field",
            });
        }
    }
    for field in fields {
        // transform のパラメータは、直接 spec を組み立てた場合にも検証する。0 を受け付けると
        // 追記のたびに 0 で割ることになり、上限を超えると Iceberg の int に収まらない
        match field.transform() {
            PartitionTransform::Bucket(0) => {
                return Err(Error::InvalidPartitionSpec {
                    reason: "the bucket count must be positive",
                });
            }
            PartitionTransform::Bucket(buckets)
                if buckets > crate::iceberg::schema::MAX_TRANSFORM_PARAMETER =>
            {
                return Err(Error::InvalidPartitionSpec {
                    reason: "the bucket count exceeds the maximum",
                });
            }
            _ => {}
        }
        match (field.source(), field.transform()) {
            (PartitionSource::ReceivedTime, transform) if transform.is_identity() => {
                return Err(Error::InvalidPartitionSpec {
                    reason: "the identity transform requires a user column",
                });
            }
            (PartitionSource::ReceivedTime, transform) if !transform.is_time() => {
                return Err(Error::InvalidPartitionSpec {
                    reason: "a value transform requires a user column",
                });
            }
            (PartitionSource::ReceivedTime, _) => {}
            (PartitionSource::UserColumn(_), transform) if !transform.is_user_column() => {
                return Err(Error::InvalidPartitionSpec {
                    reason: "a user column source requires a value transform",
                });
            }
            (PartitionSource::UserColumn(index), _) => {
                let Some(source) = schema.fields().get(index) else {
                    return Err(Error::UnknownPartitionSource { index });
                };
                // identity transform だけが String のカラムをソースにできる。ほかの値 transform は
                // 値から数値を計算するため Int64 のカラムだけを受け付ける
                let supported = if field.transform().is_identity() {
                    matches!(source.data_type(), DataType::Int64 | DataType::String)
                } else {
                    source.data_type() == DataType::Int64
                };
                if !supported {
                    return Err(if field.transform().is_identity() {
                        Error::PartitionSourceNotIdentityType {
                            name: source.name().to_string(),
                        }
                    } else {
                        Error::PartitionSourceNotInt64 {
                            name: source.name().to_string(),
                        }
                    });
                }
            }
        }
    }
    Ok(())
}

/// 時間 transform のウィンドウの開始時刻を、ロジカルウォールから計算する。
///
/// 時間 transform ではない場合と、ロジカルウォールがウィンドウの開始時刻に変換できない
/// 場合 (`i64` に収まらない) は `None` を返す。
fn time_window_start(transform: PartitionTransform, wall_ms: u64) -> Option<u64> {
    transform.time_window_start(wall_ms)
}

/// パーティションのウィンドウの開始時刻が、spec の時間 transform に整列しているかを返す。
fn is_aligned_to_time_window(transform: PartitionTransform, start_ms: u64) -> bool {
    transform.time_window_start(start_ms) == Some(start_ms)
}

/// Sans I/O なストレージエンジン。
///
/// I/O・時計・タイマーには触れない。実行すべき I/O を [`Engine::poll_action`] で出力し、
/// その結果と単調時計の経過を [`Engine::handle_event`] で受け取る。
///
/// パーティションの切り替えとリテンションの判定には、起動時の実時刻
/// ([`EngineConfig::initial_wall_ms`]) に単調時計の経過を加えたロジカルウォールを使う。
/// ロジカルウォールは巻き戻らない。単調時計の後退は
/// [`Error::MonotonicTimeWentBackwards`] として拒否する。
pub struct Engine {
    config: EngineConfig,
    state: State,
    /// 最後に受け付けた単調時計の値 (ミリ秒)。
    monotonic_ms: u64,
    /// 巻き戻らないロジカルウォール (エポックミリ秒)。
    ///
    /// 時間 transform のウィンドウは、この値からテーブルごとに計算する。
    logical_wall_ms: u64,
    /// テーブルの一覧。添字が [`TableId`] の値である。
    tables: Vec<Table>,
    /// 進行中 (行を受け付けている、または公開へ進めている) のセグメント。
    segments: BTreeMap<SegmentKey, Segment>,
    /// 完了を待っている I/O 操作。キーは [`OperationId`] の値である。
    operations: HashMap<u64, Operation>,
    next_operation: u64,
    next_commit: u64,
    commits: Vec<PendingCommit>,
    /// まだどのコミットにも報告していないセグメントの破棄があるかどうか。
    failed_since_commit: bool,
    /// 完了していない書き込みの合計バイト数。
    ///
    /// 取り出された書き込みのバイト列はエンジンのメモリの外にあるため、合計はメモリの
    /// 大きさに縛られない。32 bit のターゲットでもあふれないよう、64 bit で持つ。
    pending_io_bytes: u64,
    actions: VecDeque<Action>,
    notifications: VecDeque<Notification>,
    /// 確定済みのセグメントの一覧。
    sealed: Vec<SegmentInfo>,
    /// 起動した実時刻の上で期限切れに見えるパーティションの概要。
    ///
    /// パーティションの終了時刻はテーブルの spec の時間 transform から決まるため、テーブルを
    /// 登録するたびに、そのテーブルのセグメントを数えて足す。
    startup_expiry_candidates: StartupExpiryCandidates,
    /// 自動コンパクションに候補があり得るパーティションのキー。`None` なら全件を調べる。
    ///
    /// 一度候補が見つからなければ、以降は選択に関わる変更があったキーだけを調べる。
    /// 同じキーのテーブルはまとめ、探索対象を絞る際のテーブル名の複写や比較を避ける。
    automatic_compaction_pending: Option<BTreeSet<PartitionKey>>,
    /// 進行中のコンパクション。同時に進めるのは 1 つだけである。
    compaction: Option<Compaction>,
    /// 次に始めるコンパクションの通し番号。
    next_compaction: u64,
    /// 読めなかったため、コンパクションの対象から外すセグメントのパス。
    compaction_skips: BTreeSet<String>,
    /// スキーマが合わず、隣り合っていてもまとめられないセグメントの組。
    compaction_pair_skips: BTreeSet<(String, String)>,
    /// rewrite で一覧に残した入力のパスから、その入力に置き換わった出力のパスへの対応。
    ///
    /// rewrite は、Iceberg のカタログの過去の版が参照するファイルを読めるように、元の
    /// セグメントを一覧に残す。入力の行はすべて出力に含まれており、入力には行リネージが
    /// 無いため、コンパクションの候補から外す。出力が一覧から外れたら、この対応も捨てる。
    replaced_inputs: BTreeMap<String, String>,
    /// パーティションとテーブルごとの、次に開くセグメントの連番。
    ///
    /// 起動時に見つけたセグメント (書きかけで削除するものを含む) の続きから始まる。
    /// テーブル名で引くのは、復旧ではテーブルの ID がまだ分からないためである。テーブル
    /// ごとに分けているのは、パーティションキーが String の値を所有するため、テーブル名を
    /// 複写せずにパーティションだけで引けるようにするためである。
    /// 使い切った場合は `None` である。期限切れでパーティションをドロップしたら、
    /// そのパーティションの項目は取り除く。
    next_sequences: BTreeMap<String, BTreeMap<PartitionKey, Option<u64>>>,
    /// 削除待ちの期限切れパーティション。古い順に並ぶ。
    pending_drops: VecDeque<PendingDrop>,
    /// 削除を依頼中の期限切れパーティション。同時に 1 つだけ持つ。
    in_flight_drop: Option<(u64, PendingDrop)>,
    /// 起動時の復旧で、置き換え済みのセグメントを削除せずに一覧へ残すかどうか。
    ///
    /// Iceberg のカタログのように、外の索引が過去のスナップショットのファイルを参照する
    /// 場合は、復旧で削除すると参照先が消える。そのような呼び出し側は、削除を自分で行う
    /// ためにこの値を真にする。
    recovery_keeps_superseded_segments: bool,
}

/// [`Engine::append`] と [`Engine::append_owned`] が共通して使う、追加するバッチの持ち方。
enum BatchInput<'a> {
    /// 呼び出し側が保持し続けるバッチを借用する。
    Borrowed(&'a ColumnBatch),
    /// 呼び出し側から渡されたバッチを所有する。
    Owned(ColumnBatch),
}

impl BatchInput<'_> {
    /// バッチの行数を返す。
    fn num_rows(&self) -> usize {
        match self {
            BatchInput::Borrowed(batch) => batch.num_rows(),
            BatchInput::Owned(batch) => batch.num_rows(),
        }
    }

    /// 借用しているバッチを返す。
    fn batch(&self) -> &ColumnBatch {
        match self {
            BatchInput::Borrowed(batch) => batch,
            BatchInput::Owned(batch) => batch,
        }
    }

    /// 未確定のローグループに、パーティションの開始時刻のカラムを付けて追加する。
    ///
    /// 所有しているバッチは値を複写せずに移すため、呼び出しごとに所有権を消費する。
    fn append_to(self, encoder: &mut ParquetEncoder, partition_start_ms: u64) -> Result<(), Error> {
        match self {
            BatchInput::Borrowed(batch) => {
                encoder.append_batch_with_partition_start(batch, partition_start_ms)
            }
            BatchInput::Owned(batch) => {
                encoder.append_batch_owned_with_partition_start(batch, partition_start_ms)
            }
        }
        .map_err(|error| Error::Parquet { error })
    }
}

/// 行を追加する先のパーティションを決める方法。
enum AppendTarget {
    /// ロジカルウォールから決まる、アクティブパーティションへ追加する。
    Active {
        /// 追加の時刻 (単調時計、ミリ秒)。
        monotonic_ms: u64,
    },
    /// 呼び出し側が指定したパーティションへ追加する。
    ///
    /// ロジカルウォールは進めず、アクティブパーティションも切り替えない。
    Partition {
        /// 追記先のパーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
    },
}

/// 値 transform の 1 つのキーへ追加する、バッチの一部。
struct PartitionGroup {
    /// 追加先のパーティションキー。
    partition: PartitionKey,
    /// そのパーティションへ追加する行だけを集めたバッチ。
    batch: ColumnBatch,
}

/// Int64 の値に transform を適用し、パーティションキーのコンポーネントにする。
fn partition_component_of_value(transform: PartitionTransform, value: i64) -> PartitionComponent {
    match transform {
        PartitionTransform::Identity => PartitionComponent::Identity(value),
        PartitionTransform::Bucket(buckets) => {
            PartitionComponent::Bucket(crate::partition::bucket_value(value, buckets))
        }
        PartitionTransform::Void => PartitionComponent::Void,
        PartitionTransform::Month | PartitionTransform::Hour | PartitionTransform::Day => {
            unreachable!("never happens: a time transform never uses a user column as its source")
        }
    }
}

/// バッチを、複合キーごとに分割する。
///
/// 並び順は複合キーの昇順であり、どのパーティションでも元の行の順序を保つ。
/// `spec` の各フィールドについて、時間 transform ならば `partition_start_ms` を、
/// 値 transform ならばソースのカラムの値からコンポーネントを計算する。複合キーの
/// コンポーネントはフィールドの並び順に並ぶ。
///
/// ソースのカラムがテーブルのスキーマの型と違う場合は、エンコーダーと同じエラーで拒否する。
/// ソースのカラムが NULL の行は transform を適用せず、そのフィールドを
/// [`PartitionComponent::Null`] にする。void transform だけは NULL の行も含めたすべての行を
/// 同じコンポーネントへ送る。
fn partition_groups(
    batch: &ColumnBatch,
    spec: &PartitionSpec,
    schema: &ResolvedSchema,
    partition_start_ms: u64,
    spec_id: u32,
) -> Result<Vec<PartitionGroup>, Error> {
    let expected_columns = schema.fields().len();
    // ソースのカラムの数と型を先に確かめる。行ごとに確かめると、行の数だけ同じ判定を繰り返す
    for field in spec.fields() {
        let Some(source_index) = field.source_column() else {
            continue;
        };
        let Some(source) = batch.columns().get(source_index) else {
            return Err(Error::Parquet {
                error: crate::parquet::error::Error::ColumnCountMismatch {
                    expected: expected_columns,
                    actual: batch.columns().len(),
                },
            });
        };
        let source_type = schema
            .fields()
            .get(source_index)
            .expect("never fails: the partition source is a column of the table schema")
            .data_type();
        if source.data_type() != source_type {
            return Err(Error::Parquet {
                error: crate::parquet::error::Error::ColumnTypeMismatch {
                    index: source_index,
                    expected: source_type,
                    actual: source.data_type(),
                },
            });
        }
    }
    // 複合キーごとに行の位置を集める。行は元の順序のまま残す
    let mut rows_by_partition: BTreeMap<PartitionKey, Vec<usize>> = BTreeMap::new();
    for row in 0..batch.num_rows() {
        let mut components = Vec::with_capacity(spec.fields().len());
        for field in spec.fields() {
            // 時間 transform のフィールドは、行の値によらず同じ開始時刻になる
            if field.is_time() {
                components.push(PartitionComponent::TimeWindow(partition_start_ms));
                continue;
            }
            let source_index = field
                .source_column()
                .expect("never fails: a value transform has a source column");
            let source = batch
                .columns()
                .get(source_index)
                .expect("never fails: the source column was checked above");
            // NULL の行を NULL のコンポーネントへ分けるのは、void 以外の値 transform だけである。
            // void transform は値によらずすべての行を 1 つのコンポーネントへ送る
            if !is_valid_row(source.validity(), row) {
                components.push(if matches!(field.transform(), PartitionTransform::Void) {
                    PartitionComponent::Void
                } else {
                    PartitionComponent::Null
                });
                continue;
            }
            components.push(partition_component_of_row(
                field.transform(),
                source_index,
                source,
                schema.fields()[source_index].data_type(),
                row,
            )?);
        }
        rows_by_partition
            .entry(PartitionKey::in_spec(spec_id, components))
            .or_default()
            .push(row);
    }
    let mut groups = Vec::with_capacity(rows_by_partition.len());
    for (partition, rows) in rows_by_partition {
        let batch = batch.select_rows(&rows);
        groups.push(PartitionGroup { partition, batch });
    }
    Ok(groups)
}

/// 1 行分の値を、パーティションキーのコンポーネントにする。
///
/// String のカラムをソースにできるのは identity transform だけである。テーブルの作成時に
/// 検証しているが、直接 spec を組み立てた場合にもエンコーダーと同じエラーで拒否する。
fn partition_component_of_row(
    transform: PartitionTransform,
    source_index: usize,
    source: &crate::parquet::column::Column,
    source_type: DataType,
    row: usize,
) -> Result<PartitionComponent, Error> {
    match source.values() {
        crate::parquet::column::Values::Int64(values) => {
            Ok(partition_component_of_value(transform, values[row]))
        }
        crate::parquet::column::Values::String(values) => {
            // String のカラムをソースにできるのは identity transform だけである
            if !transform.is_identity() {
                return Err(Error::Parquet {
                    error: crate::parquet::error::Error::ColumnTypeMismatch {
                        index: source_index,
                        expected: DataType::Int64,
                        actual: source.data_type(),
                    },
                });
            }
            Ok(PartitionComponent::StringIdentity(values[row].clone()))
        }
        _ => Err(Error::Parquet {
            error: crate::parquet::error::Error::ColumnTypeMismatch {
                index: source_index,
                expected: source_type,
                actual: source.data_type(),
            },
        }),
    }
}

/// 行の値が NULL でないかどうかを返す。
///
/// 列に NULL が 1 つも無ければ、有効フラグの並び自体が無い。
fn is_valid_row(validity: Option<&[bool]>, row: usize) -> bool {
    validity.is_none_or(|validity| validity[row])
}

impl Engine {
    /// 設定からエンジンを作る。
    ///
    /// 作成した時点で、起動時の復旧のための [`Action::List`] が出力待ちになる。
    ///
    /// 次の場合はエラーを返す。
    ///
    /// - テーブルごとの保持期間が、ストア全体の保持期間より長い
    ///   ([`Error::TableRetentionExceedsStore`])
    /// - 保持期間を設定したテーブル名が、テーブル名として使えない ([`Error::InvalidName`])
    ///
    /// 保持期間がテーブルの時間 transform のウィンドウの幅以上であることは、テーブルの
    /// 時間単位が分かるテーブルの作成と復旧のときに検証する。
    pub fn new(config: EngineConfig) -> Result<Self, Error> {
        Self::new_with_recovery_policy(config, false)
    }

    /// 起動時の復旧で、置き換え済みのセグメントを削除せずに残すエンジンを作る。
    ///
    /// Iceberg のカタログのように、保持している過去のスナップショットが参照するファイルを、
    /// 復旧の時点では削除できない呼び出し側が使う。削除は、参照が必要なくなった後に
    /// [`Engine::remove_sealed`] で行う。
    ///
    /// それ以外の条件は [`Engine::new`] と同じである。
    pub fn new_keeping_superseded_segments(config: EngineConfig) -> Result<Self, Error> {
        Self::new_with_recovery_policy(config, true)
    }

    /// 復旧で置き換え済みのセグメントを残すかどうかを指定してエンジンを作る
    fn new_with_recovery_policy(
        config: EngineConfig,
        recovery_keeps_superseded_segments: bool,
    ) -> Result<Self, Error> {
        validate_retention(&config)?;
        let logical_wall_ms = config.initial_wall_ms;
        let monotonic_ms = config.initial_monotonic_ms;
        let mut engine = Self {
            config,
            state: State::Recovering,
            monotonic_ms,
            logical_wall_ms,
            tables: Vec::new(),
            segments: BTreeMap::new(),
            operations: HashMap::new(),
            next_operation: 0,
            next_commit: 0,
            commits: Vec::new(),
            failed_since_commit: false,
            pending_io_bytes: 0,
            actions: VecDeque::new(),
            notifications: VecDeque::new(),
            sealed: Vec::new(),
            startup_expiry_candidates: StartupExpiryCandidates::default(),
            automatic_compaction_pending: None,
            compaction: None,
            next_compaction: 0,
            compaction_skips: BTreeSet::new(),
            compaction_pair_skips: BTreeSet::new(),
            replaced_inputs: BTreeMap::new(),
            next_sequences: BTreeMap::new(),
            pending_drops: VecDeque::new(),
            in_flight_drop: None,
            recovery_keeps_superseded_segments,
        };
        let operation = engine.new_operation(OperationKind::List, 0);
        engine.actions.push_back(Action::List { operation });
        Ok(engine)
    }

    /// 時間 transform のパーティションでテーブルを作る。
    ///
    /// 受け付けた時刻の 1 時間ごとのパーティションになる。それ以外のパーティションを
    /// 使う場合は [`Engine::create_table_with_partition`] を使う。
    ///
    /// field ID は [`Engine::create_table_with_partitions_and_ids`] で `partition_column_id` を
    /// 省略した場合と同じ規則で採番する。保存済みのパーティション用カラムの ID を
    /// 引き継ぐ場合は、同メソッドで明示する。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - テーブル名として使えない名前である ([`Error::InvalidName`])
    /// - 同じ名前のテーブルが既にある ([`Error::DuplicateTable`])
    /// - 予約されたカラム名がある ([`Error::ReservedColumnName`])
    /// - field ID が範囲外、重複、または枯渇している ([`Error::InvalidSchema`])
    /// - 保持期間が 1 時間より短い ([`Error::RetentionShorterThanPartitionUnit`])
    /// - 復旧したセグメントのパーティションが指定と合わない ([`Error::PartitionKindMismatch`])
    pub fn create_table(&mut self, name: &str, schema: Schema) -> Result<TableId, Error> {
        self.create_table_with_partition(
            name,
            schema,
            PartitionSpec::time(crate::iceberg::schema::PartitionTransform::Hour),
        )
    }

    /// 指定したパーティションの決め方でテーブルを作る。
    ///
    /// 保持期間は、[`EngineConfig::retention`] のテーブルごとの設定、またはストア全体の
    /// 設定を使う。テーブルの作成時に保持期間を指定することはできない。時間 transform の
    /// コンポーネントを持つパーティションは丸ごと期限切れになり、値 transform だけの
    /// パーティションは時間では期限切れにならない。複数フィールドの spec でも、時間
    /// transform のフィールドがあれば保持期間を適用できる。保持期間は、テーブルの時間
    /// transform のウィンドウの幅以上でなければならない。
    ///
    /// field ID は [`Engine::create_table_with_partitions_and_ids`] で `partition_column_id` を
    /// 省略した場合と同じ規則で採番する。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - テーブル名として使えない名前である ([`Error::InvalidName`])
    /// - 同じ名前のテーブルが既にある ([`Error::DuplicateTable`])
    /// - 予約されたカラム名がある ([`Error::ReservedColumnName`])
    /// - field ID が範囲外、重複、または枯渇している ([`Error::InvalidSchema`])
    /// - パーティションの指定が正しくない ([`Error::InvalidPartitionSpec`]、
    ///   [`Error::UnknownPartitionSource`]、[`Error::PartitionSourceNotInt64`]、
    ///   [`Error::PartitionSourceNotIdentityType`])
    /// - 保持期間が、テーブルの時間 transform のウィンドウの幅より短い
    ///   ([`Error::RetentionShorterThanPartitionUnit`])
    /// - 復旧で見つけた同じテーブルのセグメントのパーティションの種類が spec と違う、または
    ///   時間 transform のウィンドウに整列していない ([`Error::PartitionKindMismatch`])
    pub fn create_table_with_partition(
        &mut self,
        name: &str,
        schema: Schema,
        partition: PartitionSpec,
    ) -> Result<TableId, Error> {
        self.create_table_with_partitions(name, schema, PartitionSpecs::single(partition))
    }

    /// 指定した partition spec の履歴でテーブルを作る。
    ///
    /// spec の履歴は spec ID の昇順であり、現在の spec ID は履歴の添字である。既存の
    /// ストアを開き直すときは、カタログに記録した履歴を渡す。復旧で見つけたセグメントは、
    /// パスに書かれた spec ID と履歴を照合する。
    ///
    /// パーティション用カラムにはユーザーカラムの最大 ID の次を割り当てる。カラムを
    /// 追加したテーブルなど、保存済みの ID を引き継ぐ場合は
    /// [`Engine::create_table_with_partitions_and_ids`] で明示する。
    ///
    /// それ以外の条件は [`Engine::create_table_with_partition`] と同じである。履歴のどの
    /// spec もスキーマと整合し、保持期間を適用できる必要がある。
    pub fn create_table_with_partitions(
        &mut self,
        name: &str,
        schema: Schema,
        partitions: PartitionSpecs,
    ) -> Result<TableId, Error> {
        self.create_table_with_partitions_and_ids(name, schema, partitions, None)
    }

    /// ユーザーカラムとパーティション用カラムの field ID を指定してテーブルを作る。
    ///
    /// [`resolve_field_ids`] の新規テーブルの規則で採番する。`partition_column_id` を
    /// 含めて明示された最大 ID の次から、すべて省略した場合は 1 から、未指定の
    /// ユーザーカラムに順に割り当てる。`partition_column_id` を省略すると最後に採番する。
    ///
    /// 復旧ではセグメントのパスからカラムの ID や切り出し定義を復元できない。
    /// [`Engine::table_schema`] で取得して保存したユーザーカラムの定義と ID、
    /// パーティション用カラムの ID、partition spec の履歴を渡す。
    ///
    /// ID が 1 以上 [`crate::iceberg::schema::MAX_FIELD_ID`] 以下でない、重複する、または
    /// 採番できる ID がない場合は [`Error::InvalidSchema`] を返す。その他のエラーと
    /// spec の履歴の条件は [`Engine::create_table_with_partitions`] と同じである。
    pub fn create_table_with_partitions_and_ids(
        &mut self,
        name: &str,
        schema: Schema,
        partitions: PartitionSpecs,
        partition_column_id: Option<i32>,
    ) -> Result<TableId, Error> {
        self.ensure_ready()?;
        if !partition_path::is_valid_name(name) {
            return Err(Error::InvalidName {
                name: name.to_string(),
            });
        }
        let schema = normalize_schema(schema, partition_column_id, None)?;
        // 履歴のどの spec も、スキーマと整合しなければならない。過去の spec も、その spec で
        // 書かれたデータファイルを読むために使う
        for partition in partitions.specs() {
            validate_partition_spec(&schema, partition)?;
        }
        // 保持期間は、テーブルの時間 transform のウィンドウの幅以上でなければならない。時間
        // 単位はテーブルごとに違うため、ストア全体の設定だけでは検証できない
        if let Some(max_age_ms) = self.config.retention.max_age_ms_for(name) {
            for partition in partitions.specs() {
                let Some(unit_ms) = partition
                    .time_transform()
                    .and_then(PartitionTransform::minimum_window_ms)
                else {
                    continue;
                };
                if max_age_ms < unit_ms {
                    return Err(Error::RetentionShorterThanPartitionUnit {
                        max_age_ms,
                        unit_ms,
                    });
                }
            }
        }
        // 復旧で見つけたセグメントのパーティションの種類が spec と食い違う場合、および時間
        // transform のウィンドウに整列していない場合は受け付けない。食い違ったまま書き込むと、
        // リテンションやコンパクションの対象を誤る
        if self.sealed.iter().any(|segment| {
            segment.table == name
                && !partition_path::partition_matches_specs(
                    &segment.partition,
                    &partitions,
                    &schema,
                )
        }) {
            return Err(Error::PartitionKindMismatch {
                name: name.to_string(),
            });
        }
        if self.tables.iter().any(|table| table.name == name) {
            return Err(Error::DuplicateTable {
                name: name.to_string(),
            });
        }
        let id = u32::try_from(self.tables.len())
            .expect("never fails: the number of tables held in memory fits in u32");
        // アクティブな時間パーティションは、テーブルごとに現在の spec とロジカルウォールから
        // 決める。値 transform だけの spec は時間で切り替えない
        let active_time_start_ms = partitions
            .current()
            .time_transform()
            .and_then(|transform| time_window_start(transform, self.logical_wall_ms));
        self.tables.push(Table {
            name: name.to_string(),
            schema,
            partitions,
            open: BTreeMap::new(),
            active_time_start_ms,
        });
        let index = usize::try_from(id)
            .expect("never fails: the number of tables held in memory fits in usize");
        self.add_startup_expiry_candidates(index);
        Ok(TableId::new(id))
    }

    /// 起動した実時刻の上で期限切れに見えるパーティションを、概要へ足す。
    ///
    /// パーティションの終了時刻は spec の時間 transform から決まるため、テーブルを登録した
    /// ときに、そのテーブルの確定済みのセグメントを数える。起動時には物理的なドロップを
    /// 行わず、残している対象の概要だけを知らせる。
    fn add_startup_expiry_candidates(&mut self, index: usize) {
        let boot_wall_ms = self.config.initial_wall_ms;
        let name = self.tables[index].name.clone();
        let Some(max_age_ms) = self.config.retention.max_age_ms_for(&name) else {
            return;
        };
        let cutoff = boot_wall_ms.saturating_sub(max_age_ms);
        let current_spec_id = self.tables[index].partitions.current_spec_id();
        // 現在の spec のアクティブなウィンドウは、追記先であるため候補にしない
        let active_time_start_ms = self.tables[index]
            .partitions
            .current()
            .time_transform()
            .and_then(|transform| time_window_start(transform, boot_wall_ms));
        let mut partitions: BTreeSet<PartitionKey> = BTreeSet::new();
        let mut segments = 0usize;
        let mut bytes = 0u64;
        for segment in &self.sealed {
            if segment.table != name {
                continue;
            }
            let Some(spec) = self.tables[index]
                .partitions
                .get(segment.partition.spec_id())
            else {
                continue;
            };
            let Some(transform) = spec.time_transform() else {
                continue;
            };
            let Some(start_ms) = segment.partition.time_start_ms() else {
                continue;
            };
            if segment.partition.spec_id() == current_spec_id
                && active_time_start_ms == Some(start_ms)
            {
                continue;
            }
            let Some(end_ms) = transform.time_window_end(start_ms) else {
                continue;
            };
            if end_ms > cutoff {
                continue;
            }
            partitions.insert(segment.partition.clone());
            segments += 1;
            bytes = bytes.saturating_add(segment.num_bytes);
        }
        self.startup_expiry_candidates.partitions += partitions.len();
        self.startup_expiry_candidates.segments += segments;
        self.startup_expiry_candidates.bytes =
            self.startup_expiry_candidates.bytes.saturating_add(bytes);
    }

    /// テーブルのスキーマを、末尾へのカラム追加だけで広げる。
    ///
    /// 開いているセグメントを確定してからスキーマを広げる。追加したカラムは、それ以降の
    /// 行から書く。既存のカラムの名前、型、並び、NULL の許容、VARIANT の切り出し定義は
    /// 変えられない。同じスキーマなら何もしない。
    ///
    /// 既存の field ID は省略しても引き継ぐ。追加するカラムは [`resolve_field_ids`] に従い、
    /// パーティション用カラムを含むそれまでの最大 ID を超える ID を左から順に指定する。
    /// 省略したカラムにはその時点の最大 ID の次を割り当てる。
    ///
    /// 次の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - 存在しないテーブルを指定した ([`Error::UnknownTable`])
    /// - 予約されたカラム名がある ([`Error::ReservedColumnName`])
    /// - 既存のカラムを変える、または削除する ([`Error::SchemaChangeNotAppendOnly`])
    /// - 既存の field ID を変更する、追加するカラムの ID が不正、または採番できる ID がない
    ///   ([`Error::InvalidSchema`])
    pub fn alter_table(&mut self, table: TableId, schema: Schema) -> Result<(), Error> {
        self.ensure_ready()?;
        let index = self
            .table_index(table)
            .ok_or(Error::UnknownTable { table })?;
        let schema = normalize_schema(schema, None, Some(&self.tables[index]))?;
        if self.tables[index].schema == schema {
            return Ok(());
        }
        // 開いているセグメントは古いスキーマで書いているため、すべて先に確定へ進める。
        // パーティションごとに開いているセグメントがあり得る
        let open: Vec<SegmentKey> = self.tables[index].open.values().cloned().collect();
        for key in open {
            self.seal_segment(key);
        }
        self.tables[index].schema = schema;
        let table_name = self.tables[index].name.clone();
        self.clear_compaction_skips_of_table(&table_name);
        Ok(())
    }

    /// 指定したテーブルの確定済みセグメントのコンパクションスキップを解除する
    ///
    /// スキーマを変えると、読めなかったセグメントも含めて対象を選び直す。ほかの
    /// テーブルのスキップは残し、自動コンパクションも全パーティションを再探索する。
    pub(super) fn clear_compaction_skips_of_table(&mut self, table_name: &str) {
        self.compaction_skips.retain(|path| {
            !self
                .sealed
                .iter()
                .any(|segment| segment.table == table_name && &segment.path == path)
        });
        self.automatic_compaction_pending = None;
    }

    /// テーブルの partition spec を変更する。
    ///
    /// 新しい spec を履歴の末尾へ追加し、現在の spec にする。開いているセグメントはすべて
    /// 先に確定へ進めるため、以降の行の追加は新しい spec で書かれる。既存のデータファイルは
    /// 作成時の spec ID のまま残り、変更後も古い spec のデータとして読める。
    ///
    /// 追加した spec ID を返す。現在の spec と同じ指定を渡した場合と、履歴に同じ spec が
    /// 既にある場合は、何も追加せずにその spec ID を現在の spec にして返す。後者は、
    /// パーティションの指定を元に戻したときに、同じ spec を履歴へ重複して追加しないためで
    /// ある。Iceberg の仕様では、partition spec の履歴に同じ layout を重複して持たせるより、
    /// `default-spec-id` を既存の spec へ戻す。
    ///
    /// 次の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - 存在しないテーブルを指定した ([`Error::UnknownTable`])
    /// - パーティションの指定が正しくない ([`Error::InvalidPartitionSpec`] など)
    /// - 保持期間が、新しい spec の時間 transform のウィンドウの幅より短い
    ///   ([`Error::RetentionShorterThanPartitionUnit`])
    pub fn alter_partition(
        &mut self,
        table: TableId,
        partition: PartitionSpec,
    ) -> Result<u32, Error> {
        self.ensure_ready()?;
        let index = self
            .table_index(table)
            .ok_or(Error::UnknownTable { table })?;
        validate_partition_spec(&self.tables[index].schema, &partition)?;
        // 保持期間を適用するテーブルでは、新しい spec の時間単位でも保持期間を検証する
        if let Some(max_age_ms) = self
            .config
            .retention
            .max_age_ms_for(&self.tables[index].name)
            && let Some(unit_ms) = partition
                .time_transform()
                .and_then(PartitionTransform::minimum_window_ms)
            && max_age_ms < unit_ms
        {
            return Err(Error::RetentionShorterThanPartitionUnit {
                max_age_ms,
                unit_ms,
            });
        }
        if self.tables[index].partitions.current() == &partition {
            return Ok(self.tables[index].partitions.current_spec_id());
        }
        // 開いているセグメントは古い spec で書いているため、すべて先に確定へ進める。
        // パーティションごとに開いているセグメントがあり得る
        let open: Vec<SegmentKey> = self.tables[index].open.values().cloned().collect();
        for key in open {
            self.seal_segment(key);
        }
        // 履歴に同じ spec があれば、追加せずに現在の spec を切り替える
        let spec_id = match self.tables[index].partitions.find(&partition) {
            Some(spec_id) => {
                self.tables[index].partitions.set_current(spec_id);
                spec_id
            }
            None => self.tables[index].partitions.push(partition),
        };
        // 新しい spec の時間 transform で、アクティブなウィンドウを決め直す。値 transform だけの
        // spec は時間で切り替えない
        self.tables[index].active_time_start_ms = self.tables[index]
            .partitions
            .current()
            .time_transform()
            .and_then(|transform| time_window_start(transform, self.logical_wall_ms));
        Ok(spec_id)
    }

    /// テーブルに行を追加する。
    ///
    /// 追加した行はメモリ上にバッファリングされるだけで、この時点では永続化されない。
    /// バッファが目安のサイズに達するとローグループの書き込みを依頼し、セグメントが
    /// 最大サイズに達するとセグメントを確定して次のセグメントへ移る。
    ///
    /// `monotonic_ms` は、[`Event::Tick`] と同じ単調時計の値である。追加の時刻として
    /// セグメントのローテーションの判定に使い、ロジカルウォールも進める。値が
    /// パーティションの境界を越えていれば、その場でパーティションを切り替え、追加する行は
    /// 新しいパーティションへ入れる。古いパーティションへ押し込めることはしない。
    ///
    /// セグメントは最初の行を取り込むときに開く。行のないバッチはセグメントを開かない。
    ///
    /// エラーを返した場合、エンジンの状態は変化しない。ただし、所有権を受け取る
    /// [`Engine::append_owned`] は、エラーのときにバッチを失う。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - 存在しないテーブルを指定した ([`Error::UnknownTable`])
    /// - 完了していない書き込みが上限を超えている ([`Error::Backpressure`])
    /// - 単調時計が、前に受け付けた値より小さい ([`Error::MonotonicTimeWentBackwards`])
    /// - 新しいセグメントを開く必要があるが、連番を使い切っている
    ///   ([`Error::SequenceExhausted`])
    /// - バッチがテーブルのスキーマに合わない ([`Error::Parquet`])
    pub fn append(
        &mut self,
        table: TableId,
        batch: &ColumnBatch,
        monotonic_ms: u64,
    ) -> Result<(), Error> {
        self.append_batch(
            table,
            BatchInput::Borrowed(batch),
            AppendTarget::Active { monotonic_ms },
        )
    }

    /// テーブルに行を追加する。バッチの所有権を受け取る。
    ///
    /// 意味・状態遷移・エラーは [`Engine::append`] と同じである。追加した行を保持する間だけ
    /// バッチのメモリを使い回すため、可変長の値を深く複写しない。
    pub fn append_owned(
        &mut self,
        table: TableId,
        batch: ColumnBatch,
        monotonic_ms: u64,
    ) -> Result<(), Error> {
        self.append_batch(
            table,
            BatchInput::Owned(batch),
            AppendTarget::Active { monotonic_ms },
        )
    }

    /// 指定したパーティションへ行を追加する。
    ///
    /// [`Engine::append`] と違い、追記先をロジカルウォールから決めず、アクティブ
    /// パーティションも切り替えない。指定したパーティションのセグメントが開いていれば
    /// そこへ追加し、開いていなければ新しいセグメントを開いて追加する。同じテーブルでも、
    /// パーティションごとにセグメントを同時に開いたままにできる。
    ///
    /// 追記先を明示できるのは、受け付けた時刻の時間 transform 1 フィールドだけの spec の
    /// テーブルだけである。値 transform のフィールドと複数フィールドの spec では、追記先が
    /// 行の値から決まるため、[`Error::ExplicitPartitionNotSupported`] を返す。
    ///
    /// 単調時計は進めない。行グループの経過時間は、最後に受け付けた単調時計の値から数える。
    ///
    /// セグメントは最初の行を取り込むときに開く。行のないバッチはセグメントを開かない。
    ///
    /// エラーを返した場合、エンジンの状態は変化しない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 起動時の復旧が完了していない ([`Error::NotReady`])
    /// - 存在しないテーブルを指定した ([`Error::UnknownTable`])
    /// - 完了していない書き込みが上限を超えている ([`Error::Backpressure`])
    /// - `partition_start_ms` がパーティションの幅に整列していない
    ///   ([`Error::UnalignedPartition`])
    /// - 新しいセグメントを開く必要があるが、連番を使い切っている
    ///   ([`Error::SequenceExhausted`])
    /// - バッチがテーブルのスキーマに合わない ([`Error::Parquet`])
    pub fn append_to_partition(
        &mut self,
        table: TableId,
        partition_start_ms: u64,
        batch: &ColumnBatch,
    ) -> Result<(), Error> {
        self.append_batch(
            table,
            BatchInput::Borrowed(batch),
            AppendTarget::Partition { partition_start_ms },
        )
    }

    /// バッチをテーブルに追加する。[`Engine::append`]、[`Engine::append_owned`]、
    /// [`Engine::append_to_partition`] の共通処理である。
    fn append_batch(
        &mut self,
        table: TableId,
        input: BatchInput<'_>,
        target: AppendTarget,
    ) -> Result<(), Error> {
        self.ensure_ready()?;
        let Some(index) = self.table_index(table) else {
            return Err(Error::UnknownTable { table });
        };
        if self.pending_io_bytes > self.config.max_pending_io_bytes {
            return Err(Error::Backpressure {
                pending_bytes: self.pending_io_bytes,
                limit: self.config.max_pending_io_bytes,
            });
        }
        if self.tables[index].partitions.current().is_time() {
            return self.append_time(index, table, input, target);
        }
        self.append_composite(index, table, input, target)
    }

    /// 時間 transform のパーティションへ、バッチを追加する。
    fn append_time(
        &mut self,
        index: usize,
        table: TableId,
        input: BatchInput<'_>,
        target: AppendTarget,
    ) -> Result<(), Error> {
        // 追記には現在の spec を使う。spec を変えた後に残っている古い spec のセグメントとは
        // パスも連番も分かれる
        let spec_id = self.tables[index].partitions.current_spec_id();
        let transform = self.tables[index]
            .partitions
            .current()
            .time_transform()
            .expect("never fails: a time transform spec has a time transform");
        // 追記先のパーティションと、追加の時刻を決める。どちらも、状態を変える前に決める
        let (partition_start_ms, monotonic_ms, rotates) = match target {
            AppendTarget::Active { monotonic_ms } => {
                // 単調時計の後退は、時計を進める前に拒否する。状態は変化させない
                if monotonic_ms < self.monotonic_ms {
                    return Err(Error::MonotonicTimeWentBackwards {
                        last_ms: self.monotonic_ms,
                        now_ms: monotonic_ms,
                    });
                }
                // この追加でパーティションを切り替える必要があるかを、時計を進める前に決める。
                // 切り替えない場合、ロジカルウォールから決まるパーティションは現在の
                // アクティブパーティションと等しい
                let elapsed_ms = monotonic_ms - self.monotonic_ms;
                let next_logical_wall_ms = self.logical_wall_ms.saturating_add(elapsed_ms);
                let next_partition_start_ms = time_window_start(transform, next_logical_wall_ms)
                    .expect("never fails: the logical wall fits in the time transform window");
                let rotates = self.tables[index]
                    .active_time_start_ms
                    .is_none_or(|active| next_partition_start_ms > active);
                (next_partition_start_ms, monotonic_ms, rotates)
            }
            AppendTarget::Partition { partition_start_ms } => {
                // 復旧は、spec の時間 transform のウィンドウに整列したパーティションのパスだけを
                // 受け付ける。整列していないパーティションへ書くと、次に起動したときに復旧に
                // 失敗する
                if !is_aligned_to_time_window(transform, partition_start_ms) {
                    return Err(Error::UnalignedPartition {
                        partition_start_ms,
                        transform: transform.name(),
                    });
                }
                // 削除が進行中のパーティションのディレクトリへ書くと、削除と競合して
                // 追加した行が失われる。削除が完了するまでは受け付けない
                if self.is_being_dropped(
                    &self.tables[index].name,
                    &PartitionKey::time_in_spec(spec_id, partition_start_ms),
                ) {
                    return Err(Error::PartitionBeingDropped {
                        table,
                        partition_start_ms,
                    });
                }
                // 明示されたパーティションへは、ロジカルウォールを進めず、アクティブ
                // パーティションも切り替えずに追加する
                (partition_start_ms, self.monotonic_ms, false)
            }
        };
        let partition = PartitionKey::time_in_spec(spec_id, partition_start_ms);
        let row_group_target_bytes = self.config.row_group_target_bytes;
        let num_rows = input.num_rows();

        // 追加先のパーティションで、すでにセグメントを開いていれば、そこへ追加する。
        // エンコーダーは検証に失敗しても状態を変えないため、その場合は時計もローテーションも
        // 状態も変えない
        if let Some(key) = self.tables[index].open.get(&partition).cloned() {
            let segment = self
                .segments
                .get_mut(&key)
                .expect("never fails: a table's open segment is always tracked");
            let Phase::Open {
                encoder,
                row_group_started_at_ms,
            } = &mut segment.phase
            else {
                unreachable!("never happens: a table's open segment is always in the open phase");
            };
            let was_empty = encoder.buffered_rows() == 0;
            input.append_to(encoder, partition_start_ms)?;
            if was_empty {
                *row_group_started_at_ms = monotonic_ms;
            }
            segment.rows += num_rows as u64;
            // 行がない間は書き出さない。目安のサイズが 0 の場合に、行のない追加だけで
            // 空のローグループを書き出そうとするのを防ぐ
            let reached_target =
                encoder.buffered_rows() > 0 && encoder.buffered_bytes() >= row_group_target_bytes;
            self.record_monotonic(monotonic_ms);
            if rotates {
                self.roll_time_partitions();
            }
            if reached_target {
                self.flush_row_group(&key);
            }
            return Ok(());
        }

        // 新しいセグメントを開く。このパーティションで使う連番を先に確かめ、バッチも先に
        // 検証する。ここで失敗すれば、時計もローテーションも状態も変えない。行のない
        // バッチはセグメントを開かないが、スキーマの検証だけは同じように行う
        let Some(sequence) = self.next_sequence(index, &partition) else {
            return Err(Error::SequenceExhausted { table });
        };
        let mut encoder = ParquetEncoder::new(
            storage_schema(&self.tables[index].schema),
            self.config.encoder,
        );
        input.append_to(&mut encoder, partition_start_ms)?;
        let reached_target = num_rows > 0 && encoder.buffered_bytes() >= row_group_target_bytes;

        // ここから先は、検証で失敗しない
        self.record_monotonic(monotonic_ms);
        if rotates {
            self.roll_time_partitions();
        }
        if num_rows == 0 {
            return Ok(());
        }

        self.advance_sequence(index, &partition, sequence);
        let key = SegmentKey {
            table,
            partition,
            sequence,
        };
        self.tables[index]
            .open
            .insert(key.partition.clone(), key.clone());
        self.segments.insert(
            key.clone(),
            Segment {
                phase: Phase::Open {
                    encoder,
                    row_group_started_at_ms: monotonic_ms,
                },
                created: false,
                pending_writes: 0,
                opened_at_ms: monotonic_ms,
                rows: num_rows as u64,
                bytes: 0,
            },
        );
        if reached_target {
            self.flush_row_group(&key);
        }
        Ok(())
    }

    /// 複数フィールドのパーティションへ、バッチを追加する。
    ///
    /// 行ごとに、各フィールドの transform の結果を並べた複合キーを計算し、複合キーごとに
    /// バッチを分割して、複合キーごとのセグメントへ追加する。時間 transform のフィールドが
    /// あれば、そのコンポーネントはロジカルウォールから決まる。identity transform では Int64 の
    /// 値と String の値のどちらもコンポーネントになり、String では値ごとに
    /// `p/.../s_<base64url>` のセグメントへ分かれる。値 transform のソースのカラムが NULL の
    /// 行は、そのフィールドを `null` のコンポーネントにする (void transform だけは NULL の行も
    /// 同じコンポーネントへ送る)。複合キーごとにセグメントを開いたままにするため、アクティブ
    /// パーティションのローテーションでは確定しない。時間 transform のフィールドがある場合は、
    /// アクティブパーティションが切り替わった時点で、前の時間コンポーネントを持つセグメントを
    /// 確定へ進める。セグメントのローテーションは、サイズとコミットでも行う。
    ///
    /// 状態を変える前に、分割したすべてのバッチを検証する。1 つでも検証に失敗した場合は、
    /// 時計もセグメントも変えない。
    fn append_composite(
        &mut self,
        index: usize,
        table: TableId,
        input: BatchInput<'_>,
        target: AppendTarget,
    ) -> Result<(), Error> {
        let AppendTarget::Active { monotonic_ms } = target else {
            // 値 transform の追記先は行の値から決まるため、外から指定できない
            return Err(Error::ExplicitPartitionNotSupported { table });
        };
        // 単調時計の後退は、時計を進める前に拒否する。状態は変化させない
        if monotonic_ms < self.monotonic_ms {
            return Err(Error::MonotonicTimeWentBackwards {
                last_ms: self.monotonic_ms,
                now_ms: monotonic_ms,
            });
        }
        // 追記後のロジカルウォールから、時間 transform のウィンドウの開始時刻を決める。
        // 値 transform のフィールドだけの spec は時刻で分けないが、データファイルの合成
        // カラムには受け付けた時刻を書く
        let elapsed_ms = monotonic_ms - self.monotonic_ms;
        let next_logical_wall_ms = self.logical_wall_ms.saturating_add(elapsed_ms);
        let time_start_ms = self.tables[index]
            .partitions
            .current()
            .time_transform()
            .and_then(|transform| time_window_start(transform, next_logical_wall_ms));
        let received_partition_start_ms = time_start_ms.unwrap_or(next_logical_wall_ms);
        // 時間 transform のフィールドがある場合、アクティブなウィンドウが切り替わると
        // 前の時間コンポーネントを持つセグメントを確定へ進める
        let spec_id = self.tables[index].partitions.current_spec_id();
        let rotates = time_start_ms.is_some_and(|start_ms| {
            self.tables[index]
                .active_time_start_ms
                .is_none_or(|active| start_ms > active)
        });
        let schema = storage_schema(&self.tables[index].schema);
        let groups = partition_groups(
            input.batch(),
            self.tables[index].partitions.current(),
            &self.tables[index].schema,
            received_partition_start_ms,
            spec_id,
        )?;
        let row_group_target_bytes = self.config.row_group_target_bytes;

        // 行のないバッチはセグメントを開かないが、スキーマの検証だけは同じように行う
        if groups.is_empty() {
            let encoder = ParquetEncoder::new(schema, self.config.encoder);
            encoder
                .validate_append_with_partition_start(input.batch())
                .map_err(|error| Error::Parquet { error })?;
            self.record_monotonic(monotonic_ms);
            return Ok(());
        }

        // 追記先と、新しいセグメントを開く場合の連番をすべて決める
        let mut sequences = Vec::with_capacity(groups.len());
        for group in &groups {
            if self.tables[index].open.contains_key(&group.partition) {
                sequences.push(None);
            } else {
                let sequence = self
                    .next_sequence(index, &group.partition)
                    .ok_or(Error::SequenceExhausted { table })?;
                sequences.push(Some(sequence));
            }
        }

        // すべての分割したバッチを検証する。エンコーダーは検証に失敗しても状態を変えない
        for (group, sequence) in groups.iter().zip(&sequences) {
            match sequence {
                Some(_) => {
                    let encoder = ParquetEncoder::new(
                        storage_schema(&self.tables[index].schema),
                        self.config.encoder,
                    );
                    encoder
                        .validate_append_with_partition_start(&group.batch)
                        .map_err(|error| Error::Parquet { error })?;
                }
                None => {
                    let key = self.tables[index]
                        .open
                        .get(&group.partition)
                        .cloned()
                        .expect("never fails: the target is open");
                    let segment = self
                        .segments
                        .get(&key)
                        .expect("never fails: a table's open segment is always tracked");
                    let Phase::Open { encoder, .. } = &segment.phase else {
                        unreachable!(
                            "never happens: a table's open segment is always in the open phase"
                        );
                    };
                    encoder
                        .validate_append_with_partition_start(&group.batch)
                        .map_err(|error| Error::Parquet { error })?;
                }
            }
        }

        // ここから先は、検証で失敗しない
        self.record_monotonic(monotonic_ms);
        if rotates {
            self.roll_time_partitions();
        }
        for (group, sequence) in groups.into_iter().zip(sequences) {
            let rows = group.batch.num_rows();
            match sequence {
                Some(sequence) => {
                    self.advance_sequence(index, &group.partition, sequence);
                    let mut encoder = ParquetEncoder::new(
                        storage_schema(&self.tables[index].schema),
                        self.config.encoder,
                    );
                    encoder
                        .append_batch_owned_with_partition_start(
                            group.batch,
                            received_partition_start_ms,
                        )
                        .expect("never fails: the batch was validated");
                    let reached_target =
                        rows > 0 && encoder.buffered_bytes() >= row_group_target_bytes;
                    let key = SegmentKey {
                        table,
                        partition: group.partition.clone(),
                        sequence,
                    };
                    self.tables[index]
                        .open
                        .insert(group.partition.clone(), key.clone());
                    self.segments.insert(
                        key.clone(),
                        Segment {
                            phase: Phase::Open {
                                encoder,
                                row_group_started_at_ms: monotonic_ms,
                            },
                            created: false,
                            pending_writes: 0,
                            opened_at_ms: monotonic_ms,
                            rows: rows as u64,
                            bytes: 0,
                        },
                    );
                    if reached_target {
                        self.flush_row_group(&key);
                    }
                }
                None => {
                    let key = self.tables[index]
                        .open
                        .get(&group.partition)
                        .cloned()
                        .expect("never fails: the target is open");
                    let segment = self
                        .segments
                        .get_mut(&key)
                        .expect("never fails: a table's open segment is always tracked");
                    let Phase::Open {
                        encoder,
                        row_group_started_at_ms,
                    } = &mut segment.phase
                    else {
                        unreachable!(
                            "never happens: a table's open segment is always in the open phase"
                        );
                    };
                    let was_empty = encoder.buffered_rows() == 0;
                    encoder
                        .append_batch_owned_with_partition_start(
                            group.batch,
                            received_partition_start_ms,
                        )
                        .expect("never fails: the batch was validated");
                    if was_empty {
                        *row_group_started_at_ms = monotonic_ms;
                    }
                    segment.rows += rows as u64;
                    let reached_target = encoder.buffered_rows() > 0
                        && encoder.buffered_bytes() >= row_group_target_bytes;
                    if reached_target {
                        self.flush_row_group(&key);
                    }
                }
            }
        }
        Ok(())
    }

    /// 指定したテーブルの指定したパーティションで、次に開くセグメントの連番を返す。
    ///
    /// 復旧で見つけたセグメントの続き、またはこの起動で開いたセグメントの続きから始まる。
    /// 連番を使い切っている場合は `None` を返す。
    fn next_sequence(&self, index: usize, partition: &PartitionKey) -> Option<u64> {
        self.next_sequences
            .get(&self.tables[index].name)
            .and_then(|sequences| sequences.get(partition))
            .copied()
            .unwrap_or(Some(0))
    }

    /// セグメントを開いたことを、パーティションとテーブルごとの連番の記録へ反映する。
    fn advance_sequence(&mut self, index: usize, partition: &PartitionKey, sequence: u64) {
        let table = self.tables[index].name.clone();
        self.next_sequences
            .entry(table)
            .or_default()
            .insert(partition.clone(), sequence.checked_add(1));
    }

    /// 確定済みのセグメントに割り当てた連番を、次に開くセグメントの連番の記録へ反映する。
    ///
    /// 復旧で見つけた、書きかけで削除したセグメントの連番の方が先に進んでいる場合は、
    /// その記録を巻き戻さない。連番の記録が `None` (使い切った) の場合も変えない。
    fn reserve_sequence_for_table(&mut self, table: &str, partition: &PartitionKey, sequence: u64) {
        let sequences = self.next_sequences.entry(table.to_string()).or_default();
        let current = sequences.get(partition).copied().unwrap_or(Some(0));
        let next = match (current, sequence.checked_add(1)) {
            (Some(current), Some(next)) => Some(current.max(next)),
            _ => None,
        };
        sequences.insert(partition.clone(), next);
    }

    /// これまでに追加した行をすべて確定済みのセグメントとして公開するよう依頼する。
    ///
    /// 開いているセグメントをすべて確定へ進め、その公開が終わった時点で
    /// [`Notification::CommitCompleted`] を通知する。対象のセグメントが I/O の失敗で
    /// 破棄された場合、および前回のコミット以降にセグメントが破棄されていた場合は
    /// [`Notification::CommitFailed`] を通知する。
    ///
    /// 公開すべきセグメントがない場合は、ただちに完了を通知する。
    ///
    /// 起動時の復旧が完了していない場合は [`Error::NotReady`] を返す。
    pub fn commit(&mut self) -> Result<CommitId, Error> {
        self.ensure_ready()?;
        let id = CommitId::new(self.next_commit);
        self.next_commit += 1;

        // 開いているセグメントがすべてパーティションごとにあり得るため、すべて確定へ進める。
        // 確定したセグメントはコミットの完了を待つ対象になる
        for index in 0..self.tables.len() {
            let open: Vec<SegmentKey> = self.tables[index].open.values().cloned().collect();
            for key in open {
                self.seal_segment(key);
            }
        }

        if self.failed_since_commit {
            // 失われた行があることを、このコミットの失敗として報告する
            self.failed_since_commit = false;
            self.notifications
                .push_back(Notification::CommitFailed { commit: id });
            return Ok(id);
        }

        // 開いていたセグメントは確定へ進めたため、残っている進行中のセグメントは
        // すべて公開待ちである
        let waiting: BTreeSet<SegmentKey> = self.segments.keys().cloned().collect();
        if waiting.is_empty() {
            self.notifications
                .push_back(Notification::CommitCompleted { commit: id });
        } else {
            self.commits.push(PendingCommit { id, waiting });
        }
        Ok(id)
    }

    /// 外部からの通知を処理する。
    ///
    /// エラーを返した場合、エンジンの状態は変化しない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 依頼していない、または結果を受け取り済みの操作である ([`Error::UnknownOperation`])
    /// - 操作の種類に合わない形式の通知である ([`Error::UnexpectedEvent`])
    /// - [`Event::Tick`] の単調時計が、前に受け付けた値より小さい
    ///   ([`Error::MonotonicTimeWentBackwards`])
    pub fn handle_event(&mut self, event: Event) -> Result<(), Error> {
        match event {
            Event::Tick { now_ms } => self.handle_tick(now_ms),
            Event::IoCompleted { operation } => self.handle_io_result(operation, true),
            Event::IoFailed { operation } => self.handle_io_result(operation, false),
            Event::Listed { operation, entries } => self.handle_listed(operation, entries),
            Event::ReadCompleted { operation, bytes } => {
                self.handle_read_completed(operation, &bytes)
            }
        }
    }

    /// 次に実行すべき I/O 操作を取り出す。
    ///
    /// 実行すべき操作がない場合は `None` を返す。
    pub fn poll_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    /// 次の通知を取り出す。
    ///
    /// 通知がない場合は `None` を返す。
    pub fn poll_notification(&mut self) -> Option<Notification> {
        self.notifications.pop_front()
    }

    /// 確定済みのセグメントの一覧を返す。
    ///
    /// 起動時に見つけた過去のセグメントと、このエンジンが公開したセグメントを含む。
    /// 書き込み中のセグメントは含まない。期限切れとして扱ったセグメントは、ディレクトリの
    /// 物理的な削除が完了する前でも一覧から外れる (論理的に除外した時点で外れる)。
    pub fn segments(&self) -> &[SegmentInfo] {
        &self.sealed
    }

    /// 起動した実時刻の上で期限切れに見えるパーティションの概要を返す。
    ///
    /// パーティションの終了時刻は、テーブルの spec の時間 transform から決まる。spec は
    /// テーブルを登録したときに分かるため、この概要は登録したテーブルの分だけを数える。
    /// 物理的なドロップは行わず、残している対象の概要だけを知らせる。
    pub fn startup_expiry_candidates(&self) -> StartupExpiryCandidates {
        self.startup_expiry_candidates
    }

    /// 完了していない書き込みの合計バイト数を返す。
    ///
    /// まだ [`Engine::poll_action`] で取り出されていない書き込みも含む。
    pub fn pending_io_bytes(&self) -> u64 {
        self.pending_io_bytes
    }

    /// テーブルの作成や行の追加を受け付けられる状態であることを確認する。
    fn ensure_ready(&self) -> Result<(), Error> {
        match self.state {
            State::Ready => Ok(()),
            State::Recovering | State::Failed => Err(Error::NotReady),
        }
    }

    /// テーブルの field ID が確定したスキーマを返す。
    ///
    /// [`ResolvedSchema::fields`] にはユーザーカラムだけが入力順に並ぶ。
    /// [`ResolvedSchema::partition_column_id`] はパーティション用カラムの ID であり、
    /// カラムの追加後は最大 ID とは限らない。復旧時にはどちらの ID も引き継ぐ。
    ///
    /// 存在しないテーブルを指定した場合は [`Error::UnknownTable`] を返す。
    pub fn table_schema(&self, table: TableId) -> Result<&ResolvedSchema, Error> {
        let index = self
            .table_index(table)
            .ok_or(Error::UnknownTable { table })?;
        Ok(&self.tables[index].schema)
    }

    /// テーブルの partition spec の履歴と、現在の spec ID を返す。
    ///
    /// カタログを更新する側が、エンジンへ spec を変更させる前に、記録している履歴と
    /// エンジンの履歴が食い違っていないか確かめるために使う。食い違ったまま変更すると、
    /// 誰も公開しない spec がエンジンに残る。
    ///
    /// 存在しないテーブルを指定した場合は [`Error::UnknownTable`] を返す。
    pub fn partition_specs(&self, table: TableId) -> Result<&PartitionSpecs, Error> {
        self.ensure_ready()?;
        let index = self
            .table_index(table)
            .ok_or(Error::UnknownTable { table })?;
        Ok(&self.tables[index].partitions)
    }

    /// テーブルの ID を一覧の添字にする。存在しないテーブルの場合は `None` を返す。
    fn table_index(&self, table: TableId) -> Option<usize> {
        let index = usize::try_from(table.get()).ok()?;
        (index < self.tables.len()).then_some(index)
    }

    /// 進行中のセグメントが属するテーブルを返す。
    fn table_of(&self, key: &SegmentKey) -> &Table {
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        &self.tables[index]
    }

    /// 進行中のセグメントの、書き込み中のファイルのパスを返す。
    fn incomplete_path(&self, key: &SegmentKey) -> String {
        partition_path::incomplete_segment_path(
            &self.table_of(key).name,
            &key.partition,
            key.sequence,
        )
    }

    /// 新しい I/O 操作を登録し、その ID を返す。
    fn new_operation(&mut self, kind: OperationKind, bytes: usize) -> OperationId {
        let id = self.next_operation;
        self.next_operation += 1;
        self.operations.insert(id, Operation { kind, bytes });
        OperationId::new(id)
    }

    /// 単調時計を進め、その経過をロジカルウォールへ加える。
    ///
    /// 呼び出し側は、`monotonic_ms` が最後に受け付けた値以上であることを確かめていること。
    fn record_monotonic(&mut self, monotonic_ms: u64) {
        debug_assert!(
            monotonic_ms >= self.monotonic_ms,
            "never happens: callers check that monotonic time does not go backwards"
        );
        let elapsed_ms = monotonic_ms.saturating_sub(self.monotonic_ms);
        self.monotonic_ms = monotonic_ms;
        self.logical_wall_ms = self.logical_wall_ms.saturating_add(elapsed_ms);
    }

    /// ロジカルウォールが進んだ先の、時間 transform のウィンドウへ切り替える。
    ///
    /// 時間 transform のウィンドウはテーブルごとに違うため、現在の spec とロジカルウォールから
    /// テーブルごとに計算する。値を変える前に、前のウィンドウの時間コンポーネントを持つ
    /// セグメントを確定へ進める。複数フィールドの spec でも、時間 transform のコンポーネントを
    /// 持つセグメントを対象にする。値 transform だけの spec のテーブルは時間で切り替えない。
    /// 次に開くセグメントの連番は、パーティションとテーブルごとに記録してある。
    ///
    /// ウィンドウが変わっていなければ何もしない。
    fn roll_time_partitions(&mut self) {
        for index in 0..self.tables.len() {
            let Some(transform) = self.tables[index].partitions.current().time_transform() else {
                continue;
            };
            let Some(next) = time_window_start(transform, self.logical_wall_ms) else {
                continue;
            };
            if self.tables[index]
                .active_time_start_ms
                .is_some_and(|active| next <= active)
            {
                continue;
            }
            // ローテーションの対象は、現在の spec のセグメントだけである。古い spec の
            // セグメントは spec の変更時に確定しているため、ここには残っていない
            let spec_id = self.tables[index].partitions.current_spec_id();
            // 借りたままにすると、確定へ進める間にテーブルの状態を変えられない
            let sealed: Vec<SegmentKey> = self.tables[index]
                .open
                .iter()
                .filter(|(partition, _)| {
                    partition.spec_id() == spec_id
                        && partition
                            .time_start_ms()
                            .is_some_and(|start_ms| start_ms < next)
                })
                .map(|(_, key)| key.clone())
                .collect();
            for key in sealed {
                self.seal_segment(key);
            }
            self.tables[index].active_time_start_ms = Some(next);
        }
    }

    /// 開いているセグメントのバッファをローグループとして書き出すよう依頼する。
    ///
    /// 書き出した結果、セグメントが最大サイズに達した場合は確定へ進める。
    ///
    /// `key` は、行の追加を受け付けており、バッファに行があるセグメントのものでなければ
    /// ならない。
    fn flush_row_group(&mut self, key: &SegmentKey) {
        let segment_max_bytes = self.config.segment_max_bytes;
        let segment = self
            .segments
            .get_mut(key)
            .expect("never fails: a table's open segment is always tracked");
        let Phase::Open { encoder, .. } = &mut segment.phase else {
            unreachable!("never happens: a table's open segment is always in the open phase");
        };
        encoder
            .flush_row_group()
            .expect("never fails: the encoder of an open segment is not finished");
        let offset = encoder.bytes_drained();
        let bytes = encoder.drain();
        let full = encoder.bytes_written() >= segment_max_bytes;
        self.request_write(key, offset, bytes);
        if full {
            self.seal_segment(key.clone());
        }
    }

    /// 開いているセグメントを確定へ進める。
    ///
    /// 残りの行と Footer の書き込みを依頼し、以降は行の追加を受け付けない。
    ///
    /// `key` は、行の追加を受け付けているセグメントのものでなければならない。
    fn seal_segment(&mut self, key: SegmentKey) {
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        // 同じパーティションで新しいセグメントを開き直している場合に、そのセグメントを
        // 閉じてしまわないよう、開いているセグメントのキー全体を比べる
        if self.tables[index].open.get(&key.partition) == Some(&key) {
            self.tables[index].open.remove(&key.partition);
        }

        let segment = self
            .segments
            .get_mut(&key)
            .expect("never fails: a table's open segment is always tracked");
        let Phase::Open { mut encoder, .. } =
            core::mem::replace(&mut segment.phase, Phase::Writing)
        else {
            unreachable!("never happens: a table's open segment is always in the open phase");
        };

        if encoder.finish().is_err() {
            // Footer を生成できなければ完全なファイルにならないため、セグメントごと破棄する
            self.fail_segment(key);
            return;
        }
        segment.bytes = encoder.bytes_written();
        let offset = encoder.bytes_drained();
        let bytes = encoder.drain();
        self.request_write(&key, offset, bytes);
    }

    /// セグメントのファイルへの書き込みを依頼する。
    ///
    /// そのセグメントで最初の書き込みの場合は、先にファイルの作成を依頼する。
    ///
    /// `key` は進行中のセグメントのものでなければならず、`bytes` は空であってはならない。
    fn request_write(&mut self, key: &SegmentKey, offset: u64, bytes: Vec<u8>) {
        debug_assert!(
            !bytes.is_empty(),
            "never happens: a row group and a footer are never empty"
        );
        let path = self.incomplete_path(key);
        let segment = self
            .segments
            .get_mut(key)
            .expect("never fails: writes are requested only for tracked segments");
        let create = !segment.created;
        segment.created = true;
        segment.pending_writes += if create { 2 } else { 1 };

        if create {
            let operation = self.new_operation(OperationKind::Segment(key.clone()), 0);
            self.actions.push_back(Action::Create {
                operation,
                path: path.clone(),
            });
        }
        let operation = self.new_operation(OperationKind::Segment(key.clone()), bytes.len());
        self.pending_io_bytes += bytes.len() as u64;
        self.actions.push_back(Action::Write {
            operation,
            path,
            offset,
            bytes,
        });
    }

    /// 単調時計の進みを処理する。
    ///
    /// ロジカルウォールを進めてパーティションを切り替え、経過時間によるローグループの
    /// 書き出し、セグメントのローテーション、期限切れパーティションのドロップ、
    /// 自動コンパクションを行う。単調時計が後退していればエラーを返し、状態は変化しない。
    fn handle_tick(&mut self, now_ms: u64) -> Result<(), Error> {
        if now_ms < self.monotonic_ms {
            return Err(Error::MonotonicTimeWentBackwards {
                last_ms: self.monotonic_ms,
                now_ms,
            });
        }
        self.record_monotonic(now_ms);
        self.roll_time_partitions();
        self.handle_tick_intervals();
        self.expire_partitions();
        self.start_expired_deletion();
        self.start_automatic_compaction();
        Ok(())
    }

    /// 経過時間によるローグループの書き出しと、セグメントのローテーションを行う。
    ///
    /// どちらも開いているすべてのセグメントに対して行う。パーティションの切り替えは、
    /// 時間 transform のウィンドウが変わったときに [`Engine::roll_time_partitions`] が行う
    /// ため、ここではパーティションを見ない。
    fn handle_tick_intervals(&mut self) {
        let now_ms = self.monotonic_ms;
        // 開いているセグメントを先に集める。ローテーションや書き出しでテーブルの状態が
        // 変わるため、借りたままにはしない
        let open: Vec<SegmentKey> = self
            .tables
            .iter()
            .flat_map(|table| table.open.values().cloned())
            .collect();

        for key in open {
            let segment = self
                .segments
                .get(&key)
                .expect("never fails: a table's open segment is always tracked");
            let Phase::Open {
                encoder,
                row_group_started_at_ms,
            } = &segment.phase
            else {
                unreachable!("never happens: a table's open segment is always in the open phase");
            };
            let segment_age_ms = now_ms.saturating_sub(segment.opened_at_ms);
            let row_group_age_ms = now_ms.saturating_sub(*row_group_started_at_ms);

            if segment_age_ms >= self.config.segment_interval_ms {
                self.seal_segment(key);
            } else if encoder.buffered_rows() > 0
                && row_group_age_ms >= self.config.row_group_interval_ms
            {
                self.flush_row_group(&key);
            }
        }
    }

    /// 期限切れのパーティションを一覧から外し、削除待ちの末尾に積む。
    ///
    /// 期限切れの条件は、パーティションの終わりから保持期間以上ロジカルウォールが
    /// 進んでいることに加え、このエンジンが起動してから保持期間と同じだけ単調時計が
    /// 進んでいることである。後者の条件により、実時刻が大きく進んだ状態で再起動しても、
    /// すぐには復旧したデータを失わない。稼働中に追記したデータは、前者の条件を満たすまでに
    /// 後者の条件も満たすため、余分な猶予にはならない。
    fn expire_partitions(&mut self) {
        // 保持期間が設定されていなければ、確定済みのセグメントを走査する必要がない。
        // また、起動してからの単調時計の経過が最も短い保持期間にも届いていなければ、
        // どのパーティションも期限切れにならない
        let Some(min_max_age_ms) = self.config.retention.min_max_age_ms() else {
            return;
        };
        let elapsed_ms = self
            .monotonic_ms
            .saturating_sub(self.config.initial_monotonic_ms);
        if elapsed_ms < min_max_age_ms {
            return;
        }

        let logical_wall_ms = self.logical_wall_ms;
        // 進行中のセグメントがあるパーティションは、そのセグメントが終わるまで削除しない。
        // `.tmp` を消すと、公開の途中の同期が失敗するためである
        let busy = self.busy_partitions();
        // 期限切れは spec ID を含むパーティションのキーでまとめる。spec を変えたテーブルでも、
        // 削除するディレクトリが一意になる
        let mut expired: BTreeMap<(PartitionKey, String), PendingDrop> = BTreeMap::new();
        self.sealed.retain(|segment| {
            let Some(max_age_ms) = self.config.retention.max_age_ms_for(&segment.table) else {
                return true;
            };
            if elapsed_ms < max_age_ms {
                return true;
            }
            let cutoff = logical_wall_ms.saturating_sub(max_age_ms);
            // 時間 transform のコンポーネントを持つパーティションだけを期限切れにする。値
            // transform だけのパーティションは受け付けた時刻を持たないため、ストアの設定で
            // 保持期間が指定されていても対象外になる
            let Some(partition_start_ms) = segment.partition.time_start_ms() else {
                return true;
            };
            // 期限は spec の時間 transform から決まる。テーブルを登録していない (spec が
            // 分からない) 場合は、期限を決められないため残す
            let Some(table) = self.tables.iter().find(|table| table.name == segment.table) else {
                return true;
            };
            let Some(spec) = table.partitions.get(segment.partition.spec_id()) else {
                return true;
            };
            let Some(transform) = spec.time_transform() else {
                return true;
            };
            let Some(partition_end_ms) = transform.time_window_end(partition_start_ms) else {
                return true;
            };
            // 現在の spec のアクティブなウィンドウは、追記先であるため削除しない。古い spec の
            // パーティションは、同じ開始時刻でも別のディレクトリである
            let is_active = table.partitions.current_spec_id() == segment.partition.spec_id()
                && table.active_time_start_ms == Some(partition_start_ms);
            if !is_active
                && partition_end_ms <= cutoff
                && !busy.contains(&(segment.partition.clone(), segment.table.clone()))
            {
                let entry = expired
                    .entry((segment.partition.clone(), segment.table.clone()))
                    .or_insert_with(|| PendingDrop {
                        table: segment.table.clone(),
                        partition: segment.partition.clone(),
                        partition_end_ms,
                        segments: 0,
                        bytes: 0,
                        attempts: 0,
                        skip_ticks: 0,
                    });
                entry.segments += 1;
                entry.bytes = entry.bytes.saturating_add(segment.num_bytes);
                // ドロップ後に、コンパクションの対象から外した記録を残さない
                self.compaction_skips.remove(&segment.path);
                self.compaction_pair_skips
                    .retain(|(left, right): &(String, String)| {
                        left != &segment.path && right != &segment.path
                    });
                false
            } else {
                true
            }
        });
        // 期限切れになったパーティションを入力に持つコンパクションは、ここで中止する。
        // 中止しないと、削除したパーティションのディレクトリに出力を書き戻してしまう
        let compaction_expired = self.compaction.as_ref().is_some_and(|compaction| {
            compaction
                .inputs()
                .iter()
                .any(|input| expired.contains_key(&(input.partition.clone(), input.table.clone())))
        });
        if compaction_expired {
            self.expire_compaction();
        }
        // 削除待ちの末尾に積む。失敗したものも同じように末尾へ戻すため、特定のパーティションが
        // 後続を追い越し続けることはない。連番の記録は、パーティションをドロップしたら
        // 参照しないため取り除く
        for ((partition, table), drop) in expired {
            // 連番の記録は、パーティションをドロップしたら参照しないため取り除く
            if let Some(sequences) = self.next_sequences.get_mut(&table) {
                sequences.remove(&partition);
            }
            self.pending_drops.push_back(drop);
        }
    }

    /// 削除待ちの先頭のパーティションの、ディレクトリ削除を依頼する。
    ///
    /// 同時に依頼するのは 1 件だけである。完了を待たずに次のティックが届いても、依頼が
    /// 積み上がり続けないようにするためである。失敗したパーティションは、結果を通知した
    /// ときに待ち行列の末尾へ戻す。
    /// 削除待ちに積んだ時点で追記先は別のパーティションに移り、一覧にもないため、
    /// 同じディレクトリへの追記やコンパクションは始まらない。
    fn start_expired_deletion(&mut self) {
        if self.in_flight_drop.is_some() {
            return;
        }
        // 失敗したパーティションは、指定した数のティックを飛ばしてから再試行する
        for drop in &mut self.pending_drops {
            drop.skip_ticks = drop.skip_ticks.saturating_sub(1);
        }
        let Some(index) = self
            .pending_drops
            .iter()
            .position(|drop| drop.skip_ticks == 0)
        else {
            return;
        };
        let Some(drop) = self.pending_drops.remove(index) else {
            return;
        };
        let path = partition_path::partition_directory(&drop.table, &drop.partition);
        let operation = self.new_operation(OperationKind::DeleteDirectory, 0);
        self.in_flight_drop = Some((operation.get(), drop));
        self.actions
            .push_back(Action::DeleteDirectory { operation, path });
    }

    /// 進行中のセグメントがあるパーティションの (パーティションキー, テーブル名) を返す。
    ///
    /// 進行中のセグメントがあるパーティションを削除すると、その `.tmp` を消してしまい、
    /// 公開の途中で同期に失敗する。削除は、進行中のセグメントがなくなるまで待つ。
    fn busy_partitions(&self) -> BTreeSet<(PartitionKey, String)> {
        self.segments
            .keys()
            .filter_map(|key| {
                // 時間 transform のコンポーネントを持つパーティションだけが期限切れの対象に
                // なる。値 transform だけのパーティションは数えない
                key.partition.time_start_ms()?;
                Some((key.partition.clone(), self.table_of(key).name.clone()))
            })
            .collect()
    }

    /// 指定したパーティションのディレクトリ削除が、待ち行列にあるか依頼中であるかを返す。
    ///
    /// 削除が終わる前に同じディレクトリへ追記すると、追記したファイルごと削除され得る。
    fn is_being_dropped(&self, table: &str, partition: &PartitionKey) -> bool {
        let matches = |drop: &PendingDrop| drop.table == table && drop.partition == *partition;
        self.pending_drops.iter().any(matches)
            || self
                .in_flight_drop
                .as_ref()
                .is_some_and(|(_, drop)| matches(drop))
    }

    /// ファイルの列挙以外の I/O 操作の結果を処理する。
    fn handle_io_result(&mut self, operation: OperationId, succeeded: bool) -> Result<(), Error> {
        let Some(entry) = self.operations.get(&operation.get()).cloned() else {
            return Err(Error::UnknownOperation { operation });
        };
        match entry.kind {
            OperationKind::List => {
                if succeeded {
                    // 列挙の成功は結果を伴う Event::Listed で通知しなければならない
                    return Err(Error::UnexpectedEvent { operation });
                }
                self.operations.remove(&operation.get());
                self.fail_recovery(RecoveryFailure::ListFailed);
            }
            OperationKind::Cleanup => {
                // 削除できなくても、次に起動したときに削除し直すため、結果は問わない
                self.operations.remove(&operation.get());
            }
            OperationKind::DeleteDirectory => {
                self.operations.remove(&operation.get());
                let Some((in_flight, mut drop)) = self.in_flight_drop.take() else {
                    return Ok(());
                };
                debug_assert_eq!(
                    in_flight,
                    operation.get(),
                    "never happens: only one directory deletion is in flight"
                );
                // 通知には、パーティションのウィンドウの開始時刻と終了時刻を載せる。期限切れの
                // 対象になるのは、時間 transform のコンポーネントを持つパーティションだけである
                let partition_start_ms = drop.partition.time_start_ms().unwrap_or_default();
                let partition_end_ms = drop.partition_end_ms;
                if succeeded {
                    self.notifications
                        .push_back(Notification::PartitionDropped {
                            table: drop.table,
                            partition_start_ms,
                            partition_end_ms,
                            segments: drop.segments,
                            bytes: drop.bytes,
                        });
                } else {
                    // 削除に失敗したパーティションは、間隔を空けて待ち行列の末尾へ戻す。失敗も通知する
                    self.notifications
                        .push_back(Notification::PartitionDropFailed {
                            table: drop.table.clone(),
                            partition_start_ms,
                            partition_end_ms,
                            segments: drop.segments,
                            bytes: drop.bytes,
                        });
                    drop.attempts = drop.attempts.saturating_add(1);
                    // 失敗が続くほど、再試行の間隔を倍にする (最大 64 ティック)
                    drop.skip_ticks = 1u32 << drop.attempts.saturating_sub(1).min(6);
                    self.pending_drops.push_back(drop);
                }
            }
            OperationKind::CompactionRead(generation) => {
                if succeeded {
                    // 読み込みの成功は結果を伴う Event::ReadCompleted で通知しなければならない
                    return Err(Error::UnexpectedEvent { operation });
                }
                self.operations.remove(&operation.get());
                if self.is_current_compaction(generation) {
                    self.abort_compaction(None);
                }
            }
            OperationKind::CompactionWrite(generation) => {
                self.operations.remove(&operation.get());
                self.pending_io_bytes -= entry.bytes as u64;
                // 中止したコンパクションが依頼していた操作の、遅れて届いた結果は無視する
                if self.is_current_compaction(generation) {
                    if succeeded {
                        self.advance_compaction();
                    } else {
                        self.abort_compaction(None);
                    }
                }
            }
            OperationKind::Segment(key) => {
                self.operations.remove(&operation.get());
                self.pending_io_bytes -= entry.bytes as u64;
                if succeeded {
                    self.advance_segment(key);
                } else {
                    self.fail_segment(key);
                }
            }
        }
        Ok(())
    }

    /// セグメントに対する I/O 操作が 1 つ成功したことを受けて、段階を進める。
    fn advance_segment(&mut self, key: SegmentKey) {
        let Some(segment) = self.segments.get_mut(&key) else {
            // 破棄済みのセグメントに対して依頼していた操作の、遅れて届いた結果
            return;
        };
        match segment.phase {
            Phase::Open { .. } => {
                segment.pending_writes -= 1;
            }
            Phase::Writing => {
                segment.pending_writes -= 1;
                if segment.pending_writes == 0 {
                    // Footer まで書き込めたことを確認できたので、同期へ進む
                    segment.phase = Phase::Syncing;
                    let path = self.incomplete_path(&key);
                    let operation = self.new_operation(OperationKind::Segment(key.clone()), 0);
                    self.actions.push_back(Action::Sync { operation, path });
                }
            }
            Phase::Syncing => {
                // 同期できたことを確認できたので、確定済みの名前へ変えて公開する
                segment.phase = Phase::Renaming;
                let table = self.table_of(&key);
                let from = self.incomplete_path(&key);
                let to = partition_path::segment_path(&table.name, &key.partition, key.sequence);
                let operation = self.new_operation(OperationKind::Segment(key.clone()), 0);
                self.actions.push_back(Action::Rename {
                    operation,
                    from,
                    to,
                });
            }
            Phase::Renaming => {
                self.finish_segment(key);
            }
        }
    }

    /// 公開まで終えたセグメントを確定済みとして記録し、待っているコミットを進める。
    ///
    /// `key` は進行中のセグメントのものでなければならない。
    fn finish_segment(&mut self, key: SegmentKey) {
        let segment = self
            .segments
            .remove(&key)
            .expect("never fails: only a tracked segment finishes its publication");
        let table = self.table_of(&key);
        let info = SegmentInfo {
            path: partition_path::segment_path(&table.name, &key.partition, key.sequence),
            table: table.name.clone(),
            partition: key.partition.clone(),
            sequence: key.sequence,
            last_sequence: key.sequence,
            num_bytes: segment.bytes,
            num_rows: Some(segment.rows),
        };
        self.revisit_compaction_partition(info.partition.clone());
        self.sealed.push(info.clone());
        self.notifications
            .push_back(Notification::SegmentSealed { segment: info });

        // このセグメントを待っていたコミットのうち、待つものがなくなったものを完了させる
        let mut completed = Vec::new();
        self.commits.retain_mut(|commit| {
            commit.waiting.remove(&key);
            if commit.waiting.is_empty() {
                completed.push(commit.id);
                false
            } else {
                true
            }
        });
        for commit in completed {
            self.notifications
                .push_back(Notification::CommitCompleted { commit });
        }
    }

    /// 進行中のセグメントを破棄する。
    ///
    /// 書き込み位置が不明になった可能性があるため再試行はせず、追加済みの行を諦める。
    /// 作成済みのファイルの削除を依頼し、このセグメントを待っていたコミットを失敗させる。
    fn fail_segment(&mut self, key: SegmentKey) {
        let path = self.incomplete_path(&key);
        let Some(segment) = self.segments.remove(&key) else {
            // 同じセグメントに対する別の操作の失敗で、既に破棄済みである
            return;
        };
        let index = self
            .table_index(key.table)
            .expect("never fails: a segment always belongs to an existing table");
        // 開いているセグメントを閉じる。同じパーティションの別のセグメントを閉じて
        // しまわないよう、キー全体を比べる
        if self.tables[index].open.get(&key.partition) == Some(&key) {
            self.tables[index].open.remove(&key.partition);
        }

        if segment.created {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete {
                operation,
                path: path.clone(),
            });
        }
        self.notifications.push_back(Notification::SegmentFailed {
            table: key.table,
            path,
            lost_rows: segment.rows,
        });

        let mut failed = Vec::new();
        self.commits.retain(|commit| {
            if commit.waiting.contains(&key) {
                failed.push(commit.id);
                false
            } else {
                true
            }
        });
        if failed.is_empty() {
            // どのコミットにも報告できていないため、次のコミットの失敗として報告する
            self.failed_since_commit = true;
        }
        for commit in failed {
            self.notifications
                .push_back(Notification::CommitFailed { commit });
        }
    }

    /// 起動時のファイル列挙の結果を処理する。
    ///
    /// 不完全なセグメントと、置き換え済みのセグメントの削除を依頼し、確定済みのセグメントを
    /// 一覧に加える。
    fn handle_listed(
        &mut self,
        operation: OperationId,
        entries: Vec<FileEntry>,
    ) -> Result<(), Error> {
        let Some(entry) = self.operations.get(&operation.get()).cloned() else {
            return Err(Error::UnknownOperation { operation });
        };
        if entry.kind != OperationKind::List {
            return Err(Error::UnexpectedEvent { operation });
        }
        self.operations.remove(&operation.get());

        self.recover_segments(entries)
    }

    /// 起動時の復旧。
    ///
    /// 確定済みのセグメントはすべて一覧に残す。起動した実時刻の上で期限切れに見える
    /// パーティションも、ここでは物理的にドロップしない。対象の数だけを
    /// [`Notification::Ready`] で知らせ、実際のドロップは、そのエンジンが保持期間と
    /// 同じだけ単調時計を進めた後の [`Event::Tick`] で行う。
    fn recover_segments(&mut self, entries: Vec<FileEntry>) -> Result<(), Error> {
        let mut complete_segments = Vec::new();
        let mut incomplete_paths = Vec::new();
        // 単一の入力を書き直した出力が記録する、置き換え元のパスと出力のパス
        let mut replaced_mappings: Vec<(String, String)> = Vec::new();
        let mut next_sequences: BTreeMap<String, BTreeMap<PartitionKey, Option<u64>>> =
            BTreeMap::new();

        // すべてのパスを調べ終えるまでは、一覧に公開したりストレージの操作を依頼したりしない
        for entry in entries {
            let Some(parsed) = partition_path::parse_segment_path(&entry.path) else {
                if partition_path::is_legacy_path(&entry.path) {
                    self.fail_recovery(RecoveryFailure::LegacyLayout { path: entry.path });
                    return Ok(());
                }
                continue;
            };
            let partition = parsed.partition;
            let sequence = parsed.sequence;
            let last_sequence = parsed.last_sequence;
            let incomplete = parsed.incomplete;

            // パスからは spec ID とパーティションの開始時刻だけが読み取れる。時間
            // transform のウィンドウに整列しているかは、テーブルの spec が分かる
            // `create_table_with_partitions` で検証する

            let table = parsed.table.to_string();
            // 連番は、パーティションとテーブルごとに管理する。明示したパーティションへも
            // 追記できるため、いまのアクティブパーティションより前のパーティションの
            // 連番も覚えておく。書きかけで削除するセグメントの連番も使用済みとして扱い、
            // 公開済みのファイルを上書きしないようにする
            let next = next_sequences
                .entry(table.clone())
                .or_default()
                .entry(partition.clone())
                .or_insert(Some(0));
            *next = match (*next, last_sequence.checked_add(1)) {
                (Some(current), Some(candidate)) => Some(current.max(candidate)),
                _ => None,
            };
            if incomplete {
                incomplete_paths.push(entry.path);
            } else {
                for (replaced_first, replaced_last) in parsed.replaced {
                    let input_path = if replaced_first == replaced_last {
                        partition_path::segment_path(&table, &partition, replaced_first)
                    } else {
                        partition_path::compacted_segment_path(
                            &table,
                            &partition,
                            replaced_first,
                            replaced_last,
                        )
                    };
                    replaced_mappings.push((input_path, entry.path.clone()));
                }
                complete_segments.push(SegmentInfo {
                    path: entry.path,
                    table,
                    partition,
                    sequence,
                    last_sequence,
                    num_bytes: entry.size,
                    num_rows: None,
                });
            }
        }

        let deleted_incomplete_segments = incomplete_paths.len();
        for path in incomplete_paths {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete { operation, path });
        }
        self.next_sequences = next_sequences;
        self.sealed = complete_segments;
        // 置き換え済みのセグメントを残す場合でも、列挙の結果に同じパスが 2 回現れた場合は
        // 1 つだけを残す
        let mut deleted_superseded_segments = if self.recovery_keeps_superseded_segments {
            self.dedupe_sealed_segments();
            0
        } else {
            self.delete_superseded_segments()
        };
        self.sealed
            .sort_by(|left, right| left.path.cmp(&right.path));
        // 単一の入力を書き直した出力は、出力の連番が入力の範囲の外にあるため、
        // 連番の範囲だけでは置き換え済みの入力を判定できない。ファイル名に記録した
        // 置き換え元の範囲から対応を復元する
        let mut sealed_paths: BTreeSet<String> = self
            .sealed
            .iter()
            .map(|segment| segment.path.clone())
            .collect();
        for (input_path, output_path) in replaced_mappings {
            if !sealed_paths.contains(&output_path) || !sealed_paths.contains(&input_path) {
                continue;
            }
            if self.recovery_keeps_superseded_segments {
                self.replaced_inputs.insert(input_path, output_path);
            } else {
                self.sealed.retain(|segment| segment.path != input_path);
                sealed_paths.remove(&input_path);
                deleted_superseded_segments += 1;
                let operation = self.new_operation(OperationKind::Cleanup, 0);
                self.actions.push_back(Action::Delete {
                    operation,
                    path: input_path,
                });
            }
        }

        // 期限切れに見える復旧データは、確定済みの一覧から外さずに集計だけする。パーティション
        // の終了時刻はテーブルの spec の時間 transform から決まるため、集計はテーブルを登録した
        // とき (`create_table_with_partitions`) に行う

        self.state = State::Ready;
        self.notifications.push_back(Notification::Ready {
            deleted_incomplete_segments,
            deleted_superseded_segments,
        });
        Ok(())
    }

    /// 復旧に失敗した状態にする。
    fn fail_recovery(&mut self, reason: RecoveryFailure) {
        self.state = State::Failed;
        self.notifications
            .push_back(Notification::RecoveryFailed { reason });
    }
}

impl Engine {
    /// 確定済みのセグメントの一覧から、置き換え済みのセグメントを取り除き、その削除を依頼する。
    /// 取り除いた数を返す。
    ///
    /// 同じテーブルの同じパーティションに、連番の範囲がより広いセグメントがあれば、その範囲に
    /// 含まれるセグメントは置き換え済みである。範囲がまったく同じセグメントは、どちらも
    /// 置き換え済みとはみなさない。列挙の結果に同じファイルが 2 回現れた場合に、そのファイルを
    /// 削除してしまわないためである。まとめたセグメントは、元のセグメントの行を
    /// すべて書き終えて同期した後に公開されるため、元のセグメントを削除しても行は失われない。
    ///
    /// 範囲の一部だけが重なるセグメントは、このエンジンは作らない。見つけた場合は、どちらも
    /// 置き換え済みとはみなさずに残す。
    fn delete_superseded_segments(&mut self) -> usize {
        // テーブルとパーティションごとに、範囲の始まりの昇順、同じ始まりなら範囲の広い順に並べる。
        // こう並べると、あるセグメントを含むセグメントは、必ずそれより前に現れる
        self.sealed.sort_by(|left, right| {
            (&left.table, &left.partition, left.sequence)
                .cmp(&(&right.table, &right.partition, right.sequence))
                .then(right.last_sequence.cmp(&left.last_sequence))
        });

        let mut kept: Vec<SegmentInfo> = Vec::new();
        let mut superseded = Vec::new();
        // 同じテーブルの同じパーティションで、これまでに残したセグメントのうち、
        // 範囲の最後の連番が最大のものの範囲 (最初の連番と最後の連番)
        let mut cover: Option<(u64, u64)> = None;
        for segment in core::mem::take(&mut self.sealed) {
            let same_partition = kept.last().is_some_and(|previous| {
                previous.table == segment.table && previous.partition == segment.partition
            });
            if !same_partition {
                cover = None;
            }
            let range = (segment.sequence, segment.last_sequence);
            match cover {
                // 始まりは前のセグメント以降であるため、終わりが範囲に収まれば全体が含まれる。
                // 範囲がまったく同じ場合は、置き換え済みとはみなさない
                Some(cover) if range.1 <= cover.1 && range != cover => superseded.push(segment),
                _ => {
                    if cover.is_none_or(|cover| range.1 > cover.1) {
                        cover = Some(range);
                    }
                    kept.push(segment);
                }
            }
        }
        self.sealed = kept;

        let count = superseded.len();
        for segment in superseded {
            let operation = self.new_operation(OperationKind::Cleanup, 0);
            self.actions.push_back(Action::Delete {
                operation,
                path: segment.path,
            });
        }
        count
    }

    /// 同じパスのセグメントが複数ある場合に、最初の 1 つだけを残す
    fn dedupe_sealed_segments(&mut self) {
        let mut seen = BTreeSet::new();
        self.sealed
            .retain(|segment| seen.insert(segment.path.clone()));
    }
}

/// 予約するカラム名かどうかを返す。
///
/// `partition_ms` と `partition_start_ms` は、以前の Hive 形式のパスを DuckDB の
/// `hive_partitioning` で読むときにカラムとして現れる。古いストアのファイルを読んでも
/// ユーザーのカラムと衝突しないよう、引き続き予約する。
fn is_reserved_column_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("partition_ms")
        || name.eq_ignore_ascii_case("partition_start_ms")
        || crate::iceberg::schema::is_reserved_column_name(name)
}

/// 予約カラム名を含むスキーマを拒否する
fn ensure_no_reserved_columns(schema: &Schema) -> Result<(), Error> {
    match schema
        .fields()
        .iter()
        .find(|field| is_reserved_column_name(field.name()))
    {
        None => Ok(()),
        Some(field) => Err(Error::ReservedColumnName {
            name: field.name().to_string(),
        }),
    }
}

impl core::fmt::Debug for Engine {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // バッファリングしているデータ本体は巨大になりうるため、要約だけを出力する
        f.debug_struct("Engine")
            .field("state", &self.state)
            .field("monotonic_ms", &self.monotonic_ms)
            .field("logical_wall_ms", &self.logical_wall_ms)
            .field("tables", &self.tables.len())
            .field("active_segments", &self.segments.len())
            .field("pending_operations", &self.operations.len())
            .field("pending_io_bytes", &self.pending_io_bytes)
            .field("sealed_segments", &self.sealed.len())
            .field("compacting", &self.compaction.is_some())
            .field("pending_drops", &self.pending_drops.len())
            .finish_non_exhaustive()
    }
}
