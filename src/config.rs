//! エンジンの動作設定を定義する。

use alloc::collections::BTreeMap;
use alloc::string::String;

use crate::parquet::encoder::EncoderOptions;

/// 保持期間の設定。
///
/// ストア全体の保持期間と、テーブルごとの保持期間を持つ。テーブルごとの設定は、
/// ストア全体の設定より優先する。個々の保持期間は、パーティションの幅以上でなければ
/// ならない。ストア全体の設定がある場合は、テーブルごとの設定はそれを超えてはならない。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Retention {
    /// ストア全体の保持期間 (ミリ秒)。`None` の場合はストア全体としては削除しない。
    pub max_age_ms: Option<u64>,
    /// テーブルごとの保持期間 (ミリ秒)。テーブル名から期間への対応である。
    ///
    /// ここにないテーブルにはストア全体の設定を使う。ストア全体の設定が `None` の場合は、
    /// ここにあるテーブルだけを削除する。
    pub table_max_age_ms: BTreeMap<String, u64>,
}

impl Retention {
    /// 指定したテーブルに適用する保持期間を返す。
    ///
    /// テーブルごとの設定があればそれを、なければストア全体の設定を返す。
    /// どちらもない場合 (ドロップしない場合) は `None` を返す。
    pub(crate) fn max_age_ms_for(&self, table: &str) -> Option<u64> {
        self.table_max_age_ms
            .get(table)
            .copied()
            .or(self.max_age_ms)
    }

    /// 設定されている保持期間のうち、最も短いものを返す。設定が空の場合は `None` を返す。
    ///
    /// 起動してからの単調時計の経過がこの値より短ければ、どのパーティションも期限切れには
    /// ならない。確定済みのセグメントを走査する前に、この値で判定するために使う。
    pub(crate) fn min_max_age_ms(&self) -> Option<u64> {
        self.max_age_ms
            .into_iter()
            .chain(self.table_max_age_ms.values().copied())
            .min()
    }
}

/// エンジンの動作設定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// ローグループを出力する目安のサイズ (バイト)。
    ///
    /// バッファリングしているデータの概算サイズがこの値以上になるとローグループを出力する。
    ///
    /// 既定値は 256 KiB。
    pub row_group_target_bytes: usize,
    /// ローグループを出力する間隔 (ミリ秒)。
    ///
    /// バッファリングを始めてからこの時間が経過すると、サイズが目安に達していなくても
    /// ローグループを出力する。経過時間は [`crate::event::Event::Tick`] で判断する。
    ///
    /// 既定値は 5 秒。
    pub row_group_interval_ms: u64,
    /// セグメントの最大サイズ (バイト)。
    ///
    /// 出力済みのバイト数がこの値以上になると、セグメントを確定して次のセグメントへ移る。
    ///
    /// 既定値は 32 MiB。
    pub segment_max_bytes: u64,
    /// セグメントをローテーションする間隔 (ミリ秒)。
    ///
    /// セグメントを開いてからこの時間が経過すると、セグメントを確定して次のセグメントへ移る。
    /// 経過時間は [`crate::event::Event::Tick`] で判断する。
    ///
    /// 確定していないセグメントの行は、異常終了で失われる。間隔を短くすると失われる行は
    /// 減るが、小さなセグメントが増える。増えたセグメントは、コンパクションでまとめる。
    ///
    /// 既定値は 5 秒。
    pub segment_interval_ms: u64,
    /// 完了していない書き込みのバイト数の上限。
    ///
    /// 外部へ依頼したまま完了の通知を受けていない書き込みの合計がこの値を超えている間、
    /// 行の追加を [`crate::error::Error::Backpressure`] で拒否する。
    ///
    /// 既定値は 16 MiB。
    pub max_pending_io_bytes: u64,
    /// コンパクションを自動で始める、まとめられるセグメントの数。
    ///
    /// 同じテーブルの同じパーティションに、連番が隣り合う小さなセグメントがこの数以上たまると、
    /// [`crate::event::Event::Tick`] のときにコンパクションを始める。0 の場合は自動では
    /// 始めない。2 未満の値は 2 として扱う。[`crate::engine::Engine::compact`] は、
    /// この設定に関係なく呼べる。
    ///
    /// 自動で始めるコンパクションは、他より極端に大きなセグメントを対象から外す。まとめて
    /// 大きくなったセグメントを、小さなセグメントが少したまるたびに丸ごと書き直さないため
    /// である。大きなセグメントは、残りの合計が同じ大きさに達した時点で、一緒にまとめる。
    /// 保持期間を過ぎ、再起動の猶予も終わる (または 1 パーティション幅以内に終わる)
    /// パーティションも対象から外す。書き直しても、すぐに削除されるためである。猶予が
    /// 長く残っている間は、まだ削除されないため対象にする。
    /// [`crate::engine::Engine::compact`] は、この限りではない。
    ///
    /// 既定値は 12。ローテーションの間隔が既定値の 5 秒であれば、テーブルごとに、
    /// およそ 1 分に 1 回まとめることになる。
    pub compaction_min_segments: usize,
    /// パーティションの幅 (ミリ秒)。
    ///
    /// 既定値は 1 時間。0 はエラーになる。値を変更すると、既存ストアはパスに埋め込まれた
    /// 幅と一致しなくなり、復旧に失敗する。
    pub partition_ms: u64,
    /// エンジンを起動した実時刻 (エポックミリ秒)。
    ///
    /// ロジカルウォールの起点になる。ロジカルウォールは、この実時刻に
    /// [`crate::event::Event::Tick`] で通知された単調時計の経過を加えた値であり、
    /// パーティションの切り替えとリテンションの判定に使う。
    ///
    /// 0 も有効な値である。既定値は 0。
    pub initial_wall_ms: u64,
    /// エンジンを起動したときの単調時計の値 (ミリ秒)。
    ///
    /// [`crate::event::Event::Tick`] と [`crate::engine::Engine::append`] へ渡す単調時計の
    /// 起点である。ロジカルウォールの経過は、通知された値からこの値を引いた分だけ進む。
    /// 0 も有効な値である。既定値は 0。
    pub initial_monotonic_ms: u64,
    /// 保持期間。既定値は空であり、ストア全体でもテーブルごとでも削除しない。
    ///
    /// パーティションの切り替えは時刻が進めば追加のときにも起こるが、期限切れの削除は
    /// [`crate::event::Event::Tick`] でだけ動く。
    ///
    /// 再起動した直後は、復旧したデータが実時刻の上では期限切れに見えても、そのエンジンが
    /// 保持期間と同じだけ単調時計を進めるまでは削除しない。実時刻の時計が狂ったまま再起動
    /// しても、すぐにはデータを失わないようにするためである。
    pub retention: Retention,
    /// セグメントをエンコードするときの設定。
    pub encoder: EncoderOptions,
}

impl EngineConfig {
    /// 既定値の設定を作る。
    pub fn new() -> Self {
        Self {
            row_group_target_bytes: 256 * 1024,
            row_group_interval_ms: 5_000,
            segment_max_bytes: 32 * 1024 * 1024,
            segment_interval_ms: 5_000,
            max_pending_io_bytes: 16 * 1024 * 1024,
            compaction_min_segments: 12,
            partition_ms: 60 * 60 * 1000,
            initial_wall_ms: 0,
            initial_monotonic_ms: 0,
            retention: Retention::default(),
            encoder: EncoderOptions::default(),
        }
    }
}
impl Default for EngineConfig {
    fn default() -> Self {
        Self::new()
    }
}
