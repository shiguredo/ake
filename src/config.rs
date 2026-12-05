//! エンジンの動作設定を定義する。

use crate::parquet::encoder::EncoderOptions;

/// 保持期間の設定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retention {
    /// この期間を過ぎたパーティションを削除する (ミリ秒)。
    pub max_age_ms: u64,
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
    /// ローグループを出力する。経過時間は [`crate::event::Event::Tick`] または
    /// [`crate::event::Event::TickWall`] で判断する。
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
    /// 経過時間は [`crate::event::Event::Tick`] または [`crate::event::Event::TickWall`] で判断する。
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
    /// [`crate::event::Event::Tick`] または [`crate::event::Event::TickWall`] のときに
    /// コンパクションを始める。0 の場合は自動では始めない。
    /// 2 未満の値は 2 として扱う。[`crate::engine::Engine::compact`] は、この設定に関係なく呼べる。
    ///
    /// 自動で始めるコンパクションは、他より極端に大きなセグメントを対象から外す。まとめて
    /// 大きくなったセグメントを、小さなセグメントが少したまるたびに丸ごと書き直さないため
    /// である。大きなセグメントは、残りの合計が同じ大きさに達した時点で、一緒にまとめる。
    /// 保持期間を過ぎた (次の 1 パーティション幅の間に削除される) パーティションも対象から
    /// 外す。書き直しても、すぐに削除されるためである。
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
    /// エンジンを起動した時刻 (エポックミリ秒)。
    ///
    /// アクティブなパーティションの開始時刻を決めるために使う。既定値は 0。
    ///
    /// 0 のまま書き込んだ行はパーティション 0 に入り、最初の [`crate::event::Event::TickWall`]
    /// で実時刻が進むと、保持期間を過ぎたものとしてドロップされ得る。保持期間を有効にする
    /// 場合は、起動時刻を設定すること。
    pub initial_wall_ms: u64,
    /// 保持期間。`None` の場合はストア全体としては削除しない。テーブルごとの設定がある
    /// 場合は、そのテーブルのデータだけを削除する。
    ///
    /// この設定だけではパーティションの切り替えも削除も動かない。[`crate::event::Event::TickWall`] を
    /// 送る必要がある。
    pub retention: Option<Retention>,
    /// 実時刻の前方ジャンプとして許容する最大のずれ (ミリ秒)。
    ///
    /// 既定値は 60 秒。
    pub max_wall_jump_ms: u64,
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
            retention: None,
            max_wall_jump_ms: 60 * 1000,
            encoder: EncoderOptions::default(),
        }
    }
}
impl Default for EngineConfig {
    fn default() -> Self {
        Self::new()
    }
}
