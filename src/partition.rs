//! パーティションキーと、テーブルごとのパーティションの決め方を定義する。
//!
//! Ake は Iceberg の transform のうち、受け付けた時刻を使う時間 transform と、
//! ユーザーのカラムを使う値 transform (`identity`、`bucket[N]`、`truncate[W]`、`void`) を
//! 扱う。両者はパーティションの意味がまったく違うため、[`PartitionComponent`] で区別する。
//! 時間 transform のキーはパーティションの開始時刻であり、値 transform のキーは
//! transform を適用した結果である。
//!
//! パーティションは 1 つ以上のフィールドからなる。各フィールドはソース (受け付けた時刻、
//! またはユーザーのカラム) と transform を持ち、行ごとにフィールドの数だけキーを作り、
//! それらを並べた複合キー ([`PartitionKey`]) でパーティションを識別する。
//!
//! 値 transform のソースは、identity transform では Int64 か String のカラムであり、
//! bucket / truncate / void では Int64 のカラムである。String の identity transform の
//! キーは、値そのものではなく値の UTF-8 バイト列を URL-safe base64 で表したものである。
//! 値 transform のソースのカラムは NULL を許容し、NULL の行は transform を適用せずに
//! そのフィールドを NULL のコンポーネント ([`PartitionComponent::Null`]) にする。複合キーの
//! うち 1 つのフィールドが NULL でも、ほかのフィールドはそのまま計算する。

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use crate::iceberg::schema::PartitionTransform;

/// 複合キーのコンポーネントを区切る文字。
///
/// どのコンポーネントの表現にも現れない文字を使うため、保存パスのディレクトリ名から
/// コンポーネントを一意に切り分けられる。
pub(crate) const COMPONENT_SEPARATOR: char = '.';

/// 複合キーの、時間 transform のコンポーネントの接頭辞。
///
/// 単一フィールドのときは既存の保存パスとの互換性のため接頭辞を付けないが、複数
/// フィールドのときはコンポーネントの種類を明示する。
pub(crate) const TIME_COMPONENT_PREFIX: &str = "t";

/// パーティションのディレクトリ名に付ける、spec ID の接頭辞。
///
/// spec 0 は既存の保存パスとの互換性のために接頭辞を付けない。spec 1 以降は
/// `v<specId>_` を付けたうえで、コンポーネントの名前を続ける。既存のどのコンポーネントの
/// 表現も `v` で始まらないため、接頭辞の有無で spec ID を一意に切り分けられる。
pub(crate) const SPEC_ID_PREFIX: char = 'v';
/// パーティションキーの 1 つのコンポーネント。
///
/// 複合キーの中では、フィールドの並び順のままこの値が並ぶ。String の identity transform の
/// コンポーネントは値の文字列を所有するため、この列挙子は `Copy` ではない。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PartitionComponent {
    /// 時間 transform のパーティションの開始時刻 (エポックミリ秒)。
    TimeWindow(u64),
    /// identity transform の Int64 値。
    Identity(i64),
    /// identity transform の String 値。
    StringIdentity(String),
    /// bucket transform の値。`0` 以上 `N` 未満である。
    Bucket(u32),
    /// truncate transform の Int64 値。幅で切り捨てた結果である。
    Truncated(i64),
    /// void transform のキー。すべての行が 1 つのパーティションに入る。
    Void,
    /// 値 transform のソースのカラムが NULL である行のキー。
    ///
    /// NULL には transform を適用できないため、値 transform の結果のパーティションとは
    /// 別の 1 つのパーティションへ送る。void transform の [`PartitionComponent::Void`] とは
    /// 意味が違う (void は NULL でない行も含めたすべての行を 1 つにまとめる)。
    Null,
}

impl PartitionComponent {
    /// 時間 transform の開始時刻を返す。時間 transform ではないキーでは `None` を返す。
    pub fn time_window(&self) -> Option<u64> {
        match self {
            Self::TimeWindow(partition_start_ms) => Some(*partition_start_ms),
            _ => None,
        }
    }

    /// identity transform の Int64 値を返す。
    ///
    /// Int64 の identity transform ではないキーでは `None` を返す。String の identity
    /// transform の値は [`PartitionComponent::string_identity_value`] で取り出す。
    pub fn identity_value(&self) -> Option<i64> {
        match self {
            Self::Identity(value) => Some(*value),
            _ => None,
        }
    }

    /// identity transform の String 値を返す。
    ///
    /// String の identity transform ではないキーでは `None` を返す。
    pub fn string_identity_value(&self) -> Option<&str> {
        match self {
            Self::StringIdentity(value) => Some(value),
            _ => None,
        }
    }

    /// bucket transform の値を返す。bucket transform ではないキーでは `None` を返す。
    pub fn bucket_value(&self) -> Option<u32> {
        match self {
            Self::Bucket(value) => Some(*value),
            _ => None,
        }
    }

    /// truncate transform の値を返す。truncate transform ではないキーでは `None` を返す。
    pub fn truncated_value(&self) -> Option<i64> {
        match self {
            Self::Truncated(value) => Some(*value),
            _ => None,
        }
    }

    /// identity transform のキーかどうかを返す。
    ///
    /// Int64 と String のどちらのソースでも真になる。
    pub fn is_identity(&self) -> bool {
        matches!(self, Self::Identity(_) | Self::StringIdentity(_))
    }

    /// String の identity transform のキーかどうかを返す。
    pub fn is_string_identity(&self) -> bool {
        matches!(self, Self::StringIdentity(_))
    }

    /// void transform のキーかどうかを返す。
    pub fn is_void(&self) -> bool {
        matches!(self, Self::Void)
    }

    /// 値 transform のソースが NULL である行のキーかどうかを返す。
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// 時間 transform のキーかどうかを返す。
    pub fn is_time_window(&self) -> bool {
        matches!(self, Self::TimeWindow(_))
    }

    /// 保存パスに使う、コンポーネントの名前を返す。
    ///
    /// `typed_time` が真の場合、時間 transform のコンポーネントに接頭辞 `t` を付ける。
    /// 複合キーではコンポーネントの種類を明示し、単一フィールドでは既存の保存パスとの
    /// 互換性のために付けない。
    ///
    /// 時間 transform では開始時刻の 10 進表記、identity transform では
    /// `i64_` に続く Int64 の two's complement の 16 桁 16 進表記、String の identity
    /// transform では `s_` に続く UTF-8 バイト列の URL-safe base64 (パディングなし) で
    /// ある。bucket transform は `bucket_` に続く 10 進表記、truncate transform は
    /// `trunc_` に続く 16 桁 16 進表記、void transform は `void`、NULL パーティションは
    /// `null` である。どの表現も文字列から元の値へ一意に戻せる。
    pub(crate) fn directory_name(&self, typed_time: bool) -> String {
        match self {
            Self::TimeWindow(partition_start_ms) => {
                if typed_time {
                    format!("{TIME_COMPONENT_PREFIX}{partition_start_ms}")
                } else {
                    format!("{partition_start_ms}")
                }
            }
            Self::Identity(value) => format!("i64_{:016x}", *value as u64),
            // 空文字列も `s_` という一意な名前になり、値の文字列を含まないため
            // ファイル名に使えない文字 (NUL や `/`) を含む値も表現できる
            Self::StringIdentity(value) => {
                format!("s_{}", crate::base64url::encode(value.as_bytes()))
            }
            Self::Bucket(value) => format!("bucket_{value}"),
            Self::Truncated(value) => format!("trunc_{:016x}", *value as u64),
            Self::Void => String::from("void"),
            Self::Null => String::from("null"),
        }
    }
}

/// パーティションを識別するキー。
///
/// 1 つ以上のコンポーネントからなる。フィールドが 1 つだけの spec ではコンポーネントも
/// 1 つであり、保存パスも従来と同じ表現になる。
///
/// String の identity transform のコンポーネントは値の文字列を所有するため、この構造体は
/// `Copy` ではない。パーティションキーを何度も使う箇所では、必要なときだけ複写する。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionKey {
    /// このキーを作った partition spec の ID。
    ///
    /// spec を変えると、同じコンポーネントの並びでも別のパーティションとして扱う。spec ID を
    /// キーに含めることで、連番・開いているセグメント・コンパクションの対象が spec ごとに
    /// 自然に分かれる。
    spec_id: u32,
    /// フィールドの並び順のまま並ぶコンポーネント。空にはならない。
    components: Vec<PartitionComponent>,
}

impl PartitionKey {
    /// コンポーネントの並びから複合キーを作る。
    ///
    /// spec ID は 0 になる。コンポーネントは 1 つ以上でなければならない。
    pub fn new(components: Vec<PartitionComponent>) -> Self {
        Self::in_spec(0, components)
    }

    /// 指定した spec ID の複合キーを、コンポーネントの並びから作る。
    ///
    /// コンポーネントは 1 つ以上でなければならない。
    pub fn in_spec(spec_id: u32, components: Vec<PartitionComponent>) -> Self {
        debug_assert!(
            !components.is_empty(),
            "never happens: a partition key has at least one component"
        );
        Self {
            spec_id,
            components,
        }
    }

    /// コンポーネント 1 つだけの複合キーを作る。
    pub fn single(component: PartitionComponent) -> Self {
        Self::new(alloc::vec![component])
    }

    /// 指定した spec ID の、コンポーネント 1 つだけの複合キーを作る。
    pub fn single_in_spec(spec_id: u32, component: PartitionComponent) -> Self {
        Self::in_spec(spec_id, alloc::vec![component])
    }

    /// 時間 transform の開始時刻から、コンポーネント 1 つだけの複合キーを作る。
    ///
    /// 単一フィールドの時間 transform で使う。既存の保存パスとの互換性のために用意する。
    pub fn time(partition_start_ms: u64) -> Self {
        Self::single(PartitionComponent::TimeWindow(partition_start_ms))
    }

    /// 指定した spec ID の、時間 transform の開始時刻から複合キーを作る。
    pub fn time_in_spec(spec_id: u32, partition_start_ms: u64) -> Self {
        Self::single_in_spec(spec_id, PartitionComponent::TimeWindow(partition_start_ms))
    }

    /// identity transform の Int64 値から、コンポーネント 1 つだけの複合キーを作る。
    pub fn identity(value: i64) -> Self {
        Self::single(PartitionComponent::Identity(value))
    }

    /// identity transform の String 値から、コンポーネント 1 つだけの複合キーを作る。
    pub fn string_identity(value: String) -> Self {
        Self::single(PartitionComponent::StringIdentity(value))
    }

    /// bucket transform の値から、コンポーネント 1 つだけの複合キーを作る。
    pub fn bucket(value: u32) -> Self {
        Self::single(PartitionComponent::Bucket(value))
    }

    /// truncate transform の値から、コンポーネント 1 つだけの複合キーを作る。
    pub fn truncated(value: i64) -> Self {
        Self::single(PartitionComponent::Truncated(value))
    }

    /// void transform のコンポーネント 1 つだけの複合キーを作る。
    pub fn void() -> Self {
        Self::single(PartitionComponent::Void)
    }

    /// NULL パーティションのコンポーネント 1 つだけの複合キーを作る。
    pub fn null() -> Self {
        Self::single(PartitionComponent::Null)
    }

    /// コンポーネントの並びを返す。
    pub fn components(&self) -> &[PartitionComponent] {
        &self.components
    }

    /// このキーを作った partition spec の ID を返す。
    pub fn spec_id(&self) -> u32 {
        self.spec_id
    }

    /// 同じコンポーネントの並びのまま、spec ID だけを変えたキーを作る。
    pub fn with_spec_id(&self, spec_id: u32) -> Self {
        Self {
            spec_id,
            components: self.components.clone(),
        }
    }

    /// コンポーネントの数を返す。
    pub fn len(&self) -> usize {
        self.components.len()
    }

    /// コンポーネントが無いかどうかを返す。
    ///
    /// パーティションキーは 1 つ以上のコンポーネントからなるため、常に `false` である。
    /// 複合キーの型として空を許さないことを、呼び出し側に示すために用意する。
    pub fn is_empty(&self) -> bool {
        self.components.is_empty()
    }

    /// 単一フィールドの複合キーかどうかを返す。
    pub fn is_single(&self) -> bool {
        self.components.len() == 1
    }

    /// 単一フィールドの時間 transform のキーである場合に、パーティションの開始時刻を返す。
    ///
    /// 複合キーでは、時間 transform のフィールドがあっても `None` を返す。リテンションは
    /// 単一の時間フィールドのパーティションにだけ適用するため、複合キーを時刻だけで
    /// 扱ってはならない。
    pub fn time_window(&self) -> Option<u64> {
        match self.components.as_slice() {
            [PartitionComponent::TimeWindow(partition_start_ms)] => Some(*partition_start_ms),
            _ => None,
        }
    }

    /// キーに時間 transform のコンポーネントが 1 つだけある場合に、その開始時刻を返す。
    ///
    /// 複合キーでも、時間 transform のフィールドが 1 つだけあれば値を返す。アクティブ
    /// パーティションの切り替えとセグメントのローテーションで使う。リテンションの判定には
    /// 使わない (複合キーのパーティションは期限切れにしない)。
    pub fn time_component(&self) -> Option<u64> {
        let mut found = None;
        for component in &self.components {
            if let PartitionComponent::TimeWindow(partition_start_ms) = component {
                if found.is_some() {
                    // 時間 transform のフィールドは spec で 1 つまでに制限している
                    return None;
                }
                found = Some(*partition_start_ms);
            }
        }
        found
    }

    /// identity transform の Int64 値を返す。単一フィールドのキーではない場合は `None`。
    pub fn identity_value(&self) -> Option<i64> {
        match self.components.as_slice() {
            [PartitionComponent::Identity(value)] => Some(*value),
            _ => None,
        }
    }

    /// identity transform の String 値を返す。単一フィールドのキーではない場合は `None`。
    pub fn string_identity_value(&self) -> Option<&str> {
        match self.components.as_slice() {
            [PartitionComponent::StringIdentity(value)] => Some(value),
            _ => None,
        }
    }

    /// bucket transform の値を返す。単一フィールドのキーではない場合は `None`。
    pub fn bucket_value(&self) -> Option<u32> {
        match self.components.as_slice() {
            [PartitionComponent::Bucket(value)] => Some(*value),
            _ => None,
        }
    }

    /// truncate transform の値を返す。単一フィールドのキーではない場合は `None`。
    pub fn truncated_value(&self) -> Option<i64> {
        match self.components.as_slice() {
            [PartitionComponent::Truncated(value)] => Some(*value),
            _ => None,
        }
    }

    /// identity transform のコンポーネントを含むかどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.components.iter().any(PartitionComponent::is_identity)
    }

    /// String の identity transform のコンポーネントを含むかどうかを返す。
    pub fn is_string_identity(&self) -> bool {
        self.components
            .iter()
            .any(PartitionComponent::is_string_identity)
    }

    /// void transform のコンポーネントを含むかどうかを返す。
    pub fn is_void(&self) -> bool {
        self.components.iter().any(PartitionComponent::is_void)
    }

    /// 値 transform のソースが NULL であるコンポーネントを含むかどうかを返す。
    pub fn is_null(&self) -> bool {
        self.components.iter().any(PartitionComponent::is_null)
    }

    /// 時間 transform のコンポーネントを含むかどうかを返す。
    pub fn is_time_window(&self) -> bool {
        self.components
            .iter()
            .any(PartitionComponent::is_time_window)
    }

    /// 保存パスに使う、パーティションのディレクトリ名を返す。
    ///
    /// 単一フィールドの spec では、コンポーネント 1 つの名前をそのまま使う (従来の保存
    /// パスと同じ表現になる)。複数フィールドの spec では、各コンポーネントの名前を
    /// [`COMPONENT_SEPARATOR`] で結合する。時間 transform のコンポーネントには `t` の
    /// 接頭辞を付け、コンポーネントの種類を明示する。
    ///
    /// spec 1 以降は、名前の先頭に `v<specId>_` を付ける。spec 0 は既存の保存パスとの
    /// 互換性のために付けない。
    pub(crate) fn directory_name(&self) -> String {
        let name = if let [component] = self.components.as_slice() {
            component.directory_name(false)
        } else {
            let mut name = String::new();
            for (index, component) in self.components.iter().enumerate() {
                if index > 0 {
                    name.push(COMPONENT_SEPARATOR);
                }
                name.push_str(&component.directory_name(true));
            }
            name
        };
        if self.spec_id == 0 {
            name
        } else {
            format!("{SPEC_ID_PREFIX}{}_{name}", self.spec_id)
        }
    }
}

/// テーブルの partition spec の履歴と、現在の spec ID。
///
/// spec ID は履歴の添字であり 0 から連番である。既存のストアは spec 0 だけの履歴として
/// 扱う。新しい spec は履歴の末尾へ追加するだけで、過去の spec とその ID は変えない。
/// 古いデータファイルは作成時の spec ID のまま読める。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpecs {
    /// spec ID の昇順に並ぶ履歴。空にはならない。
    specs: Vec<PartitionSpec>,
    /// 新しい書き込みに使う spec の ID。`specs` の添字である。
    current_spec_id: u32,
}

impl PartitionSpecs {
    /// spec 1 つだけの履歴を作る。spec ID は 0 になる。
    pub fn single(partition: PartitionSpec) -> Self {
        Self {
            specs: alloc::vec![partition],
            current_spec_id: 0,
        }
    }

    /// spec の履歴と現在の spec ID から作る。
    ///
    /// 履歴が空の場合と、現在の spec ID が履歴の範囲外の場合は `None` を返す。
    pub fn new(specs: Vec<PartitionSpec>, current_spec_id: u32) -> Option<Self> {
        if specs.is_empty() || usize::try_from(current_spec_id).ok()? >= specs.len() {
            return None;
        }
        Some(Self {
            specs,
            current_spec_id,
        })
    }

    /// spec の履歴を spec ID の昇順で返す。
    pub fn specs(&self) -> &[PartitionSpec] {
        &self.specs
    }

    /// 現在の spec を返す。
    pub fn current(&self) -> &PartitionSpec {
        &self.specs[usize::try_from(self.current_spec_id)
            .expect("never fails: the current spec id is an index of the history")]
    }

    /// 現在の spec ID を返す。
    pub fn current_spec_id(&self) -> u32 {
        self.current_spec_id
    }

    /// 指定した ID の spec を返す。履歴に無い場合は `None` を返す。
    pub fn get(&self, spec_id: u32) -> Option<&PartitionSpec> {
        self.specs.get(usize::try_from(spec_id).ok()?)
    }

    /// 履歴の数を返す。
    pub fn len(&self) -> usize {
        self.specs.len()
    }

    /// 履歴が空かどうかを返す。
    ///
    /// spec の履歴は 1 つ以上あるため、常に `false` である。
    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }

    /// 新しい spec を履歴の末尾へ追加し、現在の spec にする。追加した spec ID を返す。
    pub fn push(&mut self, partition: PartitionSpec) -> u32 {
        let spec_id = u32::try_from(self.specs.len())
            .expect("never fails: the number of partition specs fits in u32");
        self.specs.push(partition);
        self.current_spec_id = spec_id;
        spec_id
    }
}

/// Murmur3 x86 32 bit のハッシュを計算する。
///
/// 根拠: Apache Iceberg Table Spec の "Appendix B: 32-bit Hash Requirements" 節。
/// seed は 0 を渡す。Iceberg の Long のハッシュは、little endian の 8 バイトをこの
/// ハッシュへ渡した値である。仕様はバージョン付きだが、将来変更される可能性がある。
pub(crate) fn murmur3_x86_32(bytes: &[u8], seed: u32) -> u32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    fn fmix32(mut hash: u32) -> u32 {
        hash ^= hash >> 16;
        hash = hash.wrapping_mul(0x85eb_ca6b);
        hash ^= hash >> 13;
        hash = hash.wrapping_mul(0xc2b2_ae35);
        hash ^= hash >> 16;
        hash
    }

    let mut hash = seed;
    let mut chunks = bytes.chunks_exact(4);
    for chunk in &mut chunks {
        // 4 バイトを little endian の u32 として読む
        let mut block = u32::from(chunk[0])
            | (u32::from(chunk[1]) << 8)
            | (u32::from(chunk[2]) << 16)
            | (u32::from(chunk[3]) << 24);
        block = block.wrapping_mul(C1);
        block = block.rotate_left(15);
        block = block.wrapping_mul(C2);
        hash ^= block;
        hash = hash.rotate_left(13);
        hash = hash.wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    let tail = chunks.remainder();
    let mut block = 0_u32;
    match tail {
        [first, second, third] => {
            block ^= u32::from(*third) << 16;
            block ^= u32::from(*second) << 8;
            block ^= u32::from(*first);
        }
        [first, second] => {
            block ^= u32::from(*second) << 8;
            block ^= u32::from(*first);
        }
        [first] => {
            block ^= u32::from(*first);
        }
        _ => {}
    }
    if !tail.is_empty() {
        block = block.wrapping_mul(C1);
        block = block.rotate_left(15);
        block = block.wrapping_mul(C2);
        hash ^= block;
    }
    hash ^= u32::try_from(bytes.len()).expect("never fails: a hash input never exceeds 4 GiB");
    fmix32(hash)
}

/// Int64 の値に対する Iceberg の bucket 値を返す。
///
/// 根拠: Apache Iceberg Table Spec の "Bucket Transform Details" 節。ハッシュの符号ビットを
/// 捨ててから `N` で割った余りを使うため、結果は必ず `0` 以上 `N` 未満になる。
pub(crate) fn bucket_value(value: i64, buckets: u32) -> u32 {
    debug_assert!(buckets > 0, "never happens: bucket counts are positive");
    let hash = murmur3_x86_32(&value.to_le_bytes(), 0);
    (hash & 0x7fff_ffff) % buckets
}

/// Int64 の値を幅 `width` で切り捨てる。
///
/// 根拠: Apache Iceberg Table Spec の "Truncate Transform Details" 節。余りは常に正になる
/// ため、負の値は小さい側へ切り捨てる。`i64::MIN` の近くでは数学的な結果が Int64 の範囲を
/// 出るが、Iceberg の参照実装 (Java) と同じく 2 の補数で折り返す。
pub(crate) fn truncate_value(value: i64, width: u32) -> i64 {
    debug_assert!(width > 0, "never happens: truncate widths are positive");
    value.wrapping_sub(value.rem_euclid(i64::from(width)))
}

/// パーティションの値を取り出すソース。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionSource {
    /// 行を受け付けた時刻から作る合成 timestamp カラム。
    ReceivedTime,
    /// ユーザーのカラムの位置 (0 始まり)。
    UserColumn(usize),
}

/// パーティションのフィールド 1 つ分。
///
/// ソースと transform の組であり、行からこのフィールドのコンポーネントを計算する。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionField {
    /// パーティションの値のソース。
    source: PartitionSource,
    /// Iceberg の transform。
    transform: PartitionTransform,
}

impl PartitionField {
    /// ソースと transform から、パーティションのフィールドを作る。
    pub fn new(source: PartitionSource, transform: PartitionTransform) -> Self {
        Self { source, transform }
    }

    /// 受け付けた時刻の時間 transform のフィールドを作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self::new(PartitionSource::ReceivedTime, transform)
    }

    /// ユーザーのカラムの値を使う値 transform のフィールドを作る。
    pub fn user_column(column_index: usize, transform: PartitionTransform) -> Self {
        Self::new(PartitionSource::UserColumn(column_index), transform)
    }

    /// パーティションの値のソースを返す。
    pub fn source(&self) -> PartitionSource {
        self.source
    }

    /// Iceberg の transform を返す。
    pub fn transform(&self) -> PartitionTransform {
        self.transform
    }

    /// 受け付けた時刻を使う時間 transform のフィールドかどうかを返す。
    pub fn is_time(&self) -> bool {
        self.source == PartitionSource::ReceivedTime
    }

    /// ユーザーのカラムを使う値 transform のフィールドかどうかを返す。
    pub fn uses_user_column(&self) -> bool {
        !self.is_time()
    }

    /// ソースのカラムの位置を返す。時間 transform では `None` を返す。
    pub fn source_column(&self) -> Option<usize> {
        match self.source {
            PartitionSource::ReceivedTime => None,
            PartitionSource::UserColumn(index) => Some(index),
        }
    }
}

/// テーブルごとの、行をパーティションへ振り分ける方法。
///
/// 1 つ以上のフィールドからなる。既存の単一フィールドの指定は、1 フィールドの spec として
/// 扱う。フィールドの並び順は、複合キーのコンポーネントの並び順であり、パーティションの
/// フィールドの並び順でもある。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    /// パーティションのフィールド。空にはならない。
    fields: Vec<PartitionField>,
}

impl PartitionSpec {
    /// フィールドの並びから spec を作る。
    pub fn new(fields: Vec<PartitionField>) -> Self {
        debug_assert!(
            !fields.is_empty(),
            "never happens: a partition spec has at least one field"
        );
        Self { fields }
    }

    /// 受け付けた時刻の時間 transform 1 つで分ける spec を作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self::new(alloc::vec![PartitionField::time(transform)])
    }

    /// ユーザーのカラムの値を使う値 transform 1 つで分ける spec を作る。
    ///
    /// ソースのカラムの型は、テーブルを作るときにスキーマと突き合わせて検証する。
    pub fn user_column(column_index: usize, transform: PartitionTransform) -> Self {
        Self::new(alloc::vec![PartitionField::user_column(
            column_index,
            transform,
        )])
    }

    /// ユーザーのカラムの値で分ける identity transform の spec を作る。
    ///
    /// ソースのカラムは Int64 か String である。Int64 の値は
    /// [`PartitionComponent::Identity`]、String の値は
    /// [`PartitionComponent::StringIdentity`]、NULL の行は
    /// [`PartitionComponent::Null`] になる。
    pub fn identity(column_index: usize) -> Self {
        Self::user_column(column_index, PartitionTransform::Identity)
    }

    /// ユーザーのカラムの Int64 値を N 個の bucket に分ける spec を作る。
    ///
    /// NULL の行は bucket を計算せずに [`PartitionComponent::Null`] へ送る。
    pub fn bucket(column_index: usize, buckets: u32) -> Self {
        Self::user_column(column_index, PartitionTransform::Bucket(buckets))
    }

    /// ユーザーのカラムの Int64 値を幅 W で切り捨てる spec を作る。
    ///
    /// NULL の行は切り捨てずに [`PartitionComponent::Null`] へ送る。
    pub fn truncate(column_index: usize, width: u32) -> Self {
        Self::user_column(column_index, PartitionTransform::Truncate(width))
    }

    /// ユーザーのカラムの Int64 値をすべて 1 つのパーティションへ送る spec を作る。
    pub fn void(column_index: usize) -> Self {
        Self::user_column(column_index, PartitionTransform::Void)
    }

    /// パーティションのフィールドの並びを返す。
    pub fn fields(&self) -> &[PartitionField] {
        &self.fields
    }

    /// 単一フィールドの spec かどうかを返す。
    pub fn is_single_field(&self) -> bool {
        self.fields.len() == 1
    }

    /// すべてのフィールドが受け付けた時刻だけを使う spec かどうかを返す。
    pub fn is_time(&self) -> bool {
        self.fields.iter().all(PartitionField::is_time)
    }

    /// ユーザーのカラムを使うフィールドを含む spec かどうかを返す。
    pub fn uses_user_column(&self) -> bool {
        self.fields.iter().any(PartitionField::uses_user_column)
    }

    /// すべてのフィールドが identity transform の spec かどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.fields
            .iter()
            .all(|field| field.transform().is_identity())
    }

    /// 時間 transform のフィールドの数を返す。
    pub fn time_field_count(&self) -> usize {
        self.fields.iter().filter(|field| field.is_time()).count()
    }

    /// 単一フィールドの spec の transform を返す。複数フィールドでは `None` を返す。
    pub fn transform(&self) -> Option<PartitionTransform> {
        match self.fields.as_slice() {
            [field] => Some(field.transform()),
            _ => None,
        }
    }

    /// 単一フィールドの spec のソースを返す。複数フィールドでは `None` を返す。
    pub fn source(&self) -> Option<PartitionSource> {
        match self.fields.as_slice() {
            [field] => Some(field.source()),
            _ => None,
        }
    }

    /// 単一フィールドの spec の、ユーザーのカラムの位置を返す。
    ///
    /// 時間 transform のフィールドと、複数フィールドの spec では `None` を返す。
    pub fn source_column(&self) -> Option<usize> {
        match self.fields.as_slice() {
            [field] => field.source_column(),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    use super::{
        PartitionComponent, PartitionField, PartitionKey, PartitionSource, PartitionSpec,
        PartitionSpecs, bucket_value, murmur3_x86_32, truncate_value,
    };
    use crate::iceberg::schema::PartitionTransform;

    /// 時間 transform のキーは 10 進数の開始時刻になる。
    #[test]
    fn time_window_key_uses_the_decimal_start() {
        let key = PartitionKey::time(3_600_000);
        assert_eq!(key.directory_name(), "3600000");
        assert_eq!(key.time_window(), Some(3_600_000));
        assert_eq!(key.identity_value(), None);
        assert!(!key.is_identity());
        assert!(key.is_single());
    }

    /// identity transform のキーは、負の値も含めて 16 桁の 16 進数になる。
    #[test]
    fn identity_key_uses_the_twos_complement_hex() {
        assert_eq!(
            PartitionKey::identity(0).directory_name(),
            "i64_0000000000000000"
        );
        assert_eq!(
            PartitionKey::identity(1).directory_name(),
            "i64_0000000000000001"
        );
        assert_eq!(
            PartitionKey::identity(-1).directory_name(),
            "i64_ffffffffffffffff"
        );
        assert_eq!(
            PartitionKey::identity(i64::MIN).directory_name(),
            "i64_8000000000000000"
        );
        assert_eq!(
            PartitionKey::identity(i64::MAX).directory_name(),
            "i64_7fffffffffffffff"
        );
        assert_eq!(PartitionKey::identity(-1).identity_value(), Some(-1));
        assert_eq!(PartitionKey::identity(-1).time_window(), None);
        assert!(PartitionKey::identity(-1).is_identity());
    }

    /// spec はソースと transform の組で、identity かどうかを取り違えない。
    #[test]
    fn partition_spec_distinguishes_time_and_identity() {
        let time = PartitionSpec::time(PartitionTransform::Day);
        assert!(!time.is_identity());
        assert_eq!(time.transform(), Some(PartitionTransform::Day));
        assert_eq!(time.source_column(), None);
        assert!(time.is_time());
        assert!(time.is_single_field());

        let identity = PartitionSpec::identity(2);
        assert!(identity.is_identity());
        assert_eq!(identity.transform(), Some(PartitionTransform::Identity));
        assert_eq!(identity.source_column(), Some(2));
        assert!(!identity.is_time());
        assert!(identity.uses_user_column());
    }

    /// 複数フィールドの spec は、フィールドの並びをそのまま保つ。
    #[test]
    fn partition_spec_holds_multiple_fields() {
        let spec = PartitionSpec::new(vec![
            PartitionField::time(PartitionTransform::Hour),
            PartitionField::user_column(1, PartitionTransform::Identity),
        ]);
        assert_eq!(spec.fields().len(), 2);
        assert!(!spec.is_single_field());
        // 単一フィールド前提の問い合わせは、複数フィールドでは答えない
        assert_eq!(spec.transform(), None);
        assert_eq!(spec.source(), None);
        assert_eq!(spec.source_column(), None);
        // 時間 transform のフィールドを含むが、spec 全体は時間だけではない
        assert!(!spec.is_time());
        assert_eq!(spec.time_field_count(), 1);
        assert!(spec.uses_user_column());
        assert!(!spec.is_identity());
        assert_eq!(
            spec.fields()[1],
            PartitionField::new(PartitionSource::UserColumn(1), PartitionTransform::Identity)
        );
    }

    /// 値 transform のキーは、それぞれ衝突しないディレクトリ名になる。
    #[test]
    fn value_keys_use_distinct_directory_names() {
        assert_eq!(PartitionKey::bucket(0).directory_name(), "bucket_0");
        assert_eq!(PartitionKey::bucket(15).directory_name(), "bucket_15");
        assert_eq!(
            PartitionKey::bucket(u32::MAX).directory_name(),
            "bucket_4294967295"
        );
        assert_eq!(
            PartitionKey::truncated(0).directory_name(),
            "trunc_0000000000000000"
        );
        assert_eq!(
            PartitionKey::truncated(-10).directory_name(),
            "trunc_fffffffffffffff6"
        );
        assert_eq!(
            PartitionKey::truncated(i64::MIN).directory_name(),
            "trunc_8000000000000000"
        );
        assert_eq!(PartitionKey::void().directory_name(), "void");

        assert_eq!(PartitionKey::bucket(3).bucket_value(), Some(3));
        assert_eq!(PartitionKey::bucket(3).identity_value(), None);
        assert_eq!(PartitionKey::truncated(-10).truncated_value(), Some(-10));
        assert_eq!(PartitionKey::truncated(-10).time_window(), None);
        assert!(PartitionKey::void().is_void());
        assert!(!PartitionKey::void().is_identity());
    }

    /// NULL パーティションのキーは void transform のキーと取り違えず、ほかのキーとも衝突しない。
    #[test]
    fn null_key_is_distinct_from_the_void_key() {
        // パスの名前は `null` であり、void transform の `void` とは別のディレクトリになる
        assert_eq!(PartitionKey::null().directory_name(), "null");
        assert!(PartitionKey::null().is_null());
        assert!(!PartitionKey::null().is_void());
        assert!(!PartitionKey::null().is_identity());
        assert!(!PartitionKey::null().is_time_window());
        assert_eq!(PartitionKey::null().time_window(), None);
        assert_eq!(PartitionKey::null().identity_value(), None);
        assert_eq!(PartitionKey::null().string_identity_value(), None);
        assert_eq!(PartitionKey::null().bucket_value(), None);
        assert_eq!(PartitionKey::null().truncated_value(), None);
        assert!(!PartitionKey::void().is_null());
        assert_ne!(PartitionKey::null(), PartitionKey::void());
        // 値 transform のキーの中でも、NULL はどの値とも一致しない
        for key in [
            PartitionKey::identity(0),
            PartitionKey::string_identity(String::from("null")),
            PartitionKey::bucket(0),
            PartitionKey::truncated(0),
            PartitionKey::time(0),
        ] {
            assert_ne!(
                PartitionKey::null(),
                key,
                "NULL パーティションと衝突した: key={key:?}"
            );
        }
    }

    /// String の identity transform のキーは、値の UTF-8 バイト列の URL-safe base64 になる。
    #[test]
    fn string_identity_key_uses_the_url_safe_base64() {
        // 空文字列も `s_` という一意な名前になり、値そのものはパスに現れない
        assert_eq!(
            PartitionKey::string_identity(String::new()).directory_name(),
            "s_"
        );
        // ASCII は base64 の標準的な例と同じ並びになる
        assert_eq!(
            PartitionKey::string_identity(String::from("abc")).directory_name(),
            "s_YWJj"
        );
        // 値に `/` を含んでも、保存パスの区切りにはならない
        assert_eq!(
            PartitionKey::string_identity(String::from("a/b")).directory_name(),
            "s_YS9i"
        );
        // Unicode も UTF-8 のバイト列として表現する
        assert_eq!(
            PartitionKey::string_identity(String::from("あ")).directory_name(),
            "s_44GC"
        );
        // 0xf0 台のバイト列を含む値も、パディングなしの 3 文字になる
        assert_eq!(
            PartitionKey::string_identity(String::from("😀")).directory_name(),
            "s_8J-YgA"
        );
    }

    /// String の identity transform のキーは、ほかのキーと取り違えない。
    #[test]
    fn string_identity_key_is_distinguishable() {
        let key = PartitionKey::string_identity(String::from("1"));
        assert!(key.is_identity());
        assert!(key.is_string_identity());
        assert_eq!(key.string_identity_value(), Some("1"));
        // Int64 の identity transform とは別のキーであり、値も取り違えない
        assert_eq!(key.identity_value(), None);
        assert_eq!(PartitionKey::identity(1).string_identity_value(), None);
        assert_ne!(key, PartitionKey::identity(1));
        assert_eq!(key.time_window(), None);
        assert_eq!(key.bucket_value(), None);
        assert_eq!(key.truncated_value(), None);
        assert!(!key.is_void());
    }

    /// 複合キーのディレクトリ名は、型付きのコンポーネントを `.` で結合した名前になる。
    #[test]
    fn composite_keys_join_typed_components() {
        let key = PartitionKey::new(vec![
            PartitionComponent::TimeWindow(3_600_000),
            PartitionComponent::StringIdentity(String::from("abc")),
        ]);
        // 時間 transform のコンポーネントには、複合キーでは `t` の接頭辞を付ける
        assert_eq!(key.directory_name(), "t3600000.s_YWJj");
        // 単一フィールドとの互換性のため、複合キーの問い合わせは答えない
        assert_eq!(key.time_window(), None);
        assert_eq!(key.string_identity_value(), None);
        // 時間 transform のフィールドは 1 つだけなので、開始時刻は取り出せる
        assert_eq!(key.time_component(), Some(3_600_000));
        assert!(key.is_time_window());
        assert!(key.is_identity());

        let key = PartitionKey::new(vec![
            PartitionComponent::Identity(1),
            PartitionComponent::Null,
        ]);
        assert_eq!(key.directory_name(), "i64_0000000000000001.null");
        assert_eq!(key.time_component(), None);
        assert!(key.is_null());
        assert!(!key.is_single());
        assert_eq!(key.len(), 2);
        assert_eq!(
            key.components(),
            &[PartitionComponent::Identity(1), PartitionComponent::Null]
        );
    }

    /// 複合キーは、コンポーネントの並びが違えば別のキーになる。
    #[test]
    fn composite_keys_are_ordered_by_their_components() {
        let left = PartitionKey::new(vec![
            PartitionComponent::Bucket(1),
            PartitionComponent::Identity(2),
        ]);
        let right = PartitionKey::new(vec![
            PartitionComponent::Identity(2),
            PartitionComponent::Bucket(1),
        ]);
        assert_ne!(left, right);
        // 名前もコンポーネントの並びのとおりになる
        assert_eq!(left.directory_name(), "bucket_1.i64_0000000000000002");
        assert_eq!(right.directory_name(), "i64_0000000000000002.bucket_1");
    }

    /// spec ID は保存パスの接頭辞になり、spec 0 だけは既存の形を保つ。
    #[test]
    fn partition_key_carries_the_spec_id_in_the_directory_name() {
        // spec 0 は既存の保存パスと同じ表現である
        assert_eq!(PartitionKey::time(3_600_000).spec_id(), 0);
        assert_eq!(PartitionKey::time(3_600_000).directory_name(), "3600000");
        // spec 1 以降は `v<specId>_` の接頭辞が付く
        assert_eq!(PartitionKey::time_in_spec(1, 3_600_000).spec_id(), 1);
        assert_eq!(
            PartitionKey::time_in_spec(1, 3_600_000).directory_name(),
            "v1_3600000"
        );
        assert_eq!(
            PartitionKey::time_in_spec(42, 3_600_000).directory_name(),
            "v42_3600000"
        );
        // 複合キーでも、接頭辞の後ろに型付きのコンポーネントが続く
        let composite = PartitionKey::in_spec(
            2,
            vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("abc")),
            ],
        );
        assert_eq!(composite.directory_name(), "v2_t0.s_YWJj");
        // spec ID が違えば、同じコンポーネントの並びでも別のキーになる
        assert_ne!(
            PartitionKey::time_in_spec(0, 0),
            PartitionKey::time_in_spec(1, 0)
        );
        let rekeyed = PartitionKey::time_in_spec(0, 0).with_spec_id(3);
        assert_eq!(rekeyed.spec_id(), 3);
        assert_eq!(rekeyed.components(), PartitionKey::time(0).components());
    }

    /// spec の履歴は spec ID の昇順を保ち、追加した spec が現在の spec になる。
    #[test]
    fn partition_specs_track_the_history_and_current_spec() {
        let hourly = PartitionSpec::time(PartitionTransform::Hour);
        let by_kind = PartitionSpec::identity(1);
        let mut specs = PartitionSpecs::single(hourly.clone());
        assert_eq!(specs.len(), 1);
        assert!(!specs.is_empty());
        assert_eq!(specs.current_spec_id(), 0);
        assert_eq!(specs.current(), &hourly);
        assert_eq!(specs.get(0), Some(&hourly));
        assert_eq!(specs.get(1), None);

        // 追加した spec の ID は履歴の末尾の添字であり、現在の spec になる
        let spec_id = specs.push(by_kind.clone());
        assert_eq!(spec_id, 1);
        assert_eq!(specs.current_spec_id(), 1);
        assert_eq!(specs.current(), &by_kind);
        assert_eq!(specs.specs(), &[hourly.clone(), by_kind.clone()]);

        // 履歴と現在の spec ID から作り直せる
        let restored =
            PartitionSpecs::new(vec![hourly.clone(), by_kind.clone()], 0).expect("履歴を作れる");
        assert_eq!(restored.current_spec_id(), 0);
        assert_eq!(restored.current(), &hourly);
        // 履歴が空の場合と、現在の spec ID が範囲外の場合は作れない
        assert!(PartitionSpecs::new(Vec::new(), 0).is_none());
        assert!(PartitionSpecs::new(vec![hourly], 1).is_none());
    }

    /// bucket は仕様の例と同じ Murmur3 x86 32 bit のハッシュを使う。
    #[test]
    fn bucket_hash_matches_the_iceberg_test_vectors() {
        // 根拠: Apache Iceberg Table Spec の "Appendix B: 32-bit Hash Requirements" 節。
        // int と long は、どちらも 8 バイトの little endian で同じ値になる
        assert_eq!(murmur3_x86_32(&34_i64.to_le_bytes(), 0), 2_017_239_379);
        assert_eq!(
            murmur3_x86_32(&34_i64.to_le_bytes(), 0) as i32,
            2_017_239_379
        );
        // string の例
        assert_eq!(murmur3_x86_32(b"iceberg", 0) as i32, 1_210_000_089);
        // binary の例
        assert_eq!(
            murmur3_x86_32(&[0x00, 0x01, 0x02, 0x03], 0) as i32,
            -188_683_207
        );
    }

    /// bucket の値は符号ビットを捨てたハッシュを N で割った余りになる。
    #[test]
    fn bucket_value_stays_within_the_bucket_count() {
        let hash = 2_017_239_379_u32 & 0x7fff_ffff;
        assert_eq!(bucket_value(34, 1), 0);
        assert_eq!(bucket_value(34, 16), hash % 16);
        assert_eq!(bucket_value(34, 16), 3);
        for value in [-9_223_372_036_854_775_808_i64, -1, 0, 1, 34, i64::MAX] {
            for buckets in [1, 2, 7, 16, 2_147_483_647] {
                let bucket = bucket_value(value, buckets);
                assert!(
                    bucket < buckets,
                    "bucket が範囲外: value={value}, N={buckets}"
                );
            }
        }
    }

    /// truncate は余りを正にしたうえで切り捨てるため、負の値は小さい側へ寄る。
    #[test]
    fn truncate_value_rounds_toward_negative_infinity() {
        assert_eq!(truncate_value(0, 10), 0);
        assert_eq!(truncate_value(1, 10), 0);
        assert_eq!(truncate_value(9, 10), 0);
        assert_eq!(truncate_value(10, 10), 10);
        assert_eq!(truncate_value(11, 10), 10);
        assert_eq!(truncate_value(-1, 10), -10);
        assert_eq!(truncate_value(-9, 10), -10);
        assert_eq!(truncate_value(-10, 10), -10);
        assert_eq!(truncate_value(-11, 10), -20);
        assert_eq!(truncate_value(1, 1), 1);
        assert_eq!(truncate_value(-1, 1), -1);
        assert_eq!(truncate_value(i64::MAX, 1), i64::MAX);
        // i64::MIN の近くでは 2 の補数で折り返す
        assert_eq!(truncate_value(i64::MIN, 10), i64::MAX - 1);
    }

    /// 値 transform の spec は、transform を取り違えない。
    #[test]
    fn partition_spec_builds_value_transforms() {
        assert_eq!(
            PartitionSpec::bucket(0, 16).transform(),
            Some(PartitionTransform::Bucket(16))
        );
        assert_eq!(
            PartitionSpec::truncate(0, 8).transform(),
            Some(PartitionTransform::Truncate(8))
        );
        assert_eq!(
            PartitionSpec::void(0).transform(),
            Some(PartitionTransform::Void)
        );
        assert!(PartitionSpec::bucket(0, 16).uses_user_column());
        assert!(PartitionSpec::truncate(0, 8).uses_user_column());
        assert!(PartitionSpec::void(0).uses_user_column());
        assert!(!PartitionSpec::time(PartitionTransform::Hour).uses_user_column());
        assert!(PartitionSpec::time(PartitionTransform::Hour).is_time());
    }
}
