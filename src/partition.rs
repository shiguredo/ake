//! パーティションキーと、テーブルごとのパーティションの決め方を定義する。
//!
//! Ake は Iceberg の transform のうち、受け付けた時刻を使う時間 transform と、
//! ユーザーのカラムを使う値 transform (`identity`、`bucket[N]`、`truncate[W]`、`void`) を
//! 扱う。両者はパーティションの意味がまったく違うため、[`PartitionKey`] で区別する。
//! 時間 transform のキーはパーティションの開始時刻であり、値 transform のキーは
//! transform を適用した結果である。
//!
//! 値 transform のソースは、identity transform では Int64 か String のカラムであり、
//! bucket / truncate / void では Int64 のカラムである。String の identity transform の
//! キーは、値そのものではなく値の UTF-8 バイト列を URL-safe base64 で表したものである。
//! 値 transform のソースのカラムは NULL を許容し、NULL の行は transform を適用せずに
//! 1 つの NULL パーティション ([`PartitionKey::Null`]) へ送る。

use alloc::format;
use alloc::string::String;

use crate::iceberg::schema::PartitionTransform;

/// パーティションを識別するキー。
///
/// 同じテーブルの中では、どれか 1 つの種類だけを使う。並び順は、時間 transform のキーが
/// 先、値 transform のキーが後である。
///
/// String の identity transform のキーは値の文字列を所有するため、この列挙子は `Copy`
/// ではない。パーティションキーを何度も使う箇所では、必要なときだけ複写する。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PartitionKey {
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
    /// 別の 1 つのパーティションへ送る。void transform の [`PartitionKey::Void`] とは
    /// 意味が違う (void は NULL でない行も含めたすべての行を 1 つにまとめる)。
    Null,
}

impl PartitionKey {
    /// 時間 transform の開始時刻を返す。時間 transform ではないキーでは `None` を返す。
    pub fn time_window(&self) -> Option<u64> {
        match self {
            Self::TimeWindow(partition_start_ms) => Some(*partition_start_ms),
            Self::Identity(_)
            | Self::StringIdentity(_)
            | Self::Bucket(_)
            | Self::Truncated(_)
            | Self::Void
            | Self::Null => None,
        }
    }

    /// identity transform の Int64 値を返す。
    ///
    /// Int64 の identity transform ではないキーでは `None` を返す。String の identity
    /// transform の値は [`PartitionKey::string_identity_value`] で取り出す。
    pub fn identity_value(&self) -> Option<i64> {
        match self {
            Self::Identity(value) => Some(*value),
            Self::TimeWindow(_)
            | Self::StringIdentity(_)
            | Self::Bucket(_)
            | Self::Truncated(_)
            | Self::Void
            | Self::Null => None,
        }
    }

    /// identity transform の String 値を返す。
    ///
    /// String の identity transform ではないキーでは `None` を返す。
    pub fn string_identity_value(&self) -> Option<&str> {
        match self {
            Self::StringIdentity(value) => Some(value),
            Self::TimeWindow(_)
            | Self::Identity(_)
            | Self::Bucket(_)
            | Self::Truncated(_)
            | Self::Void
            | Self::Null => None,
        }
    }

    /// bucket transform の値を返す。bucket transform ではないキーでは `None` を返す。
    pub fn bucket_value(&self) -> Option<u32> {
        match self {
            Self::Bucket(value) => Some(*value),
            Self::TimeWindow(_)
            | Self::Identity(_)
            | Self::StringIdentity(_)
            | Self::Truncated(_)
            | Self::Void
            | Self::Null => None,
        }
    }

    /// truncate transform の値を返す。truncate transform ではないキーでは `None` を返す。
    pub fn truncated_value(&self) -> Option<i64> {
        match self {
            Self::Truncated(value) => Some(*value),
            Self::TimeWindow(_)
            | Self::Identity(_)
            | Self::StringIdentity(_)
            | Self::Bucket(_)
            | Self::Void
            | Self::Null => None,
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

    /// 保存パスに使う、パーティションのディレクトリ名を返す。
    ///
    /// 時間 transform では開始時刻の 10 進表記、identity transform では
    /// `i64_` に続く Int64 の two's complement の 16 桁 16 進表記、String の identity
    /// transform では `s_` に続く UTF-8 バイト列の URL-safe base64 (パディングなし) で
    /// ある。bucket transform は `bucket_` に続く 10 進表記、truncate transform は
    /// `trunc_` に続く 16 桁 16 進表記、void transform は `void`、NULL パーティションは
    /// `null` である。どの表現も文字列から元の値へ一意に戻せる。
    pub(crate) fn directory_name(&self) -> String {
        match self {
            Self::TimeWindow(partition_start_ms) => format!("{partition_start_ms}"),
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

/// テーブルごとの、行をパーティションへ振り分ける方法。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    source: PartitionSource,
    transform: PartitionTransform,
}

impl PartitionSpec {
    /// 受け付けた時刻の時間 transform で分ける spec を作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self {
            source: PartitionSource::ReceivedTime,
            transform,
        }
    }

    /// ユーザーのカラムの値を使う値 transform の spec を作る。
    ///
    /// ソースのカラムの型は、テーブルを作るときにスキーマと突き合わせて検証する。
    pub fn user_column(column_index: usize, transform: PartitionTransform) -> Self {
        Self {
            source: PartitionSource::UserColumn(column_index),
            transform,
        }
    }

    /// ユーザーのカラムの値で分ける identity transform の spec を作る。
    ///
    /// ソースのカラムは Int64 か String である。Int64 の値は
    /// [`PartitionKey::Identity`]、String の値は [`PartitionKey::StringIdentity`]、NULL の
    /// 行は [`PartitionKey::Null`] になる。
    pub fn identity(column_index: usize) -> Self {
        Self::user_column(column_index, PartitionTransform::Identity)
    }

    /// ユーザーのカラムの Int64 値を N 個の bucket に分ける spec を作る。
    ///
    /// NULL の行は bucket を計算せずに [`PartitionKey::Null`] へ送る。
    pub fn bucket(column_index: usize, buckets: u32) -> Self {
        Self::user_column(column_index, PartitionTransform::Bucket(buckets))
    }

    /// ユーザーのカラムの Int64 値を幅 W で切り捨てる spec を作る。
    ///
    /// NULL の行は切り捨てずに [`PartitionKey::Null`] へ送る。
    pub fn truncate(column_index: usize, width: u32) -> Self {
        Self::user_column(column_index, PartitionTransform::Truncate(width))
    }

    /// ユーザーのカラムの Int64 値をすべて 1 つのパーティションへ送る spec を作る。
    pub fn void(column_index: usize) -> Self {
        Self::user_column(column_index, PartitionTransform::Void)
    }

    /// パーティションの値のソースを返す。
    pub fn source(&self) -> PartitionSource {
        self.source
    }

    /// Iceberg の transform を返す。
    pub fn transform(&self) -> PartitionTransform {
        self.transform
    }

    /// identity transform で分ける spec かどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.transform.is_identity()
    }

    /// ユーザーのカラムを使う値 transform で分ける spec かどうかを返す。
    pub fn uses_user_column(&self) -> bool {
        self.source != PartitionSource::ReceivedTime
    }

    /// 受け付けた時刻を使う時間 transform で分ける spec かどうかを返す。
    pub fn is_time(&self) -> bool {
        self.source == PartitionSource::ReceivedTime
    }

    /// identity transform のソースのカラムの位置を返す。時間 transform では `None` を返す。
    pub fn source_column(&self) -> Option<usize> {
        match self.source {
            PartitionSource::ReceivedTime => None,
            PartitionSource::UserColumn(index) => Some(index),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;

    use super::{PartitionKey, PartitionSpec, bucket_value, murmur3_x86_32, truncate_value};
    use crate::iceberg::schema::PartitionTransform;

    /// 時間 transform のキーは 10 進数の開始時刻になる。
    #[test]
    fn time_window_key_uses_the_decimal_start() {
        let key = PartitionKey::TimeWindow(3_600_000);
        assert_eq!(key.directory_name(), "3600000");
        assert_eq!(key.time_window(), Some(3_600_000));
        assert_eq!(key.identity_value(), None);
        assert!(!key.is_identity());
    }

    /// identity transform のキーは、負の値も含めて 16 桁の 16 進数になる。
    #[test]
    fn identity_key_uses_the_twos_complement_hex() {
        assert_eq!(
            PartitionKey::Identity(0).directory_name(),
            "i64_0000000000000000"
        );
        assert_eq!(
            PartitionKey::Identity(1).directory_name(),
            "i64_0000000000000001"
        );
        assert_eq!(
            PartitionKey::Identity(-1).directory_name(),
            "i64_ffffffffffffffff"
        );
        assert_eq!(
            PartitionKey::Identity(i64::MIN).directory_name(),
            "i64_8000000000000000"
        );
        assert_eq!(
            PartitionKey::Identity(i64::MAX).directory_name(),
            "i64_7fffffffffffffff"
        );
        assert_eq!(PartitionKey::Identity(-1).identity_value(), Some(-1));
        assert_eq!(PartitionKey::Identity(-1).time_window(), None);
        assert!(PartitionKey::Identity(-1).is_identity());
    }

    /// spec はソースと transform の組で、identity かどうかを取り違えない。
    #[test]
    fn partition_spec_distinguishes_time_and_identity() {
        let time = PartitionSpec::time(PartitionTransform::Day);
        assert!(!time.is_identity());
        assert_eq!(time.transform(), PartitionTransform::Day);
        assert_eq!(time.source_column(), None);

        let identity = PartitionSpec::identity(2);
        assert!(identity.is_identity());
        assert_eq!(identity.transform(), PartitionTransform::Identity);
        assert_eq!(identity.source_column(), Some(2));
    }

    /// 値 transform のキーは、それぞれ衝突しないディレクトリ名になる。
    #[test]
    fn value_keys_use_distinct_directory_names() {
        assert_eq!(PartitionKey::Bucket(0).directory_name(), "bucket_0");
        assert_eq!(PartitionKey::Bucket(15).directory_name(), "bucket_15");
        assert_eq!(
            PartitionKey::Bucket(u32::MAX).directory_name(),
            "bucket_4294967295"
        );
        assert_eq!(
            PartitionKey::Truncated(0).directory_name(),
            "trunc_0000000000000000"
        );
        assert_eq!(
            PartitionKey::Truncated(-10).directory_name(),
            "trunc_fffffffffffffff6"
        );
        assert_eq!(
            PartitionKey::Truncated(i64::MIN).directory_name(),
            "trunc_8000000000000000"
        );
        assert_eq!(PartitionKey::Void.directory_name(), "void");

        assert_eq!(PartitionKey::Bucket(3).bucket_value(), Some(3));
        assert_eq!(PartitionKey::Bucket(3).identity_value(), None);
        assert_eq!(PartitionKey::Truncated(-10).truncated_value(), Some(-10));
        assert_eq!(PartitionKey::Truncated(-10).time_window(), None);
        assert!(PartitionKey::Void.is_void());
        assert!(!PartitionKey::Void.is_identity());
    }

    /// NULL パーティションのキーは void transform のキーと取り違えず、ほかのキーとも衝突しない。
    #[test]
    fn null_key_is_distinct_from_the_void_key() {
        // パスの名前は `null` であり、void transform の `void` とは別のディレクトリになる
        assert_eq!(PartitionKey::Null.directory_name(), "null");
        assert!(PartitionKey::Null.is_null());
        assert!(!PartitionKey::Null.is_void());
        assert!(!PartitionKey::Null.is_identity());
        assert!(!PartitionKey::Null.is_time_window());
        assert_eq!(PartitionKey::Null.time_window(), None);
        assert_eq!(PartitionKey::Null.identity_value(), None);
        assert_eq!(PartitionKey::Null.string_identity_value(), None);
        assert_eq!(PartitionKey::Null.bucket_value(), None);
        assert_eq!(PartitionKey::Null.truncated_value(), None);
        assert!(!PartitionKey::Void.is_null());
        assert_ne!(PartitionKey::Null, PartitionKey::Void);
        // 値 transform のキーの中でも、NULL はどの値とも一致しない
        for key in [
            PartitionKey::Identity(0),
            PartitionKey::StringIdentity(String::from("null")),
            PartitionKey::Bucket(0),
            PartitionKey::Truncated(0),
            PartitionKey::TimeWindow(0),
        ] {
            assert_ne!(
                PartitionKey::Null,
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
            PartitionKey::StringIdentity(String::new()).directory_name(),
            "s_"
        );
        // ASCII は base64 の標準的な例と同じ並びになる
        assert_eq!(
            PartitionKey::StringIdentity(String::from("abc")).directory_name(),
            "s_YWJj"
        );
        // 値に `/` を含んでも、保存パスの区切りにはならない
        assert_eq!(
            PartitionKey::StringIdentity(String::from("a/b")).directory_name(),
            "s_YS9i"
        );
        // Unicode も UTF-8 のバイト列として表現する
        assert_eq!(
            PartitionKey::StringIdentity(String::from("あ")).directory_name(),
            "s_44GC"
        );
        // 0xf0 台のバイト列を含む値も、パディングなしの 3 文字になる
        assert_eq!(
            PartitionKey::StringIdentity(String::from("😀")).directory_name(),
            "s_8J-YgA"
        );
    }

    /// String の identity transform のキーは、ほかのキーと取り違えない。
    #[test]
    fn string_identity_key_is_distinguishable() {
        let key = PartitionKey::StringIdentity(String::from("1"));
        assert!(key.is_identity());
        assert!(key.is_string_identity());
        assert_eq!(key.string_identity_value(), Some("1"));
        // Int64 の identity transform とは別のキーであり、値も取り違えない
        assert_eq!(key.identity_value(), None);
        assert_eq!(PartitionKey::Identity(1).string_identity_value(), None);
        assert_ne!(key, PartitionKey::Identity(1));
        assert_eq!(key.time_window(), None);
        assert_eq!(key.bucket_value(), None);
        assert_eq!(key.truncated_value(), None);
        assert!(!key.is_void());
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
            PartitionTransform::Bucket(16)
        );
        assert_eq!(
            PartitionSpec::truncate(0, 8).transform(),
            PartitionTransform::Truncate(8)
        );
        assert_eq!(PartitionSpec::void(0).transform(), PartitionTransform::Void);
        assert!(PartitionSpec::bucket(0, 16).uses_user_column());
        assert!(PartitionSpec::truncate(0, 8).uses_user_column());
        assert!(PartitionSpec::void(0).uses_user_column());
        assert!(!PartitionSpec::time(PartitionTransform::Hour).uses_user_column());
        assert!(PartitionSpec::time(PartitionTransform::Hour).is_time());
    }
}
