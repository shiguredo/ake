//! Variant の値を Variant Binary Encoding でエンコードする。
//!
//! JSON のように行ごとに形の異なる値を、VARIANT のカラムへ書く 2 つのバイト列
//! (メタデータと値) にする。メタデータはオブジェクトのキーの辞書であり、値はその辞書の
//! 位置でキーを参照する。
//!
//! 根拠: Apache Parquet Format の VariantEncoding.md。
//! コメント中の用語 (`basic_type` / `value_header` / `is_large` など) はこの文書に従う。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::parquet::column::{ShreddedScalar, ShreddedVariant, ShreddedVariantField, VariantValue};
use crate::parquet::error::Error;
use crate::parquet::schema::{DataType, VariantShredding};

/// 受け付ける、配列とオブジェクトの入れ子の深さの上限。
///
/// エンコードは値の木を再帰してたどるため、際限なく深い入力でスタックを使い切らないよう
/// 上限を設ける。仕様は深さを制限していない。
pub const MAX_DEPTH: usize = 128;

/// `basic_type` の値 (VariantEncoding.md "Encoding types" の Variant basic types)。
const BASIC_PRIMITIVE: u8 = 0;
const BASIC_SHORT_STRING: u8 = 1;
const BASIC_OBJECT: u8 = 2;
const BASIC_ARRAY: u8 = 3;

/// プリミティブ型の ID (VariantEncoding.md "Encoding types" の Variant primitive types)。
const PRIMITIVE_NULL: u8 = 0;
const PRIMITIVE_TRUE: u8 = 1;
const PRIMITIVE_FALSE: u8 = 2;
const PRIMITIVE_INT8: u8 = 3;
const PRIMITIVE_INT16: u8 = 4;
const PRIMITIVE_INT32: u8 = 5;
const PRIMITIVE_INT64: u8 = 6;
const PRIMITIVE_DOUBLE: u8 = 7;
const PRIMITIVE_DECIMAL4: u8 = 8;
const PRIMITIVE_DECIMAL8: u8 = 9;
const PRIMITIVE_DECIMAL16: u8 = 10;
const PRIMITIVE_STRING: u8 = 16;

/// メタデータのヘッダーに書く、仕様のバージョン。
const METADATA_VERSION: u8 = 1;

/// メタデータのヘッダーの、辞書が整列済みで重複がないことを表すビット。
const METADATA_SORTED_STRINGS: u8 = 1 << 4;

/// 短い形式で書ける文字列の最大の長さ (バイト)。長さをヘッダーの 6 bit に持つ。
const SHORT_STRING_MAX_LEN: usize = 63;

/// 要素数を 1 バイトで書ける最大の要素数。これを超えると `is_large` を立てて 4 バイトで書く。
const SMALL_CONTAINER_MAX_LEN: usize = 255;

/// 10 進数の `scale` と精度 (桁数) の上限。
const DECIMAL_MAX_SCALE: u8 = 38;
const DECIMAL_MAX_PRECISION: u32 = 38;

/// 10 進数を 4 バイト / 8 バイトで書ける精度の上限 (VariantEncoding.md の Decimal table)。
const DECIMAL4_MAX_PRECISION: u32 = 9;
const DECIMAL8_MAX_PRECISION: u32 = 18;

/// エンコードする前の Variant の値。
///
/// JSON の値に対応する種類だけを持つ。
#[derive(Debug, Clone, PartialEq)]
pub enum Variant {
    /// null。
    Null,
    /// 真偽値。
    Boolean(bool),
    /// 符号付き 64 bit に収まる整数。値が収まる最小の幅で保存する。
    Integer(i64),
    /// 10 進数。値は `unscaled × 10^(-scale)` である。
    ///
    /// 符号付き 64 bit に収まらない整数は、`scale` を 0 にして表す。
    /// `scale` は 38 以下、`unscaled` の絶対値は 10 進数で 38 桁以下でなければならない。
    Decimal {
        /// 小数点を取り除いた整数。
        unscaled: i128,
        /// 小数点以下の桁数。
        scale: u8,
    },
    /// 64 bit 浮動小数点数。
    Double(f64),
    /// UTF-8 文字列。
    String(String),
    /// 値の並び。
    Array(Vec<Variant>),
    /// キーと値の組の並び。
    ///
    /// 並びの順序は保存されない (エンコードするとキーの順に並ぶ)。
    /// 同じキーを 2 つ以上含んではならない。
    Object(Vec<(String, Variant)>),
}

/// Variant の値をエンコードする。
///
/// メタデータの辞書には、値に現れるすべてのキーを、符号なしバイト列の辞書順に重複なく並べる。
///
/// 以下の場合はエラーを返す。
///
/// - オブジェクトが同じキーを 2 つ以上持っている ([`Error::DuplicateVariantKey`])
/// - 配列とオブジェクトの入れ子が [`MAX_DEPTH`] を超えている ([`Error::VariantTooDeep`])
/// - 10 進数が表現できる範囲を超えている ([`Error::VariantDecimalOutOfRange`])
/// - 文字列・配列・オブジェクト・辞書の大きさが 32 bit に収まらない ([`Error::VariantTooLarge`])
pub fn encode(value: &Variant) -> Result<VariantValue, Error> {
    let dictionary = collect_dictionary(value)?;

    let metadata = encode_metadata(&dictionary)?;
    let mut encoded = Vec::new();
    encode_value(value, &dictionary, &mut encoded)?;
    Ok(VariantValue::from_encoded(metadata, encoded))
}

/// Variant の値を、Shredding の定義に従って `value` と `typed_value` に分けてエンコードする。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding" と "Objects"。
///
/// トップレベルのオブジェクトのフィールドのうち、`shredding` に並べたものだけを
/// `typed_value` へ切り出す。次の場合は、仕様に従って次のように書く。
///
/// - 値がオブジェクトではない: `typed_value` を書かず、`value` に全体を書く
/// - フィールドがない: フィールドの `value` と `typed_value` のどちらも NULL にする
/// - フィールドの値が `null`: フィールドの `value` に Variant の null を書く
/// - フィールドの値の型が `typed_value` の型と一致する: `typed_value` に書く
/// - フィールドの値の型が一致しない: フィールドの `value` に Variant として書く
///
/// `typed_value` へ切り出したフィールドは、トップレベルの `value` には書かない。
/// オブジェクトのフィールドがすべて Shredding された場合は、トップレベルの `value` が
/// NULL になる。
///
/// 返す値は、渡した `shredding` の定義を保持する。エンコーダーはバッチを追加するときに、
/// 値が持つ定義とスキーマの定義が、フィールドの数・名前・型・順序のすべてで一致するかを
/// 確かめる。
///
/// エラーを返す条件は [`encode`] と同じである。
pub fn encode_shredded(
    value: &Variant,
    shredding: &VariantShredding,
) -> Result<VariantValue, Error> {
    let dictionary = collect_dictionary(value)?;
    let metadata = encode_metadata(&dictionary)?;

    // オブジェクト以外の値は Shredding できない。`typed_value` を書かず、`value` に全体を書く
    let Variant::Object(fields) = value else {
        let mut encoded = Vec::new();
        encode_value(value, &dictionary, &mut encoded)?;
        return Ok(VariantValue::from_shredded(
            metadata,
            encoded,
            ShreddedVariant::NotObject,
        ));
    };

    // フィールド ID とオフセットはキーの辞書順に並べるため、ここでもキーの順に並べる。
    // キーの重複は、エンコードする前に拒否する
    let entries = sorted_object_entries(fields, &dictionary)?;

    // フィールドの値は 1 回だけエンコードする。全体の値、Shredding しなかったフィールドを
    // 集めた値、型が一致しなかったフィールドの値は、どれも同じ辞書を参照する同じバイト列で
    // あるため、ここでエンコードしたバイト列を使い回す
    let mut body = Vec::new();
    let mut offsets = Vec::with_capacity(entries.len() + 1);
    for (_, field) in &entries {
        offsets.push(body.len());
        encode_value(field, &dictionary, &mut body)?;
    }
    offsets.push(body.len());
    let mut encoded = object_header(entries.iter().map(|entry| entry.0), &offsets)?;
    encoded.extend_from_slice(&body);

    // Shredding の定義と同じ順に、フィールドごとの値を並べる
    let shredded_fields = shredding.fields();
    let mut shredded: Vec<Option<ShreddedVariantField>> = alloc::vec![None; shredded_fields.len()];
    // Shredding しないフィールドは、辞書の位置と、エンコード済みの値を順に集める
    let mut remainder_ids = Vec::with_capacity(entries.len());
    let mut remainder_offsets = Vec::with_capacity(entries.len() + 1);
    let mut remainder_body = Vec::new();
    for (position, (field_id, field)) in entries.iter().enumerate() {
        let key = dictionary[*field_id];
        let field_bytes = &body[offsets[position]..offsets[position + 1]];
        let Some(index) = shredded_fields
            .iter()
            .position(|shredded_field| shredded_field.name() == key)
        else {
            remainder_ids.push(*field_id);
            remainder_offsets.push(remainder_body.len());
            remainder_body.extend_from_slice(field_bytes);
            continue;
        };
        let data_type = shredded_fields[index].data_type();
        let values = match field {
            // フィールドは存在するが値が null である。`value` に Variant の null を書く
            Variant::Null => ShreddedVariantField {
                value: Some(alloc::vec![primitive_header(PRIMITIVE_NULL)]),
                typed_value: None,
            },
            // 型が一致すれば `typed_value` に、一致しなければ `value` に Variant として書く
            field => match shredded_scalar(data_type, field) {
                Some(scalar) => ShreddedVariantField {
                    value: None,
                    typed_value: Some(scalar),
                },
                None => ShreddedVariantField {
                    value: Some(field_bytes.to_vec()),
                    typed_value: None,
                },
            },
        };
        shredded[index] = Some(values);
    }
    // 値がないフィールドは、`value` と `typed_value` のどちらも NULL にする
    let fields = shredded
        .into_iter()
        .map(|field| {
            field.unwrap_or(ShreddedVariantField {
                value: None,
                typed_value: None,
            })
        })
        .collect();

    // 残ったフィールドは、トップレベルの `value` に部分的に Shredding したオブジェクトとして
    // 書く。フィールドが 1 つも残らない場合は `value` を NULL にする
    let object = if remainder_ids.is_empty() {
        None
    } else {
        remainder_offsets.push(remainder_body.len());
        let mut bytes = object_header(remainder_ids.iter().copied(), &remainder_offsets)?;
        bytes.extend_from_slice(&remainder_body);
        Some(bytes)
    };
    Ok(VariantValue::from_shredded(
        metadata,
        encoded,
        ShreddedVariant::Object {
            // エンコードに使った定義を値に持たせる。バッチを追加するときに、
            // スキーマの定義と一致するかを確かめるために使う
            shredding: shredding.clone(),
            object,
            fields,
        },
    ))
}

/// Shredding する型と Variant の値の型が一致すれば、`typed_value` に書く値を返す。
///
/// 型が一致しない場合は `None` を返す。Variant の整数は幅によらずこの表現に収まるため、
/// int8 から int64 までの幅は同じ型として扱う。整数と浮動小数点数は区別する。
fn shredded_scalar(data_type: DataType, value: &Variant) -> Option<ShreddedScalar> {
    match (data_type, value) {
        (DataType::Boolean, Variant::Boolean(value)) => Some(ShreddedScalar::Boolean(*value)),
        (DataType::Int64, Variant::Integer(value)) => Some(ShreddedScalar::Int64(*value)),
        (DataType::Float64, Variant::Double(value)) => Some(ShreddedScalar::Float64(*value)),
        (DataType::String, Variant::String(value)) => Some(ShreddedScalar::String(value.clone())),
        _ => None,
    }
}

/// 集めたキーの重複を取り除き始める、キーの数の初期値。
const KEY_COMPACTION_INITIAL_LEN: usize = 1024;

/// 値に現れるキーを集める入れ物。
///
/// キーを並びへ足していき、最後に整列して重複を取り除く。同じキーを持つオブジェクトが
/// 大量に並んだ値でも使用するメモリが膨らまないよう、並びが一定の長さに達するたびに
/// 整列して重複を取り除く。次に取り除く長さは、残ったキーの数の 2 倍にするため、
/// 使用するメモリは重複を除いたキーの数に比例し、整列の手間は全体でならされる。
struct KeyCollector<'a> {
    /// 集めたキー。重複を含みうる。
    keys: Vec<&'a str>,
    /// 並びがこの長さに達したら、整列して重複を取り除く。
    compact_at: usize,
}

impl<'a> KeyCollector<'a> {
    /// 空の入れ物を作る。
    fn new() -> Self {
        Self {
            keys: Vec::new(),
            compact_at: KEY_COMPACTION_INITIAL_LEN,
        }
    }

    /// キーを 1 つ足す。
    fn push(&mut self, key: &'a str) {
        self.keys.push(key);
        if self.keys.len() >= self.compact_at {
            self.compact();
            self.compact_at = self
                .keys
                .len()
                .saturating_mul(2)
                .max(KEY_COMPACTION_INITIAL_LEN);
        }
    }

    /// 整列して重複を取り除く。
    fn compact(&mut self) {
        // str の順序は、符号なしバイト列の辞書順である
        self.keys.sort_unstable();
        self.keys.dedup();
    }

    /// 符号なしバイト列の辞書順に、重複なく並べたキーを返す。
    fn into_dictionary(mut self) -> Vec<&'a str> {
        self.compact();
        self.keys
    }
}

/// 値に現れるすべてのキーを、符号なしバイト列の辞書順に重複なく並べた辞書を作る。
///
/// 入れ子の深さもここで確かめる。
fn collect_dictionary(value: &Variant) -> Result<Vec<&str>, Error> {
    let mut keys = KeyCollector::new();
    collect_keys(value, 0, &mut keys)?;
    Ok(keys.into_dictionary())
}

/// 値に現れるすべてのキーを集める。入れ子の深さもここで確かめる。
///
/// `depth` は、この値を囲んでいる配列とオブジェクトの数である。
fn collect_keys<'a>(
    value: &'a Variant,
    depth: usize,
    keys: &mut KeyCollector<'a>,
) -> Result<(), Error> {
    match value {
        Variant::Null
        | Variant::Boolean(_)
        | Variant::Integer(_)
        | Variant::Decimal { .. }
        | Variant::Double(_)
        | Variant::String(_) => Ok(()),
        Variant::Array(elements) => {
            if depth >= MAX_DEPTH {
                return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
            }
            for element in elements {
                collect_keys(element, depth + 1, keys)?;
            }
            Ok(())
        }
        Variant::Object(fields) => {
            if depth >= MAX_DEPTH {
                return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
            }
            for (key, field) in fields {
                keys.push(key);
                collect_keys(field, depth + 1, keys)?;
            }
            Ok(())
        }
    }
}

/// 整列済みで重複のない辞書から、メタデータをエンコードする。
///
/// ヘッダー、辞書の要素数、`要素数 + 1` 個のオフセット、キーのバイト列の順に並べる。
/// 要素数とオフセットは、最大の値が収まる最小のバイト数 (1 から 4) で書く。
fn encode_metadata(dictionary: &[&str]) -> Result<Vec<u8>, Error> {
    let total_len: usize = dictionary.iter().map(|key| key.len()).sum();
    let offset_size = unsigned_size(total_len.max(dictionary.len()))?;

    // ヘッダー、要素数、`要素数 + 1` 個のオフセット、キーのバイト列の大きさを先に確保する
    let mut out = Vec::with_capacity(1 + offset_size * (dictionary.len() + 2) + total_len);
    out.push(METADATA_VERSION | METADATA_SORTED_STRINGS | ((offset_size as u8 - 1) << 6));
    write_unsigned(&mut out, dictionary.len(), offset_size);
    let mut offset = 0;
    write_unsigned(&mut out, offset, offset_size);
    for key in dictionary {
        offset += key.len();
        write_unsigned(&mut out, offset, offset_size);
    }
    for key in dictionary {
        out.extend_from_slice(key.as_bytes());
    }
    Ok(out)
}

/// 値をエンコードし、`out` の末尾へ追記する。
///
/// `dictionary` は、値に現れるすべてのキーを含む整列済みの辞書でなければならない。
/// 入れ子の深さは [`collect_keys`] で確かめ済みであることを前提とする。
fn encode_value(value: &Variant, dictionary: &[&str], out: &mut Vec<u8>) -> Result<(), Error> {
    match value {
        Variant::Null => out.push(primitive_header(PRIMITIVE_NULL)),
        Variant::Boolean(true) => out.push(primitive_header(PRIMITIVE_TRUE)),
        Variant::Boolean(false) => out.push(primitive_header(PRIMITIVE_FALSE)),
        Variant::Integer(value) => encode_integer(*value, out),
        Variant::Decimal { unscaled, scale } => encode_decimal(*unscaled, *scale, out)?,
        Variant::Double(value) => {
            out.push(primitive_header(PRIMITIVE_DOUBLE));
            out.extend_from_slice(&value.to_le_bytes());
        }
        Variant::String(value) => encode_string(value, out)?,
        Variant::Array(elements) => {
            // 要素を `out` の末尾へ順に書き、要素ごとの開始位置を控える。ヘッダーの大きさは
            // 要素をすべて書くまで決まらないため、書き終えてから要素の前へ差し込む
            let body_start = out.len();
            let mut offsets = Vec::with_capacity(elements.len() + 1);
            for element in elements {
                offsets.push(out.len() - body_start);
                encode_value(element, dictionary, out)?;
            }
            let body_len = out.len() - body_start;
            offsets.push(body_len);

            let offset_size = unsigned_size(body_len)?;
            let is_large = elements.len() > SMALL_CONTAINER_MAX_LEN;
            // array_header: (is_large << 2 | field_offset_size_minus_one)
            let array_header = (u8::from(is_large) << 2) | (offset_size as u8 - 1);
            let mut header =
                Vec::with_capacity(container_len_size(is_large) + 1 + offsets.len() * offset_size);
            header.push((array_header << 2) | BASIC_ARRAY);
            write_len(&mut header, elements.len(), is_large)?;
            for offset in offsets {
                write_unsigned(&mut header, offset, offset_size);
            }
            out.splice(body_start..body_start, header);
        }
        Variant::Object(fields) => {
            let entries = sorted_object_entries(fields, dictionary)?;
            encode_object(&entries, dictionary, out)?;
        }
    }
    Ok(())
}

/// 配列またはオブジェクトの要素数を書くバイト数を返す。
///
/// `is_large` なら 4 バイト、そうでなければ 1 バイトである ([`write_len`] と対応する)。
fn container_len_size(is_large: bool) -> usize {
    if is_large { 4 } else { 1 }
}

/// オブジェクトのフィールドを、辞書の位置と値の組にして、辞書の位置の順に並べる。
///
/// 辞書は整列済みで重複がないため、辞書の位置の順はキーの辞書順と同じである。
/// キーの文字列を比べ直さずに、整数の比較だけで並べられる。
///
/// 同じキーを 2 つ以上持つ場合は [`Error::DuplicateVariantKey`] を返す。
///
/// # Panics
///
/// `dictionary` がオブジェクトのキーを含まない場合はパニックする。辞書は同じ値から
/// [`collect_dictionary`] で作るため、そのような辞書は渡されない。
fn sorted_object_entries<'a>(
    fields: &'a [(String, Variant)],
    dictionary: &[&str],
) -> Result<Vec<(usize, &'a Variant)>, Error> {
    let mut entries = Vec::with_capacity(fields.len());
    for (key, field) in fields {
        let field_id = dictionary
            .binary_search(&key.as_str())
            .expect("never fails: the dictionary contains every key of the value");
        entries.push((field_id, field));
    }
    // 同じキーは拒否するため、並べ替えが安定である必要はない
    entries.sort_unstable_by_key(|entry| entry.0);
    if let Some(pair) = entries.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(Error::DuplicateVariantKey {
            key: dictionary[pair[0].0].to_string(),
        });
    }
    Ok(entries)
}

/// オブジェクトをエンコードし、`out` の末尾へ追記する。
///
/// `entries` は、フィールドの辞書の位置と値の組を、辞書の位置の昇順に重複なく並べたもので
/// なければならない ([`sorted_object_entries`] が返す並び、またはその一部)。
fn encode_object(
    entries: &[(usize, &Variant)],
    dictionary: &[&str],
    out: &mut Vec<u8>,
) -> Result<(), Error> {
    // フィールド ID とオフセットは、キーの辞書順に並べなければならない。
    // 値もその順に書くため、オフセットは昇順になる。
    // 値を `out` の末尾へ順に書き、値ごとの開始位置を控える。ヘッダーの大きさは値を
    // すべて書くまで決まらないため、書き終えてから値の前へ差し込む
    let body_start = out.len();
    let mut offsets = Vec::with_capacity(entries.len() + 1);
    for (_, field) in entries {
        offsets.push(out.len() - body_start);
        encode_value(field, dictionary, out)?;
    }
    let body_len = out.len() - body_start;
    offsets.push(body_len);

    let header = object_header(entries.iter().map(|entry| entry.0), &offsets)?;
    out.splice(body_start..body_start, header);
    Ok(())
}

/// オブジェクトのヘッダー (`value_metadata`、要素数、フィールド ID、オフセット) を作る。
///
/// `field_ids` は、フィールドの辞書の位置を昇順に重複なく並べたものである。`offsets` は、
/// フィールドの値の開始位置を同じ順に並べ、末尾に値の並び全体の長さを足したもので
/// あり、長さは `field_ids` より 1 つ多い。返したヘッダーの直後に値の並びを置くと、
/// オブジェクトのエンコードになる。
fn object_header(
    field_ids: impl DoubleEndedIterator<Item = usize> + ExactSizeIterator + Clone,
    offsets: &[usize],
) -> Result<Vec<u8>, Error> {
    let count = field_ids.len();
    // 辞書の位置は昇順に並ぶため、最後のフィールド ID が最大である
    let field_id_size = unsigned_size(field_ids.clone().next_back().unwrap_or(0))?;
    let offset_size = unsigned_size(offsets.last().copied().unwrap_or(0))?;
    let is_large = count > SMALL_CONTAINER_MAX_LEN;
    // object_header: (is_large << 4 | field_id_size_minus_one << 2
    //                 | field_offset_size_minus_one)
    let object_header =
        (u8::from(is_large) << 4) | ((field_id_size as u8 - 1) << 2) | (offset_size as u8 - 1);
    let mut header = Vec::with_capacity(
        container_len_size(is_large) + 1 + count * field_id_size + offsets.len() * offset_size,
    );
    header.push((object_header << 2) | BASIC_OBJECT);
    write_len(&mut header, count, is_large)?;
    for field_id in field_ids {
        write_unsigned(&mut header, field_id, field_id_size);
    }
    for offset in offsets {
        write_unsigned(&mut header, *offset, offset_size);
    }
    Ok(header)
}

/// 整数を、値が収まる最小の幅のプリミティブ型でエンコードする。
///
/// 幅の違う整数は同じ値として扱われる (VariantEncoding.md の Equivalence Class)。
fn encode_integer(value: i64, out: &mut Vec<u8>) {
    if let Ok(value) = i8::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT8));
        out.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = i16::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT16));
        out.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = i32::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT32));
        out.extend_from_slice(&value.to_le_bytes());
    } else {
        out.push(primitive_header(PRIMITIVE_INT64));
        out.extend_from_slice(&value.to_le_bytes());
    }
}

/// 10 進数を、精度に応じた幅のプリミティブ型でエンコードする。
///
/// `scale` の 1 バイトに続けて、`unscaled` をリトルエンディアンで書く。
/// 精度が 9 桁以下なら 4 バイト、18 桁以下なら 8 バイト、38 桁以下なら 16 バイトである。
///
/// 精度には、`unscaled` の桁数と `scale` の大きいほうを使う。対応する Parquet の DECIMAL 型は
/// `scale` が精度を超えることを許さないため、桁数だけで幅を選ぶと、`0.0000000001` のように
/// 小数点以下の桁数が多い値を Reader が拒否する。
fn encode_decimal(unscaled: i128, scale: u8, out: &mut Vec<u8>) -> Result<(), Error> {
    // 絶対値の桁数。0 は 1 桁として数える
    let digits = unscaled
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |log| log + 1);
    if scale > DECIMAL_MAX_SCALE || digits > DECIMAL_MAX_PRECISION {
        return Err(Error::VariantDecimalOutOfRange { scale });
    }
    let precision = digits.max(u32::from(scale));
    if precision <= DECIMAL4_MAX_PRECISION {
        let unscaled =
            i32::try_from(unscaled).expect("never fails: a value of at most 9 digits fits in i32");
        out.push(primitive_header(PRIMITIVE_DECIMAL4));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    } else if precision <= DECIMAL8_MAX_PRECISION {
        let unscaled =
            i64::try_from(unscaled).expect("never fails: a value of at most 18 digits fits in i64");
        out.push(primitive_header(PRIMITIVE_DECIMAL8));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    } else {
        out.push(primitive_header(PRIMITIVE_DECIMAL16));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    }
    Ok(())
}

/// 文字列をエンコードする。
///
/// 63 バイト以下なら、長さをヘッダーに持つ短い形式にする。それより長い場合は、
/// リトルエンディアン 4 バイトの長さに続けてバイト列を書く。
fn encode_string(value: &str, out: &mut Vec<u8>) -> Result<(), Error> {
    if value.len() <= SHORT_STRING_MAX_LEN {
        out.push(((value.len() as u8) << 2) | BASIC_SHORT_STRING);
    } else {
        let len =
            u32::try_from(value.len()).map_err(|_| Error::VariantTooLarge { size: value.len() })?;
        out.push(primitive_header(PRIMITIVE_STRING));
        out.extend_from_slice(&len.to_le_bytes());
    }
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

/// プリミティブ型の `value_metadata` (プリミティブ型の ID と基本型 0) を返す。
fn primitive_header(primitive_type: u8) -> u8 {
    (primitive_type << 2) | BASIC_PRIMITIVE
}

/// 配列またはオブジェクトの要素数を書く。`is_large` なら 4 バイト、そうでなければ 1 バイトである。
fn write_len(out: &mut Vec<u8>, len: usize, is_large: bool) -> Result<(), Error> {
    if is_large {
        let len = u32::try_from(len).map_err(|_| Error::VariantTooLarge { size: len })?;
        out.extend_from_slice(&len.to_le_bytes());
    } else {
        // is_large でない場合、要素数は 255 以下である
        out.push(len as u8);
    }
    Ok(())
}

/// 符号なし整数を書くのに必要な最小のバイト数 (1 から 4) を返す。
///
/// 32 bit に収まらない場合は [`Error::VariantTooLarge`] を返す。
fn unsigned_size(value: usize) -> Result<usize, Error> {
    match value {
        0..=0xFF => Ok(1),
        0x100..=0xFFFF => Ok(2),
        0x1_0000..=0xFF_FFFF => Ok(3),
        _ if u32::try_from(value).is_ok() => Ok(4),
        _ => Err(Error::VariantTooLarge { size: value }),
    }
}

/// 符号なし整数を、リトルエンディアンの `size` バイトで書く。
///
/// `value` は `size` バイトに収まっていなければならない ([`unsigned_size`] で求めた大きさを渡す)。
fn write_unsigned(out: &mut Vec<u8>, value: usize, size: usize) {
    out.extend_from_slice(&(value as u64).to_le_bytes()[..size]);
}

/// Variant Binary Encoding のバイト列を、値に戻す。
///
/// `metadata` は Parquet の VARIANT の metadata のカラム、`value` は value のカラムの
/// 1 行分のバイト列である。形式が正しくない場合は [`Error::InvalidFile`] を返す。
pub fn decode(metadata: &[u8], value: &[u8]) -> Result<Variant, Error> {
    let dictionary = decode_dictionary(metadata)?;
    decode_with_dictionary(&dictionary, value)
}

/// 読み出し済みのキーの辞書を使って、Variant Binary Encoding の値のバイト列を値に戻す。
///
/// `dictionary` は、同じ行の metadata から [`decode_dictionary`] で読んだ辞書である。
/// 同じ metadata を参照する値をいくつも読むときに、辞書を読み直さずに済ませるために使う。
/// 形式が正しくない場合は [`Error::InvalidFile`] を返す。
pub(crate) fn decode_with_dictionary(dictionary: &[&str], value: &[u8]) -> Result<Variant, Error> {
    let mut position = 0;
    let decoded = decode_value(value, &mut position, dictionary, 0)?;
    if position != value.len() {
        return Err(invalid("variant value has trailing bytes"));
    }
    Ok(decoded)
}

/// Variant のバイト列が正しくないことを表すエラーを返す。
fn invalid(reason: &'static str) -> Error {
    Error::InvalidFile { reason }
}

/// バイト列から `size` バイトを切り出し、位置を進める。
fn read_bytes<'a>(bytes: &'a [u8], position: &mut usize, size: usize) -> Result<&'a [u8], Error> {
    let end = position
        .checked_add(size)
        .ok_or_else(|| invalid("variant size overflows"))?;
    if end > bytes.len() {
        return Err(invalid("variant bytes are truncated"));
    }
    let slice = &bytes[*position..end];
    *position = end;
    Ok(slice)
}

/// リトルエンディアンの符号なし整数を読む。`size` は 1 から 4 である。
fn read_unsigned(bytes: &[u8], position: &mut usize, size: usize) -> Result<usize, Error> {
    if !(1..=4).contains(&size) {
        return Err(invalid("invalid variant integer size"));
    }
    let slice = read_bytes(bytes, position, size)?;
    let mut value = 0usize;
    for (index, byte) in slice.iter().enumerate() {
        value |= usize::from(*byte) << (index * 8);
    }
    Ok(value)
}

/// リトルエンディアンの固定幅のバイト列を読む。
fn read_fixed<const N: usize>(bytes: &[u8], position: &mut usize) -> Result<[u8; N], Error> {
    let slice = read_bytes(bytes, position, N)?;
    let mut value = [0u8; N];
    value.copy_from_slice(slice);
    Ok(value)
}

/// メタデータから、キーの辞書を読む。
///
/// ヘッダー、辞書の要素数、`要素数 + 1` 個のオフセット、キーのバイト列の順に並ぶ。
/// 返すキーは `metadata` のバイト列を指す。キーごとに文字列を確保しないためである。
/// 形式が正しくない場合は [`Error::InvalidFile`] を返す。
pub(crate) fn decode_dictionary(metadata: &[u8]) -> Result<Vec<&str>, Error> {
    let mut position = 0;
    let header = read_unsigned(metadata, &mut position, 1)?;
    if header & 0x0F != usize::from(METADATA_VERSION) {
        return Err(invalid("unsupported variant metadata version"));
    }
    let offset_size = ((header >> 6) & 0x03) + 1;
    let count = read_unsigned(metadata, &mut position, offset_size)?;
    // 要素数とオフセットだけで、残りのバイト数を超えてしまう場合は壊れている
    let needed = count
        .checked_mul(offset_size)
        .and_then(|value| value.checked_add(offset_size))
        .ok_or_else(|| invalid("variant dictionary size overflows"))?;
    if needed > metadata.len() - position {
        return Err(invalid("variant dictionary is truncated"));
    }
    let mut offsets = Vec::with_capacity(count + 1);
    for _ in 0..=count {
        offsets.push(read_unsigned(metadata, &mut position, offset_size)?);
    }
    let data_length = metadata.len() - position;
    if offsets.last().copied() != Some(data_length) {
        return Err(invalid("invalid variant dictionary offsets"));
    }
    let mut previous = 0;
    for offset in &offsets {
        if *offset < previous {
            return Err(invalid("invalid variant dictionary offsets"));
        }
        previous = *offset;
    }
    let data = &metadata[position..];
    let mut keys = Vec::with_capacity(count);
    for index in 0..count {
        let start = offsets[index];
        let end = offsets[index + 1];
        let bytes = data
            .get(start..end)
            .ok_or_else(|| invalid("invalid variant dictionary offsets"))?;
        let key = core::str::from_utf8(bytes)
            .map_err(|_| invalid("variant dictionary key is not UTF-8"))?;
        keys.push(key);
    }
    Ok(keys)
}

/// 値を 1 つ読み、位置を進める。
fn decode_value(
    bytes: &[u8],
    position: &mut usize,
    dictionary: &[&str],
    depth: usize,
) -> Result<Variant, Error> {
    let header = read_unsigned(bytes, position, 1)?;
    let basic_type = header & 0x03;
    let header = header >> 2;
    match basic_type {
        0 => decode_primitive(bytes, position, header),
        1 => {
            let value = read_bytes(bytes, position, header)?;
            let text =
                core::str::from_utf8(value).map_err(|_| invalid("variant string is not UTF-8"))?;
            Ok(Variant::String(text.to_string()))
        }
        2 => decode_object(bytes, position, header, dictionary, depth),
        3 => decode_array(bytes, position, header, dictionary, depth),
        _ => Err(invalid("unsupported variant basic type")),
    }
}

/// プリミティブ型の値を読む。
fn decode_primitive(bytes: &[u8], position: &mut usize, header: usize) -> Result<Variant, Error> {
    match header {
        0 => Ok(Variant::Null),
        1 => Ok(Variant::Boolean(true)),
        2 => Ok(Variant::Boolean(false)),
        3 => Ok(Variant::Integer(i64::from(i8::from_le_bytes(
            read_fixed::<1>(bytes, position)?,
        )))),
        4 => Ok(Variant::Integer(i64::from(i16::from_le_bytes(
            read_fixed::<2>(bytes, position)?,
        )))),
        5 => Ok(Variant::Integer(i64::from(i32::from_le_bytes(
            read_fixed::<4>(bytes, position)?,
        )))),
        6 => Ok(Variant::Integer(i64::from_le_bytes(read_fixed::<8>(
            bytes, position,
        )?))),
        7 => Ok(Variant::Double(f64::from_le_bytes(read_fixed::<8>(
            bytes, position,
        )?))),
        8 => {
            let scale = read_unsigned(bytes, position, 1)? as u8;
            let unscaled = i32::from_le_bytes(read_fixed::<4>(bytes, position)?);
            Ok(Variant::Decimal {
                unscaled: i128::from(unscaled),
                scale,
            })
        }
        9 => {
            let scale = read_unsigned(bytes, position, 1)? as u8;
            let unscaled = i64::from_le_bytes(read_fixed::<8>(bytes, position)?);
            Ok(Variant::Decimal {
                unscaled: i128::from(unscaled),
                scale,
            })
        }
        10 => {
            let scale = read_unsigned(bytes, position, 1)? as u8;
            let unscaled = i128::from_le_bytes(read_fixed::<16>(bytes, position)?);
            Ok(Variant::Decimal { unscaled, scale })
        }
        16 => {
            let length = read_unsigned(bytes, position, 4)?;
            let value = read_bytes(bytes, position, length)?;
            let text =
                core::str::from_utf8(value).map_err(|_| invalid("variant string is not UTF-8"))?;
            Ok(Variant::String(text.to_string()))
        }
        _ => Err(invalid("unsupported variant primitive type")),
    }
}

/// 要素数を読む。`is_large` なら 4 バイト、そうでなければ 1 バイトである。
fn read_count(bytes: &[u8], position: &mut usize, is_large: bool) -> Result<usize, Error> {
    read_unsigned(bytes, position, if is_large { 4 } else { 1 })
}

/// 配列の field_offset の並びを読み、先頭からの相対位置として検証する。
///
/// 配列の値は順に並ぶため、offset は単調増加でなければならない。
fn read_offsets(
    bytes: &[u8],
    position: &mut usize,
    count: usize,
    offset_size: usize,
) -> Result<Vec<usize>, Error> {
    let needed = count
        .checked_mul(offset_size)
        .and_then(|value| value.checked_add(offset_size))
        .ok_or_else(|| invalid("variant container size overflows"))?;
    if needed > bytes.len() - *position {
        return Err(invalid("variant container is truncated"));
    }
    let mut offsets = Vec::with_capacity(count + 1);
    for _ in 0..=count {
        offsets.push(read_unsigned(bytes, position, offset_size)?);
    }
    // 最後の offset が本体の長さである。オブジェクトの非単調な offset から値を読む
    // 場合、値の後ろに別の値が続くため、本体より入力の残りが長くてもよい
    let body_length = offsets.last().copied().unwrap_or(0);
    if body_length > bytes.len() - *position {
        return Err(invalid("variant container is truncated"));
    }
    // 先頭の要素は本体の先頭から始まる
    if offsets.first().copied() != Some(0) {
        return Err(invalid("invalid variant container offsets"));
    }
    let mut previous = 0;
    for offset in &offsets {
        if *offset < previous {
            return Err(invalid("invalid variant container offsets"));
        }
        previous = *offset;
    }
    Ok(offsets)
}

/// オブジェクトのフィールドの offset を読み、値の並びの範囲を検証する。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md "Object field ID order and uniqueness"。
/// オブジェクトの field_id と field_offset は、対応するフィールド名の辞書順に並ぶが、
/// 値そのものは任意の順序で置けるため、field_offset は単調に増加しない。最後の
/// offset は値の並び全体の長さであり、個々の値の開始位置はその範囲に収まらなければ
/// ならない。値どうしの重なりと隙間は、呼び出し側で値ごとの長さを確かめて拒否する。
fn read_object_offsets(
    bytes: &[u8],
    position: &mut usize,
    count: usize,
    offset_size: usize,
) -> Result<Vec<usize>, Error> {
    let needed = count
        .checked_mul(offset_size)
        .and_then(|value| value.checked_add(offset_size))
        .ok_or_else(|| invalid("variant object size overflows"))?;
    if needed > bytes.len() - *position {
        return Err(invalid("variant object is truncated"));
    }
    let mut offsets = Vec::with_capacity(count + 1);
    for _ in 0..=count {
        offsets.push(read_unsigned(bytes, position, offset_size)?);
    }
    // 最後の offset が値の並びの長さである。親のオブジェクトから読む場合は、
    // 値の後ろに別のフィールドの値が続くため、入力の残りが長くてもよい
    let body_length = offsets.last().copied().unwrap_or(0);
    if body_length > bytes.len() - *position {
        return Err(invalid("variant object is truncated"));
    }
    // 個々の値の開始位置が、値の並びの範囲を超えないことを確かめる
    if offsets.iter().any(|offset| *offset > body_length) {
        return Err(invalid("invalid variant object offsets"));
    }
    Ok(offsets)
}

/// オブジェクトの値を読む。
fn decode_object(
    bytes: &[u8],
    position: &mut usize,
    header: usize,
    dictionary: &[&str],
    depth: usize,
) -> Result<Variant, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
    }
    let is_large = (header >> 4) & 1 != 0;
    let field_id_size = ((header >> 2) & 0x03) + 1;
    let offset_size = (header & 0x03) + 1;
    let count = read_count(bytes, position, is_large)?;
    let needed = count
        .checked_mul(field_id_size)
        .ok_or_else(|| invalid("variant object size overflows"))?;
    if needed > bytes.len() - *position {
        return Err(invalid("variant object is truncated"));
    }
    let mut field_ids = Vec::with_capacity(count);
    for _ in 0..count {
        field_ids.push(read_unsigned(bytes, position, field_id_size)?);
    }
    let offsets = read_object_offsets(bytes, position, count, offset_size)?;
    let body_start = *position;
    let body_length = offsets.last().copied().unwrap_or(0);
    let body = &bytes[body_start..body_start + body_length];
    let mut fields = Vec::with_capacity(count);
    let mut ranges = Vec::with_capacity(count);
    for index in 0..count {
        let field_id = field_ids[index];
        let key = dictionary
            .get(field_id)
            .ok_or_else(|| invalid("variant field ID is out of range"))?;
        // offset は単調とは限らないため、開始位置から値の終わりまでを個別に読み取る
        let start = offsets[index];
        let mut inner = 0;
        let value = decode_value(&body[start..], &mut inner, dictionary, depth + 1)?;
        ranges.push((start, start + inner));
        fields.push((key.to_string(), value));
    }
    // 値の範囲が重なったり、値の並びに隙間や余りがあったりしないかを確かめる
    ranges.sort_unstable_by_key(|range| range.0);
    let mut expected = 0;
    for (start, end) in ranges {
        if start != expected || end <= start || end > body_length {
            return Err(invalid("invalid variant object offsets"));
        }
        expected = end;
    }
    if expected != body_length {
        return Err(invalid("invalid variant object offsets"));
    }
    // 辞書に同じキーが複数ある場合は、オブジェクトのキーが重複する
    if fields.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid("variant object keys are duplicated"));
    }
    // 本体をすべて読んだため、位置を本体の末尾へ進める
    *position = body_start + body_length;
    Ok(Variant::Object(fields))
}

/// 配列の値を読む。
fn decode_array(
    bytes: &[u8],
    position: &mut usize,
    header: usize,
    dictionary: &[&str],
    depth: usize,
) -> Result<Variant, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
    }
    let is_large = (header >> 2) & 1 != 0;
    let offset_size = (header & 0x03) + 1;
    let count = read_count(bytes, position, is_large)?;
    let offsets = read_offsets(bytes, position, count, offset_size)?;
    let body_start = *position;
    let body_length = offsets.last().copied().unwrap_or(0);
    let body = &bytes[body_start..body_start + body_length];
    let mut elements = Vec::with_capacity(count);
    for index in 0..count {
        let slice = &body[offsets[index]..offsets[index + 1]];
        let mut inner = 0;
        let value = decode_value(slice, &mut inner, dictionary, depth + 1)?;
        if inner != slice.len() {
            return Err(invalid("variant element has trailing bytes"));
        }
        elements.push(value);
    }
    // 本体をすべて読んだため、位置を本体の末尾へ進める
    *position = body_start + body_length;
    Ok(Variant::Array(elements))
}

/// Variant の値を、JSON のテキストにする。
///
/// オブジェクトのキーは、エンコードしたときの並び (キーの辞書順) で書く。
pub fn to_json(value: &Variant) -> String {
    let mut out = String::new();
    write_json(value, &mut out);
    out
}

/// 値を JSON のテキストとして書く。
fn write_json(value: &Variant, out: &mut String) {
    match value {
        Variant::Null => out.push_str("null"),
        Variant::Boolean(true) => out.push_str("true"),
        Variant::Boolean(false) => out.push_str("false"),
        Variant::Integer(value) => out.push_str(&value.to_string()),
        Variant::Decimal { unscaled, scale } => write_decimal(*unscaled, *scale, out),
        Variant::Double(value) => {
            if value.is_finite() {
                out.push_str(&value.to_string());
            } else {
                // JSON は NaN と無限大を表せない。エンコーダーは受け付けないため、
                // ここへ来るのは壊れたバイト列を読んだ場合である
                out.push_str("null");
            }
        }
        Variant::String(value) => write_json_string(value, out),
        Variant::Array(elements) => {
            out.push('[');
            for (index, element) in elements.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json(element, out);
            }
            out.push(']');
        }
        Variant::Object(fields) => {
            out.push('{');
            for (index, (key, field)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json_string(key, out);
                out.push(':');
                write_json(field, out);
            }
            out.push('}');
        }
    }
}

/// 10 進数を JSON の数として書く。
fn write_decimal(unscaled: i128, scale: u8, out: &mut String) {
    if unscaled < 0 {
        out.push('-');
    }
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        out.push_str(&digits);
        return;
    }
    if digits.len() <= scale {
        out.push_str("0.");
        for _ in 0..(scale - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
        return;
    }
    let split = digits.len() - scale;
    out.push_str(&digits[..split]);
    out.push('.');
    out.push_str(&digits[split..]);
}

/// JSON の文字列として書く。
fn write_json_string(value: &str, out: &mut String) {
    use core::fmt::Write as _;
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            character if character < '\u{20}' => {
                write!(out, "\\u{:04x}", u32::from(character))
                    .expect("never fails: writing to a String");
            }
            character => out.push(character),
        }
    }
    out.push('"');
}
