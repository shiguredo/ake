//! Apache Puffin ファイルと Iceberg v3 の削除ベクターを組み立てる。
//!
//! 根拠: Apache Iceberg Puffin Spec の "File structure" と
//! "`deletion-vector-v1` blob type"、Apache Iceberg Table Spec の "Deletion Vectors"。
//! Puffin の Footer は nojson で書き、削除ベクターは Roaring bitmap の portable format で
//! シリアライズする。Ake は削除ベクターを 1 つの Puffin ファイルにまとめる。

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

/// Puffin ファイルの Magic Bytes。
const MAGIC: [u8; 4] = *b"PFA1";
/// 削除ベクターの Magic Bytes。
const DELETION_VECTOR_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// Roaring bitmap の、run container を使わない Cookie。
const SERIAL_COOKIE_NO_RUNCONTAINER: u32 = 12_346;
/// 32 bit Roaring bitmap の、配列コンテナを使う上限。
const ARRAY_CONTAINER_MAX_CARDINALITY: usize = 4_096;

/// Puffin に書く Blob 1 つ分。
pub struct PuffinBlob {
    /// Blob の種類。
    pub blob_type: String,
    /// Blob を計算した field ID の並び。
    pub fields: Vec<i32>,
    /// Blob のプロパティ。
    pub properties: BTreeMap<String, String>,
    /// Blob の本体。
    pub data: Vec<u8>,
}

/// Puffin ファイルを組み立てる。
pub fn write_puffin(blobs: &[PuffinBlob]) -> Vec<u8> {
    let mut output = MAGIC.to_vec();
    let mut metadata = Vec::with_capacity(blobs.len());
    for blob in blobs {
        let offset = output.len();
        output.extend_from_slice(&blob.data);
        metadata.push((offset, blob.data.len()));
    }

    output.extend_from_slice(&MAGIC);
    let payload = footer_json(blobs, &metadata);
    output.extend_from_slice(payload.as_bytes());
    let size = u32::try_from(payload.len()).expect("never fails: footer payload fits in u32");
    output.extend_from_slice(&size.to_le_bytes());
    // 圧縮していないため、Flags は 0 である
    output.extend_from_slice(&[0, 0, 0, 0]);
    output.extend_from_slice(&MAGIC);
    output
}

/// Puffin の Footer を JSON にする。
fn footer_json(blobs: &[PuffinBlob], metadata: &[(usize, usize)]) -> String {
    let mut properties = BTreeMap::new();
    properties.insert(String::from("created-by"), String::from("Ake"));
    nojson::json(|f| {
        f.object(|o| {
            o.member(
                "blobs",
                nojson::array(|a| {
                    for (blob, (offset, length)) in blobs.iter().zip(metadata) {
                        a.element(nojson::object(|b| {
                            b.member("type", blob.blob_type.as_str())?;
                            b.member(
                                "fields",
                                nojson::array(|fields| {
                                    for field in &blob.fields {
                                        fields.element(*field)?;
                                    }
                                    Ok(())
                                }),
                            )?;
                            // Puffin v1 では、snapshot ID と sequence number は -1 にする
                            b.member("snapshot-id", -1_i64)?;
                            b.member("sequence-number", -1_i64)?;
                            b.member(
                                "offset",
                                i64::try_from(*offset).expect("never fails: offset"),
                            )?;
                            b.member(
                                "length",
                                i64::try_from(*length).expect("never fails: length"),
                            )?;
                            if !blob.properties.is_empty() {
                                b.member("properties", &blob.properties)?;
                            }
                            Ok(())
                        }))?;
                    }
                    Ok(())
                }),
            )?;
            o.member("properties", &properties)
        })
    })
    .to_string()
}

/// Iceberg v3 の削除ベクターを組み立てる。
///
/// `positions` は削除する行の、データファイル内での位置である。位置は重複を除き、
/// 昇順に並べる。空の場合は `None` を返す。
pub fn write_deletion_vector(positions: &[u64]) -> Option<Vec<u8>> {
    let mut positions = positions.to_vec();
    positions.sort_unstable();
    positions.dedup();
    if positions.is_empty() || positions.iter().any(|position| position >> 63 != 0) {
        return None;
    }

    // 64 bit の位置を、上位 32 bit のキーと下位 32 bit のサブ位置に分ける
    let mut bitmaps: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for position in positions {
        let key = u32::try_from(position >> 32).expect("never fails: key fits in u32");
        let sub_position = u32::try_from(position & 0xFFFF_FFFF).expect("never fails: low 32");
        bitmaps.entry(key).or_default().push(sub_position);
    }

    let mut vector = Vec::new();
    let count = u64::try_from(bitmaps.len()).expect("never fails: bitmap count fits in u64");
    vector.extend_from_slice(&count.to_le_bytes());
    for (key, sub_positions) in bitmaps {
        vector.extend_from_slice(&key.to_le_bytes());
        vector.extend_from_slice(&write_roaring_bitmap(&sub_positions));
    }

    let mut output = Vec::with_capacity(4 + 4 + vector.len() + 4);
    let length = u32::try_from(4 + vector.len()).expect("never fails: vector length fits in u32");
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(&DELETION_VECTOR_MAGIC);
    output.extend_from_slice(&vector);
    let checksum = crc32(&output[4..]);
    output.extend_from_slice(&checksum.to_be_bytes());
    Some(output)
}

/// 削除ベクターの Blob を検証する。
///
/// 長さ、Magic、CRC-32 を確かめる。壊れている場合は理由を返す。
pub fn verify_deletion_vector(blob: &[u8]) -> Result<(), String> {
    // 長さ (4 バイト)、Magic (4 バイト)、CRC-32 (4 バイト) が最低限必要
    if blob.len() < 12 {
        return Err(String::from("deletion vector is too short"));
    }
    let length = u32::from_be_bytes(blob[..4].try_into().expect("never fails: 4 bytes"));
    if usize::try_from(length)
        .ok()
        .and_then(|length| length.checked_add(8))
        != Some(blob.len())
    {
        return Err(String::from(
            "deletion vector length does not match the blob",
        ));
    }
    if blob[4..8] != DELETION_VECTOR_MAGIC {
        return Err(String::from("deletion vector magic does not match"));
    }
    // CRC-32 は、Magic と Roaring bitmap の全体を対象にする
    let body_end = blob.len() - 4;
    let expected = u32::from_be_bytes(
        blob[body_end..]
            .try_into()
            .expect("never fails: the last 4 bytes"),
    );
    let actual = crc32(&blob[4..body_end]);
    if actual != expected {
        return Err(format!(
            "deletion vector checksum does not match: expected={expected:08x}, actual={actual:08x}"
        ));
    }
    Ok(())
}

/// 32 bit の Roaring bitmap を、portable format で書く。
///
/// run container は使わない。cardinality が 4096 以下なら配列コンテナ、それより多ければ
/// ビットセットコンテナを使う。
fn write_roaring_bitmap(values: &[u32]) -> Vec<u8> {
    let mut containers: BTreeMap<u16, Vec<u16>> = BTreeMap::new();
    for value in values {
        let key = u16::try_from(value >> 16).expect("never fails: high 16 bits");
        let low = u16::try_from(value & 0xFFFF).expect("never fails: low 16 bits");
        containers.entry(key).or_default().push(low);
    }
    for values in containers.values_mut() {
        values.sort_unstable();
        values.dedup();
    }

    let count = u32::try_from(containers.len()).expect("never fails: container count fits in u32");
    let mut output = Vec::new();
    output.extend_from_slice(&SERIAL_COOKIE_NO_RUNCONTAINER.to_le_bytes());
    output.extend_from_slice(&count.to_le_bytes());
    for (key, values) in &containers {
        output.extend_from_slice(&key.to_le_bytes());
        let cardinality = u16::try_from(values.len() - 1).expect("never fails: cardinality fits");
        output.extend_from_slice(&cardinality.to_le_bytes());
    }

    // run container を使わない Cookie では、常にオフセットを書く
    let header_length = 8 + containers.len() * 8;
    let mut offset = header_length;
    for values in containers.values() {
        output.extend_from_slice(
            &u32::try_from(offset)
                .expect("never fails: offset fits")
                .to_le_bytes(),
        );
        offset += if values.len() <= ARRAY_CONTAINER_MAX_CARDINALITY {
            values.len() * 2
        } else {
            8_192
        };
    }

    for values in containers.values() {
        if values.len() <= ARRAY_CONTAINER_MAX_CARDINALITY {
            for value in values {
                output.extend_from_slice(&value.to_le_bytes());
            }
        } else {
            let mut words = [0_u64; 1_024];
            for value in values {
                let value = usize::from(*value);
                words[value / 64] |= 1 << (value % 64);
            }
            for word in words {
                output.extend_from_slice(&word.to_le_bytes());
            }
        }
    }
    output
}

/// CRC-32 (IEEE 802.3) を計算する。
fn crc32(bytes: &[u8]) -> u32 {
    let mut checksum = 0xFFFF_FFFF_u32;
    for byte in bytes {
        checksum ^= u32::from(*byte);
        for _ in 0..8 {
            checksum = if checksum & 1 != 0 {
                (checksum >> 1) ^ 0xEDB8_8320
            } else {
                checksum >> 1
            };
        }
    }
    !checksum
}

#[cfg(test)]
mod tests {
    use super::{PuffinBlob, crc32, verify_deletion_vector, write_deletion_vector, write_puffin};
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    /// 1 つの位置の削除ベクターは、8 バイトのビットマップ数を持つ。
    #[test]
    fn single_position_deletion_vector_length() {
        let bytes = write_deletion_vector(&[0]).expect("作れる");
        assert_eq!(bytes.len(), 42);
    }

    /// 削除ベクターは、長さ・Magic・Roaring bitmap・CRC を持つ。
    #[test]
    fn deletion_vector_has_length_magic_and_checksum() {
        let bytes = write_deletion_vector(&[5, 10, 1_000]).expect("作れる");
        let length = u32::from_be_bytes(bytes[0..4].try_into().expect("4 バイト"));
        assert_eq!(length as usize, bytes.len() - 8);
        assert_eq!(bytes[4..8], [0xD1, 0xD3, 0x39, 0x64]);
        let expected = crc32(&bytes[4..bytes.len() - 4]);
        let actual = u32::from_be_bytes(bytes[bytes.len() - 4..].try_into().expect("4 バイト"));
        assert_eq!(actual, expected);
        // 64 bit のキーは 1 つで、Roaring bitmap は配列コンテナである
        assert_eq!(bytes[8..16], [1, 0, 0, 0, 0, 0, 0, 0]);
    }

    /// Roaring bitmap の配列コンテナに、位置が昇順で入る。
    #[test]
    fn deletion_vector_uses_array_container() {
        let bytes = write_deletion_vector(&[5, 10, 1_000]).expect("作れる");
        let vector = &bytes[8..bytes.len() - 4];
        // ビットマップ数 (u64) と key
        assert_eq!(&vector[..8], &[1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&vector[8..12], &[0, 0, 0, 0]);
        let bitmap = &vector[12..];
        assert_eq!(&bitmap[..8], &[0x3A, 0x30, 0, 0, 1, 0, 0, 0]);
        // cardinality-1=2
        assert_eq!(&bitmap[8..12], &[0, 0, 2, 0]);
        // コンテナのオフセット
        assert_eq!(&bitmap[12..16], &[16, 0, 0, 0]);
        assert_eq!(&bitmap[16..], &[5, 0, 10, 0, 0xE8, 0x03]);
    }

    /// CRC-32 は既知のベクターと一致する。
    #[test]
    fn crc32_matches_the_known_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    /// 64 bit の位置と、4096 を超えるビットセットコンテナを扱える。
    #[test]
    fn deletion_vector_supports_64_bit_positions_and_bitset_containers() {
        let mut positions: Vec<u64> = (0..5_000).collect();
        positions.push((1_u64 << 32) + 7);
        let bytes = write_deletion_vector(&positions).expect("作れる");
        let vector = &bytes[8..bytes.len() - 4];
        // ビットマップ数 (u64) と、64 bit のキー 0
        assert_eq!(&vector[..8], &[2, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&vector[8..12], &[0, 0, 0, 0]);
        let first = &vector[12..];
        // key=0、cardinality-1=4999 (0x1387) で、カーディナリティが 4096 を超える
        assert_eq!(&first[..4], &[0x3A, 0x30, 0, 0]);
        assert_eq!(&first[4..8], &[1, 0, 0, 0]);
        assert_eq!(&first[8..12], &[0, 0, 0x87, 0x13]);
        // 先頭コンテナのオフセットは 8 + 4 + 4 = 16
        assert_eq!(&first[12..16], &[16, 0, 0, 0]);
        // ビットセットコンテナは 8192 バイト
        assert!(first.len() >= 16 + 8_192);
        assert_eq!(first[16] & 1, 1);
    }

    /// 正しい削除ベクターは検証を通る。
    #[test]
    fn verify_deletion_vector_accepts_a_valid_blob() {
        let bytes = write_deletion_vector(&[5, 10, 1_000]).expect("作れる");
        assert!(verify_deletion_vector(&bytes).is_ok());
    }

    /// ビットマップを壊すと、CRC-32 の不一致で拒否する。
    #[test]
    fn verify_deletion_vector_rejects_a_corrupted_bitmap() {
        let mut bytes = write_deletion_vector(&[5, 10, 1_000]).expect("作れる");
        // CRC-32 の直前のバイトは、Roaring bitmap の一部である
        let last_bitmap_byte = bytes.len() - 5;
        bytes[last_bitmap_byte] ^= 0xFF;
        let error = verify_deletion_vector(&bytes).expect_err("拒否する");
        assert!(
            error.contains("checksum"),
            "エラーが CRC-32 ではない: {error}"
        );
    }

    /// Magic を壊すと拒否する。
    #[test]
    fn verify_deletion_vector_rejects_a_broken_magic() {
        let mut bytes = write_deletion_vector(&[1]).expect("作れる");
        bytes[4] = 0;
        let error = verify_deletion_vector(&bytes).expect_err("拒否する");
        assert!(error.contains("magic"), "エラーが Magic ではない: {error}");
    }

    /// 長さが実際の Blob と合わない場合は拒否する。
    #[test]
    fn verify_deletion_vector_rejects_a_truncated_blob() {
        let mut bytes = write_deletion_vector(&[1]).expect("作れる");
        bytes.pop();
        let error = verify_deletion_vector(&bytes).expect_err("拒否する");
        assert!(error.contains("length"), "エラーが長さではない: {error}");
    }

    /// 空の削除位置は削除ベクターにしない。
    #[test]
    fn empty_deletion_vector_is_rejected() {
        assert!(write_deletion_vector(&[]).is_none());
        assert!(write_deletion_vector(&[1 << 63]).is_none());
    }

    /// 複数の Blob を持つ Puffin でも、Footer のオフセットがファイル先頭からの位置になる。
    #[test]
    fn puffin_writes_multiple_blobs_with_offsets() {
        let first = PuffinBlob {
            blob_type: String::from("deletion-vector-v1"),
            fields: vec![],
            properties: BTreeMap::new(),
            data: write_deletion_vector(&[1]).expect("作れる"),
        };
        let second = PuffinBlob {
            blob_type: String::from("deletion-vector-v1"),
            fields: vec![],
            properties: BTreeMap::new(),
            data: write_deletion_vector(&[2, 3]).expect("作れる"),
        };
        let first_len = first.data.len() as i64;
        let bytes = write_puffin(&[first, second]);
        let size = u32::from_le_bytes(
            bytes[bytes.len() - 12..bytes.len() - 8]
                .try_into()
                .expect("4 バイト"),
        ) as usize;
        let footer = &bytes[bytes.len() - 12 - size..bytes.len() - 12];
        let footer = core::str::from_utf8(footer).expect("UTF-8 である");
        let json = nojson::RawJson::parse(footer).expect("JSON である");
        let blobs: Vec<nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("blobs")
            .expect("blobs がある")
            .required()
            .expect("blobs は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(blobs.len(), 2);
        let offsets: Vec<i64> = blobs
            .iter()
            .map(|blob| {
                blob.to_member("offset")
                    .expect("offset がある")
                    .required()
                    .expect("offset は必須である")
                    .try_into()
                    .expect("整数である")
            })
            .collect();
        assert_eq!(offsets[0], 4);
        assert_eq!(offsets[1], 4 + first_len);
    }

    /// 削除ベクターを Puffin の Blob として書くと、Footer から位置と長さを読める。
    #[test]
    fn puffin_footer_has_deletion_vector_metadata() {
        let data = write_deletion_vector(&[5, 10, 1_000]).expect("作れる");
        let mut properties = BTreeMap::new();
        properties.insert(
            String::from("referenced-data-file"),
            String::from("opfs://ake/data.parquet"),
        );
        properties.insert(String::from("cardinality"), String::from("3"));
        let blob = PuffinBlob {
            blob_type: String::from("deletion-vector-v1"),
            fields: vec![],
            properties,
            data,
        };
        let bytes = write_puffin(&[blob]);
        assert_eq!(&bytes[..4], b"PFA1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PFA1");
        let size = u32::from_le_bytes(
            bytes[bytes.len() - 12..bytes.len() - 8]
                .try_into()
                .expect("4 バイト"),
        ) as usize;
        let footer = &bytes[bytes.len() - 12 - size..bytes.len() - 12];
        let footer = core::str::from_utf8(footer).expect("UTF-8 である");
        let json = nojson::RawJson::parse(footer).expect("JSON である");
        let blobs: Vec<nojson::RawJsonValue<'_, '_>> = json
            .value()
            .to_member("blobs")
            .expect("blobs がある")
            .required()
            .expect("blobs は必須である")
            .try_into()
            .expect("配列である");
        assert_eq!(blobs.len(), 1);
        let offset: i64 = blobs[0]
            .to_member("offset")
            .expect("offset がある")
            .required()
            .expect("offset は必須である")
            .try_into()
            .expect("整数である");
        assert_eq!(offset, 4);
        let blob_type: String = blobs[0]
            .to_member("type")
            .expect("type がある")
            .required()
            .expect("type は必須である")
            .try_into()
            .expect("文字列である");
        assert_eq!(blob_type, "deletion-vector-v1");
    }
}
