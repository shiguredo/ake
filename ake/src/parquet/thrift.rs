//! Thrift Compact Protocol のエンコーダーとデコーダー。
//!
//! Parquet のメタデータ (ページヘッダーと Footer) を書き出し、読み戻すのに必要な部分だけを
//! 実装する。
//!
//! 根拠: Apache Thrift の "Thrift Compact protocol encoding" (doc/specs/thrift-compact-protocol.md)。
//! 長く安定しているプロトコルだが、将来の改訂で変更される可能性はある。

use alloc::vec::Vec;

use crate::parquet::error::Error;
use crate::parquet::varint;

/// 読み飛ばす値の、入れ子の深さの上限。
///
/// 壊れた入力で再帰が際限なく深くならないようにするためのものである。
/// Parquet のメタデータの入れ子は、これより十分に浅い。
const MAX_SKIP_DEPTH: usize = 16;

/// Compact Protocol の型 ID のうち、値を読み飛ばすためにだけ必要なもの。
const TYPE_I16: u8 = 4;
const TYPE_DOUBLE: u8 = 7;
const TYPE_SET: u8 = 10;
const TYPE_MAP: u8 = 11;

/// 構造体のフィールドおよびリストの要素の型。
///
/// 値は Compact Protocol が定める型 ID である。
/// フィールドとリスト要素で ID が異なるのは bool だけである。bool はフィールドとしてだけ使い、
/// リストの要素としては使わない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ThriftType {
    /// 真の真偽値。フィールドでは、値をフィールドヘッダーの型 ID として書く。
    BooleanTrue = 1,
    /// 偽の真偽値。フィールドでは、値をフィールドヘッダーの型 ID として書く。
    BooleanFalse = 2,
    /// 8 bit 整数。
    I8 = 3,
    /// 32 bit 整数 (enum を含む)。
    I32 = 5,
    /// 64 bit 整数。
    I64 = 6,
    /// バイト列または文字列。
    Binary = 8,
    /// リスト。
    List = 9,
    /// 構造体 (union を含む)。
    Struct = 12,
}

/// Thrift Compact Protocol でバイト列を書き出す。
///
/// 構造体は [`ThriftWriter::begin_struct`] で始め、フィールドを ID の昇順に書き、
/// [`ThriftWriter::end_struct`] で終える。
pub(crate) struct ThriftWriter<'a> {
    out: &'a mut Vec<u8>,
    /// 書き込み中の構造体ごとの「直前に書いたフィールド ID」。入れ子の外側から順に積む。
    last_field_ids: Vec<i16>,
}

impl<'a> ThriftWriter<'a> {
    /// `out` の末尾へ追記するエンコーダーを作る。
    pub(crate) fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            last_field_ids: Vec::new(),
        }
    }

    /// 構造体を開始する。
    ///
    /// 最上位の構造体、およびリストの要素である構造体に対して使う。
    /// フィールドである構造体には [`ThriftWriter::field_struct`] を使う。
    pub(crate) fn begin_struct(&mut self) {
        self.last_field_ids.push(0);
    }

    /// 構造体を終了する。
    ///
    /// # Panics
    ///
    /// 開始していない構造体を終了しようとした場合はパニックする。
    pub(crate) fn end_struct(&mut self) {
        self.last_field_ids
            .pop()
            .expect("never fails: every struct is begun before it is ended");
        // フィールドの終端を表す STOP
        self.out.push(0);
    }

    /// 真偽値のフィールドを書く。
    ///
    /// 値はフィールドヘッダーの型 ID に含まれ、続くバイトはない。
    pub(crate) fn field_bool(&mut self, id: i16, value: bool) {
        let field_type = if value {
            ThriftType::BooleanTrue
        } else {
            ThriftType::BooleanFalse
        };
        self.field_header(id, field_type);
    }

    /// 8 bit 整数のフィールドを書く。
    pub(crate) fn field_i8(&mut self, id: i16, value: i8) {
        self.field_header(id, ThriftType::I8);
        // 8 bit 整数は ZigZag にも可変長整数にもせず、1 バイトをそのまま書く
        self.out.push(value as u8);
    }

    /// 32 bit 整数のフィールドを書く。enum の値もこの形式で書く。
    pub(crate) fn field_i32(&mut self, id: i16, value: i32) {
        self.field_header(id, ThriftType::I32);
        self.i32(value);
    }

    /// 64 bit 整数のフィールドを書く。
    pub(crate) fn field_i64(&mut self, id: i16, value: i64) {
        self.field_header(id, ThriftType::I64);
        // ZigZag で符号を最下位ビットへ移してから可変長整数にする
        self.varint(((value << 1) ^ (value >> 63)) as u64);
    }

    /// バイト列または文字列のフィールドを書く。
    pub(crate) fn field_binary(&mut self, id: i16, value: &[u8]) {
        self.field_header(id, ThriftType::Binary);
        self.binary(value);
    }

    /// 構造体のフィールドを開始する。
    ///
    /// 中身のフィールドを書いた後、[`ThriftWriter::end_struct`] で終える。
    pub(crate) fn field_struct(&mut self, id: i16) {
        self.field_header(id, ThriftType::Struct);
        self.begin_struct();
    }

    /// リストのフィールドを開始する。
    ///
    /// 続けて `len` 個の要素を書く必要がある。リストに終端はない。
    pub(crate) fn field_list(&mut self, id: i16, element_type: ThriftType, len: usize) {
        self.field_header(id, ThriftType::List);
        if len < 15 {
            // 要素数が 14 以下なら型 ID と同じ 1 バイトに収める
            self.out.push(((len as u8) << 4) | element_type as u8);
        } else {
            self.out.push(0xF0 | element_type as u8);
            self.varint(len as u64);
        }
    }

    /// 32 bit 整数をリストの要素として書く。
    pub(crate) fn i32(&mut self, value: i32) {
        // ZigZag で符号を最下位ビットへ移してから可変長整数にする
        self.varint(u64::from(((value << 1) ^ (value >> 31)) as u32));
    }

    /// バイト列または文字列をリストの要素として書く。
    pub(crate) fn binary(&mut self, value: &[u8]) {
        self.varint(value.len() as u64);
        self.out.extend_from_slice(value);
    }

    /// フィールドの ID と型を書く。
    ///
    /// 直前のフィールドとの ID の差が 1 以上 15 以下なら、差分を型 ID と同じ 1 バイトに
    /// 収める短い形式で書く。それより離れている場合は、型 ID の 1 バイトに続けて
    /// ID そのものを ZigZag の可変長整数で書く長い形式にする。
    ///
    /// # Panics
    ///
    /// 構造体の外で呼び出した場合、およびフィールド ID が直前のフィールドより
    /// 大きくない場合はパニックする。
    fn field_header(&mut self, id: i16, field_type: ThriftType) {
        let last = self
            .last_field_ids
            .last_mut()
            .expect("never fails: a field is always written inside a struct");
        // 差は i16 の範囲を超えうるため、i32 で求める
        let delta = i32::from(id) - i32::from(*last);
        assert!(
            delta >= 1,
            "never fails: field ids are written in ascending order"
        );
        *last = id;
        if delta <= 15 {
            self.out.push(((delta as u8) << 4) | field_type as u8);
        } else {
            self.out.push(field_type as u8);
            // 昇順に書くため ID は正であり、ZigZag にすると 2 倍になる
            self.varint((id as u64) << 1);
        }
    }

    /// 符号なし整数を可変長整数 (ULEB128) で書く。
    fn varint(&mut self, value: u64) {
        varint::write(self.out, value);
    }
}

/// 入力が Thrift Compact Protocol として正しくないことを表すエラーを作る。
fn malformed() -> Error {
    Error::InvalidFile {
        reason: "metadata is not valid thrift compact protocol",
    }
}

/// Thrift Compact Protocol のバイト列を読む。
///
/// 構造体は [`ThriftReader::begin_struct`] で始め、[`ThriftReader::next_field`] が `None` を
/// 返すまでフィールドを読む。フィールドの値は、型 ID を渡して読むか、
/// [`ThriftReader::skip`] で読み飛ばす。
///
/// 入力は信頼できないものとして扱う。どのメソッドも、入力が途中で終わる場合や形式に
/// 合わない場合にエラーを返し、パニックしない。
pub(crate) struct ThriftReader<'a> {
    bytes: &'a [u8],
    position: usize,
    /// 読んでいる途中の構造体ごとの「直前に読んだフィールド ID」。入れ子の外側から順に積む。
    last_field_ids: Vec<i16>,
}

impl<'a> ThriftReader<'a> {
    /// `bytes` の先頭から読むデコーダーを作る。
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            position: 0,
            last_field_ids: Vec::new(),
        }
    }

    /// これまでに読んだバイト数を返す。
    pub(crate) fn position(&self) -> usize {
        self.position
    }

    /// 構造体を読み始める。
    ///
    /// 最上位の構造体、リストの要素である構造体、フィールドである構造体のどれにも使う。
    pub(crate) fn begin_struct(&mut self) {
        self.last_field_ids.push(0);
    }

    /// 次のフィールドの ID と型 ID を読む。
    ///
    /// フィールドの終端 (STOP) に達した場合は、構造体を読み終えて `None` を返す。
    pub(crate) fn next_field(&mut self) -> Result<Option<(i16, u8)>, Error> {
        let header = self.byte()?;
        if header == 0 {
            self.last_field_ids.pop().ok_or_else(malformed)?;
            return Ok(None);
        }
        let field_type = header & 0x0F;
        let delta = header >> 4;
        let last = *self.last_field_ids.last().ok_or_else(malformed)?;
        let id = if delta == 0 {
            // 長い形式: フィールド ID そのものが ZigZag の可変長整数で続く
            i16::try_from(self.zigzag()?).map_err(|_| malformed())?
        } else {
            last.checked_add(i16::from(delta)).ok_or_else(malformed)?
        };
        *self.last_field_ids.last_mut().ok_or_else(malformed)? = id;
        Ok(Some((id, field_type)))
    }

    /// 真偽値のフィールドの値を返す。値はフィールドヘッダーの型 ID に含まれている。
    pub(crate) fn bool(&self, field_type: u8) -> Result<bool, Error> {
        match field_type {
            value if value == ThriftType::BooleanTrue as u8 => Ok(true),
            value if value == ThriftType::BooleanFalse as u8 => Ok(false),
            _ => Err(malformed()),
        }
    }

    /// 8 bit 整数のフィールドの値を読む。
    pub(crate) fn i8(&mut self, field_type: u8) -> Result<i8, Error> {
        self.expect(field_type, ThriftType::I8)?;
        Ok(self.byte()? as i8)
    }

    /// 32 bit 整数のフィールドの値を読む。
    pub(crate) fn i32(&mut self, field_type: u8) -> Result<i32, Error> {
        self.expect(field_type, ThriftType::I32)?;
        self.i32_element()
    }

    /// 64 bit 整数のフィールドの値を読む。
    pub(crate) fn i64(&mut self, field_type: u8) -> Result<i64, Error> {
        self.expect(field_type, ThriftType::I64)?;
        self.zigzag()
    }

    /// バイト列または文字列のフィールドの値を読む。
    pub(crate) fn binary(&mut self, field_type: u8) -> Result<&'a [u8], Error> {
        self.expect(field_type, ThriftType::Binary)?;
        self.binary_element()
    }

    /// 構造体のフィールドを読み始める。
    pub(crate) fn field_struct(&mut self, field_type: u8) -> Result<(), Error> {
        self.expect(field_type, ThriftType::Struct)?;
        self.begin_struct();
        Ok(())
    }

    /// リストのフィールドのヘッダーを読み、要素数を返す。
    ///
    /// 要素の型が `element_type` でない場合はエラーを返す。要素数は入力に書かれた値であり、
    /// 信頼できない。要素数に応じたメモリを先に確保してはならない。
    pub(crate) fn list(
        &mut self,
        field_type: u8,
        element_type: ThriftType,
    ) -> Result<usize, Error> {
        self.expect(field_type, ThriftType::List)?;
        let (actual, len) = self.list_header()?;
        if actual != element_type as u8 {
            return Err(malformed());
        }
        Ok(len)
    }

    /// 32 bit 整数を、リストの要素として読む。
    pub(crate) fn i32_element(&mut self) -> Result<i32, Error> {
        i32::try_from(self.zigzag()?).map_err(|_| malformed())
    }

    /// バイト列または文字列を、リストの要素として読む。
    pub(crate) fn binary_element(&mut self) -> Result<&'a [u8], Error> {
        let len = usize::try_from(self.varint()?).map_err(|_| malformed())?;
        let end = self.position.checked_add(len).ok_or_else(malformed)?;
        let value = self.bytes.get(self.position..end).ok_or_else(malformed)?;
        self.position = end;
        Ok(value)
    }

    /// 型 ID が `field_type` の値を 1 つ読み飛ばす。
    pub(crate) fn skip(&mut self, field_type: u8) -> Result<(), Error> {
        self.skip_value(field_type, false, 0)
    }

    /// 値を 1 つ読み飛ばす。
    ///
    /// `in_collection` は、リストやマップの要素として読み飛ばすかどうかである。
    /// 真偽値は、フィールドでは値がヘッダーに含まれ、要素では 1 バイトを占める。
    fn skip_value(
        &mut self,
        field_type: u8,
        in_collection: bool,
        depth: usize,
    ) -> Result<(), Error> {
        if depth > MAX_SKIP_DEPTH {
            return Err(malformed());
        }
        match field_type {
            value
                if value == ThriftType::BooleanTrue as u8
                    || value == ThriftType::BooleanFalse as u8 =>
            {
                if in_collection {
                    self.byte()?;
                }
            }
            value if value == ThriftType::I8 as u8 => {
                self.byte()?;
            }
            value
                if value == TYPE_I16
                    || value == ThriftType::I32 as u8
                    || value == ThriftType::I64 as u8 =>
            {
                self.varint()?;
            }
            TYPE_DOUBLE => {
                let end = self.position.checked_add(8).ok_or_else(malformed)?;
                self.bytes.get(self.position..end).ok_or_else(malformed)?;
                self.position = end;
            }
            value if value == ThriftType::Binary as u8 => {
                self.binary_element()?;
            }
            value if value == ThriftType::List as u8 || value == TYPE_SET => {
                let (element_type, len) = self.list_header()?;
                for _ in 0..len {
                    self.skip_value(element_type, true, depth + 1)?;
                }
            }
            TYPE_MAP => {
                let len = self.varint()?;
                if len > 0 {
                    let types = self.byte()?;
                    for _ in 0..len {
                        self.skip_value(types >> 4, true, depth + 1)?;
                        self.skip_value(types & 0x0F, true, depth + 1)?;
                    }
                }
            }
            value if value == ThriftType::Struct as u8 => {
                self.begin_struct();
                while let Some((_, inner)) = self.next_field()? {
                    self.skip_value(inner, false, depth + 1)?;
                }
            }
            _ => return Err(malformed()),
        }
        Ok(())
    }

    /// リストのヘッダーを読み、要素の型 ID と要素数を返す。
    fn list_header(&mut self) -> Result<(u8, usize), Error> {
        let header = self.byte()?;
        let element_type = header & 0x0F;
        let short_len = header >> 4;
        let len = if short_len == 0x0F {
            usize::try_from(self.varint()?).map_err(|_| malformed())?
        } else {
            usize::from(short_len)
        };
        Ok((element_type, len))
    }

    /// 型 ID が期待するものであることを確かめる。
    fn expect(&self, field_type: u8, expected: ThriftType) -> Result<(), Error> {
        if field_type == expected as u8 {
            Ok(())
        } else {
            Err(malformed())
        }
    }

    /// 1 バイトを読む。
    fn byte(&mut self) -> Result<u8, Error> {
        let byte = *self.bytes.get(self.position).ok_or_else(malformed)?;
        self.position += 1;
        Ok(byte)
    }

    /// 符号なしの可変長整数を読む。
    fn varint(&mut self) -> Result<u64, Error> {
        varint::read(self.bytes, &mut self.position).ok_or_else(malformed)
    }

    /// ZigZag の可変長整数を読み、符号付き整数にする。
    fn zigzag(&mut self) -> Result<i64, Error> {
        let value = self.varint()?;
        Ok(((value >> 1) as i64) ^ -((value & 1) as i64))
    }
}
