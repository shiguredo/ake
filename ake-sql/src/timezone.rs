//! IANA タイムゾーン名の変換。
//!
//! 同梱した IANA Time Zone Database のデータを使い、TZif v2+ と POSIX TZ フッターを解析する。
//! 同梱データの出所と更新手順は `ake-sql/timezone/README.md` を参照する。
//! 新しい依存クレートは使わず、時計や I/O も持たない。
//!
//! DuckDB 2.0.1 と同じく、存在しないローカル時刻は遷移前のオフセットで解釈し、
//! 曖昧なローカル時刻は標準時 (後の instant) を選ぶ。

use core::cmp::Ordering;

use crate::time::TimeError;

#[path = "../timezone/tzname.rs"]
mod tzname;

/// 同梱する TZif データ。
static TZIF_DATA: &[u8] = include_bytes!("../timezone/concatenated-zoneinfo.dat");

/// 1 秒のマイクロ秒数。
const MICROS_PER_SECOND: i64 = 1_000_000;
/// 1 日の秒数。
const SECONDS_PER_DAY: i64 = 86_400;
/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;
/// POSIX TZ フッターから生成する遷移の最大数 (前後 2 年分の 2 遷移)。
const MAX_FOOTER_TRANSITIONS: usize = 10;

/// タイムゾーン名が同梱データに存在するかどうかを返す。
///
/// 大文字小文字を無視して照合する。`US/Eastern` などの別名も含む。
pub(crate) fn exists(name: &str) -> bool {
    zone_data(name).is_some()
}

/// UTC の instant に対する東向きオフセット秒を返す。
pub(crate) fn offset_at_utc(micros: i64, name: &str) -> Result<i32, TimeError> {
    let tzif = load(name)?;
    tzif.offset_at_utc_micros(micros)
}

/// UTC の instant を指定したタイムゾーンのローカル時刻へ変換する。
pub(crate) fn utc_to_local(micros: i64, name: &str) -> Result<i64, TimeError> {
    let tzif = load(name)?;
    let offset = tzif.offset_at_utc_micros(micros)?;
    add_offset(micros, offset)
}

/// 指定したタイムゾーンのローカル時刻を UTC の instant へ変換する。
///
/// 存在しないローカル時刻は遷移前のオフセットで解釈する。曖昧なローカル時刻は
/// 標準時 (後の instant) を選ぶ。
pub(crate) fn local_to_utc(micros: i64, name: &str) -> Result<i64, TimeError> {
    let tzif = load(name)?;
    let (utc, _) = tzif.resolve_local(micros)?;
    Ok(utc)
}

/// タイムゾーンの名前から TZif データを引く。
fn zone_data(name: &str) -> Option<&'static [u8]> {
    let index = tzname::TZNAME_TO_OFFSET
        .binary_search_by(|(candidate, _)| compare_ignore_ascii_case(candidate, name))
        .ok()?;
    let (_, range) = tzname::TZNAME_TO_OFFSET.get(index)?;
    TZIF_DATA.get(range.clone())
}

/// 名前を引いて TZif を解析する。
fn load(name: &str) -> Result<Tzif<'static>, TimeError> {
    let data = zone_data(name).ok_or(TimeError::InvalidFormat)?;
    Tzif::parse(data)
}

/// ASCII の大文字小文字を無視して比較する。
fn compare_ignore_ascii_case(left: &str, right: &str) -> Ordering {
    let left = left.as_bytes().iter().map(u8::to_ascii_lowercase);
    let right = right.as_bytes().iter().map(u8::to_ascii_lowercase);
    left.cmp(right)
}

/// マイクロ秒にオフセット秒を足す。
fn add_offset(micros: i64, offset: i32) -> Result<i64, TimeError> {
    let offset_micros = i64::from(offset)
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeError::OutOfRange)?;
    micros
        .checked_add(offset_micros)
        .ok_or(TimeError::OutOfRange)
}

/// TZif のヘッダに書かれた件数。
#[derive(Debug, Clone, Copy)]
struct Counts {
    /// UT/local 指示子の数。
    is_ut_count: usize,
    /// 標準時/wall 指示子の数。
    is_std_count: usize,
    /// うるう秒レコードの数。
    leap_count: usize,
    /// 遷移の数。
    time_count: usize,
    /// ローカル時刻型の数。
    type_count: usize,
    /// 略称の文字列の長さ。
    char_count: usize,
}

/// 解析済みの TZif。
struct Tzif<'a> {
    /// 8 バイトの遷移時刻の並び。
    transitions: &'a [u8],
    /// 遷移ごとのローカル時刻型の添字。
    transition_types: &'a [u8],
    /// 6 バイトのローカル時刻型の並び。
    types: &'a [u8],
    /// ローカル時刻型の数。
    type_count: usize,
    /// 遷移の数。
    transition_count: usize,
    /// 将来の遷移を表す POSIX TZ フッター。
    footer: Option<PosixTz>,
}

/// TZif のヘッダから件数を読む。
fn read_counts(data: &[u8], offset: usize) -> Result<Counts, TimeError> {
    let end = offset.checked_add(24).ok_or(TimeError::InvalidFormat)?;
    let bytes = data.get(offset..end).ok_or(TimeError::InvalidFormat)?;
    let is_ut_count =
        usize::try_from(read_u32_be(bytes, 0)?).map_err(|_| TimeError::InvalidFormat)?;
    let is_std_count =
        usize::try_from(read_u32_be(bytes, 4)?).map_err(|_| TimeError::InvalidFormat)?;
    let leap_count =
        usize::try_from(read_u32_be(bytes, 8)?).map_err(|_| TimeError::InvalidFormat)?;
    let time_count =
        usize::try_from(read_u32_be(bytes, 12)?).map_err(|_| TimeError::InvalidFormat)?;
    let type_count =
        usize::try_from(read_u32_be(bytes, 16)?).map_err(|_| TimeError::InvalidFormat)?;
    let char_count =
        usize::try_from(read_u32_be(bytes, 20)?).map_err(|_| TimeError::InvalidFormat)?;
    Ok(Counts {
        is_ut_count,
        is_std_count,
        leap_count,
        time_count,
        type_count,
        char_count,
    })
}

/// データブロックの長さを返す。ヘッダの 24 バイトは含まない。
fn block_data_length(
    counts: Counts,
    time_size: usize,
    leap_size: usize,
) -> Result<usize, TimeError> {
    let mut total = counts
        .time_count
        .checked_mul(time_size)
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(counts.time_count)
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(
            counts
                .type_count
                .checked_mul(6)
                .ok_or(TimeError::InvalidFormat)?,
        )
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(counts.char_count)
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(
            counts
                .leap_count
                .checked_mul(leap_size)
                .ok_or(TimeError::InvalidFormat)?,
        )
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(counts.is_std_count)
        .ok_or(TimeError::InvalidFormat)?;
    total = total
        .checked_add(counts.is_ut_count)
        .ok_or(TimeError::InvalidFormat)?;
    Ok(total)
}

/// データの範囲を切り出す。
fn slice(data: &[u8], start: usize, length: usize) -> Result<&[u8], TimeError> {
    let end = start.checked_add(length).ok_or(TimeError::InvalidFormat)?;
    data.get(start..end).ok_or(TimeError::InvalidFormat)
}

/// ビッグエンディアンの `u32` を読む。
fn read_u32_be(bytes: &[u8], start: usize) -> Result<u32, TimeError> {
    let end = start.checked_add(4).ok_or(TimeError::InvalidFormat)?;
    let chunk = bytes.get(start..end).ok_or(TimeError::InvalidFormat)?;
    let mut buffer = [0u8; 4];
    buffer.copy_from_slice(chunk);
    Ok(u32::from_be_bytes(buffer))
}

/// ビッグエンディアンの `i64` を読む。
fn read_i64_be(bytes: &[u8], start: usize) -> Result<i64, TimeError> {
    let end = start.checked_add(8).ok_or(TimeError::InvalidFormat)?;
    let chunk = bytes.get(start..end).ok_or(TimeError::InvalidFormat)?;
    let mut buffer = [0u8; 8];
    buffer.copy_from_slice(chunk);
    Ok(i64::from_be_bytes(buffer))
}

impl<'a> Tzif<'a> {
    /// TZif v2+ を解析する。
    fn parse(data: &'a [u8]) -> Result<Self, TimeError> {
        let magic = data.get(0..4).ok_or(TimeError::InvalidFormat)?;
        if magic != b"TZif".as_slice() {
            return Err(TimeError::InvalidFormat);
        }
        let version = *data.get(4).ok_or(TimeError::InvalidFormat)?;
        if version != b'2' && version != b'3' && version != b'4' {
            return Err(TimeError::InvalidFormat);
        }

        let v1_counts = read_counts(data, 20)?;
        let v1_length = block_data_length(v1_counts, 4, 8)?;
        let v2_header = 44usize
            .checked_add(v1_length)
            .ok_or(TimeError::InvalidFormat)?;
        let v2_magic = data
            .get(v2_header..v2_header.checked_add(4).ok_or(TimeError::InvalidFormat)?)
            .ok_or(TimeError::InvalidFormat)?;
        if v2_magic != b"TZif".as_slice() {
            return Err(TimeError::InvalidFormat);
        }
        let v2_version = *data
            .get(v2_header.checked_add(4).ok_or(TimeError::InvalidFormat)?)
            .ok_or(TimeError::InvalidFormat)?;
        if v2_version != version {
            return Err(TimeError::InvalidFormat);
        }

        let counts = read_counts(
            data,
            v2_header.checked_add(20).ok_or(TimeError::InvalidFormat)?,
        )?;
        if counts.type_count == 0 {
            return Err(TimeError::InvalidFormat);
        }
        let data_start = v2_header.checked_add(44).ok_or(TimeError::InvalidFormat)?;
        let transitions_length = counts
            .time_count
            .checked_mul(8)
            .ok_or(TimeError::InvalidFormat)?;
        let transitions = slice(data, data_start, transitions_length)?;
        let types_start = data_start
            .checked_add(transitions_length)
            .ok_or(TimeError::InvalidFormat)?;
        let transition_types = slice(data, types_start, counts.time_count)?;
        let type_records_start = types_start
            .checked_add(counts.time_count)
            .ok_or(TimeError::InvalidFormat)?;
        let type_records_length = counts
            .type_count
            .checked_mul(6)
            .ok_or(TimeError::InvalidFormat)?;
        let types = slice(data, type_records_start, type_records_length)?;
        let char_start = type_records_start
            .checked_add(type_records_length)
            .ok_or(TimeError::InvalidFormat)?;
        let leap_start = char_start
            .checked_add(counts.char_count)
            .ok_or(TimeError::InvalidFormat)?;
        let leap_length = counts
            .leap_count
            .checked_mul(12)
            .ok_or(TimeError::InvalidFormat)?;
        let std_start = leap_start
            .checked_add(leap_length)
            .ok_or(TimeError::InvalidFormat)?;
        let ut_start = std_start
            .checked_add(counts.is_std_count)
            .ok_or(TimeError::InvalidFormat)?;
        let footer_start = ut_start
            .checked_add(counts.is_ut_count)
            .ok_or(TimeError::InvalidFormat)?;

        for &type_index in transition_types {
            if usize::from(type_index) >= counts.type_count {
                return Err(TimeError::InvalidFormat);
            }
        }

        let mut footer = None;
        let first = data.get(footer_start).ok_or(TimeError::InvalidFormat)?;
        if *first != b'\n' {
            return Err(TimeError::InvalidFormat);
        }
        let footer_text_start = footer_start
            .checked_add(1)
            .ok_or(TimeError::InvalidFormat)?;
        let rest = data
            .get(footer_text_start..)
            .ok_or(TimeError::InvalidFormat)?;
        let Some(relative_end) = rest.iter().position(|&byte| byte == b'\n') else {
            return Err(TimeError::InvalidFormat);
        };
        let footer_bytes = slice(data, footer_text_start, relative_end)?;
        if !footer_bytes.is_empty() {
            let text = core::str::from_utf8(footer_bytes).map_err(|_| TimeError::InvalidFormat)?;
            footer = Some(PosixTz::parse(text)?);
        }

        Ok(Self {
            transitions,
            transition_types,
            types,
            type_count: counts.type_count,
            transition_count: counts.time_count,
            footer,
        })
    }

    /// 遷移時刻を返す。
    fn transition_time(&self, index: usize) -> Result<i64, TimeError> {
        let start = index.checked_mul(8).ok_or(TimeError::InvalidFormat)?;
        read_i64_be(self.transitions, start)
    }

    /// 遷移のローカル時刻型の添字を返す。
    fn transition_type(&self, index: usize) -> Result<usize, TimeError> {
        let type_index = *self
            .transition_types
            .get(index)
            .ok_or(TimeError::InvalidFormat)?;
        let type_index = usize::from(type_index);
        if type_index >= self.type_count {
            return Err(TimeError::InvalidFormat);
        }
        Ok(type_index)
    }

    /// ローカル時刻型のオフセット秒を返す。
    fn type_offset(&self, index: usize) -> Result<i32, TimeError> {
        if index >= self.type_count {
            return Err(TimeError::InvalidFormat);
        }
        let start = index.checked_mul(6).ok_or(TimeError::InvalidFormat)?;
        let end = start.checked_add(4).ok_or(TimeError::InvalidFormat)?;
        let chunk = self.types.get(start..end).ok_or(TimeError::InvalidFormat)?;
        let mut buffer = [0u8; 4];
        buffer.copy_from_slice(chunk);
        Ok(i32::from_be_bytes(buffer))
    }

    /// UTC のマイクロ秒からオフセット秒を返す。
    fn offset_at_utc_micros(&self, micros: i64) -> Result<i32, TimeError> {
        let seconds = micros.div_euclid(MICROS_PER_SECOND);
        self.offset_at_utc_seconds(seconds)
    }

    /// UTC の秒からオフセット秒を返す。
    fn offset_at_utc_seconds(&self, seconds: i64) -> Result<i32, TimeError> {
        if self.transition_count == 0 {
            return self.offset_after_last(seconds);
        }
        let first = self.transition_time(0)?;
        if seconds < first {
            return self.type_offset(0);
        }
        let last_index = self
            .transition_count
            .checked_sub(1)
            .ok_or(TimeError::InvalidFormat)?;
        let last = self.transition_time(last_index)?;
        if seconds <= last {
            let mut low = 0usize;
            let mut high = self.transition_count;
            while low < high {
                let mid = low + (high - low) / 2;
                let at = self.transition_time(mid)?;
                if at <= seconds {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            let index = low.checked_sub(1).ok_or(TimeError::InvalidFormat)?;
            let type_index = self.transition_type(index)?;
            return self.type_offset(type_index);
        }
        self.offset_after_last(seconds)
    }

    /// 最後の遷移より後のオフセットを返す。
    fn offset_after_last(&self, seconds: i64) -> Result<i32, TimeError> {
        if let Some(footer) = self.footer {
            return Ok(footer.offset_at_utc(seconds));
        }
        if self.transition_count > 0 {
            let type_index = self.transition_type(self.transition_count - 1)?;
            return self.type_offset(type_index);
        }
        self.type_offset(0)
    }

    /// ローカル時刻を UTC の instant と使ったオフセットへ解決する。
    fn resolve_local(&self, local_micros: i64) -> Result<(i64, i32), TimeError> {
        let mut best: Option<(i64, i32)> = None;
        let mut overflowed = false;
        for index in 0..self.type_count {
            let offset = self.type_offset(index)?;
            self.consider_candidate(local_micros, offset, &mut best, &mut overflowed)?;
        }
        if let Some(footer) = self.footer {
            self.consider_candidate(local_micros, footer.std_offset, &mut best, &mut overflowed)?;
            if footer.has_dst {
                self.consider_candidate(
                    local_micros,
                    footer.dst_offset,
                    &mut best,
                    &mut overflowed,
                )?;
            }
        }
        if let Some(found) = best {
            return Ok(found);
        }
        if let Some(found) = self.gap_before_offset(local_micros)? {
            return Ok(found);
        }
        if overflowed {
            Err(TimeError::OutOfRange)
        } else {
            Err(TimeError::InvalidFormat)
        }
    }

    /// 候補のオフセットを検証し、より後の instant を優先して保持する。
    fn consider_candidate(
        &self,
        local_micros: i64,
        offset: i32,
        best: &mut Option<(i64, i32)>,
        overflowed: &mut bool,
    ) -> Result<(), TimeError> {
        let offset_micros = i64::from(offset)
            .checked_mul(MICROS_PER_SECOND)
            .ok_or(TimeError::OutOfRange)?;
        let Some(candidate) = local_micros.checked_sub(offset_micros) else {
            *overflowed = true;
            return Ok(());
        };
        let candidate_seconds = candidate.div_euclid(MICROS_PER_SECOND);
        if self.offset_at_utc_seconds(candidate_seconds)? == offset {
            match *best {
                Some((best_candidate, _)) if best_candidate >= candidate => {}
                _ => *best = Some((candidate, offset)),
            }
        }
        Ok(())
    }

    /// ローカル時刻が存在しない区間なら、遷移前のオフセットで解釈する。
    fn gap_before_offset(&self, local_micros: i64) -> Result<Option<(i64, i32)>, TimeError> {
        if self.transition_count > 0 {
            let mut before_offset = self.type_offset(0)?;
            for index in 0..self.transition_count {
                let after_offset = self.type_offset(self.transition_type(index)?)?;
                if after_offset > before_offset {
                    let at = self.transition_time(index)?;
                    if let Some(found) =
                        gap_contains(at, before_offset, after_offset, local_micros)?
                    {
                        return Ok(Some(found));
                    }
                }
                before_offset = after_offset;
            }
        }
        if let Some(footer) = self.footer
            && footer.has_dst
        {
            let (year, _, _) = civil_from_days(local_micros.div_euclid(MICROS_PER_DAY));
            let mut transitions = [Transition {
                at: 0,
                before: 0,
                after: 0,
            }; MAX_FOOTER_TRANSITIONS];
            let count = footer.transitions(year, &mut transitions);
            for transition in &transitions[..count] {
                if transition.after > transition.before
                    && let Some(found) = gap_contains(
                        transition.at,
                        transition.before,
                        transition.after,
                        local_micros,
                    )?
                {
                    return Ok(Some(found));
                }
            }
        }
        Ok(None)
    }
}

/// 遷移の前後でローカル時刻が飛ぶ区間に入っていれば、遷移前のオフセットで解釈する。
fn gap_contains(
    at_seconds: i64,
    before_offset: i32,
    after_offset: i32,
    local_micros: i64,
) -> Result<Option<(i64, i32)>, TimeError> {
    let at_micros = at_seconds
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeError::OutOfRange)?;
    let before_micros = i64::from(before_offset)
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeError::OutOfRange)?;
    let after_micros = i64::from(after_offset)
        .checked_mul(MICROS_PER_SECOND)
        .ok_or(TimeError::OutOfRange)?;
    let local_before = at_micros
        .checked_add(before_micros)
        .ok_or(TimeError::OutOfRange)?;
    let local_after = at_micros
        .checked_add(after_micros)
        .ok_or(TimeError::OutOfRange)?;
    if local_micros >= local_before && local_micros < local_after {
        let utc = local_micros
            .checked_sub(before_micros)
            .ok_or(TimeError::OutOfRange)?;
        return Ok(Some((utc, before_offset)));
    }
    Ok(None)
}

/// POSIX TZ フッター。
#[derive(Debug, Clone, Copy)]
struct PosixTz {
    /// 標準時の UTC オフセット秒。
    std_offset: i32,
    /// 夏時間の UTC オフセット秒。
    dst_offset: i32,
    /// 夏時間の規則があるかどうか。
    has_dst: bool,
    /// 夏時間の開始規則。
    start: Option<PosixRule>,
    /// 夏時間の終了規則。
    end: Option<PosixRule>,
}

impl PosixTz {
    /// POSIX TZ 文字列を解析する。
    fn parse(text: &str) -> Result<Self, TimeError> {
        if !text.is_ascii() {
            return Err(TimeError::InvalidFormat);
        }
        let bytes = text.as_bytes();
        let mut index = parse_zone_name(bytes, 0)?;
        let (std_local, next) = parse_offset_seconds(bytes, index)?;
        index = next;
        let std_offset = i32::try_from(-std_local).map_err(|_| TimeError::InvalidFormat)?;
        if index == bytes.len() {
            return Ok(Self {
                std_offset,
                dst_offset: std_offset,
                has_dst: false,
                start: None,
                end: None,
            });
        }
        index = parse_zone_name(bytes, index)?;
        let dst_local = if index < bytes.len()
            && (bytes[index] == b'+' || bytes[index] == b'-' || bytes[index].is_ascii_digit())
        {
            let (value, next) = parse_offset_seconds(bytes, index)?;
            index = next;
            value
        } else {
            std_local - 3600
        };
        let dst_offset = i32::try_from(-dst_local).map_err(|_| TimeError::InvalidFormat)?;
        if index >= bytes.len() || bytes[index] != b',' {
            return Err(TimeError::InvalidFormat);
        }
        index += 1;
        let (start, next) = parse_posix_rule(bytes, index)?;
        index = next;
        if index >= bytes.len() || bytes[index] != b',' {
            return Err(TimeError::InvalidFormat);
        }
        index += 1;
        let (end, next) = parse_posix_rule(bytes, index)?;
        index = next;
        if index != bytes.len() {
            return Err(TimeError::InvalidFormat);
        }
        Ok(Self {
            std_offset,
            dst_offset,
            has_dst: true,
            start: Some(start),
            end: Some(end),
        })
    }

    /// UTC の秒に対するオフセット秒を返す。
    fn offset_at_utc(&self, seconds: i64) -> i32 {
        if !self.has_dst {
            return self.std_offset;
        }
        if self.start.is_none() || self.end.is_none() {
            return self.std_offset;
        }
        let (year, _, _) = civil_from_days(seconds.div_euclid(SECONDS_PER_DAY));
        let mut transitions = [Transition {
            at: 0,
            before: 0,
            after: 0,
        }; MAX_FOOTER_TRANSITIONS];
        let count = self.transitions(year, &mut transitions);
        if count == 0 {
            return self.std_offset;
        }
        let mut selected = None;
        for transition in &transitions[..count] {
            if transition.at <= seconds {
                selected = Some(*transition);
            } else {
                break;
            }
        }
        match selected {
            Some(transition) => transition.after,
            None => transitions[0].before,
        }
    }

    /// 指定した年の前後 2 年分の遷移を生成して並べ替える。
    fn transitions(
        &self,
        center_year: i64,
        out: &mut [Transition; MAX_FOOTER_TRANSITIONS],
    ) -> usize {
        let (Some(start), Some(end)) = (self.start, self.end) else {
            return 0;
        };
        let mut count = 0usize;
        for year in (center_year - 2)..=(center_year + 2) {
            if count + 2 > MAX_FOOTER_TRANSITIONS {
                break;
            }
            let start_utc = start.local_seconds(year) - i64::from(self.std_offset);
            let end_utc = end.local_seconds(year) - i64::from(self.dst_offset);
            out[count] = Transition {
                at: start_utc,
                before: self.std_offset,
                after: self.dst_offset,
            };
            count += 1;
            out[count] = Transition {
                at: end_utc,
                before: self.dst_offset,
                after: self.std_offset,
            };
            count += 1;
        }
        for i in 1..count {
            let mut j = i;
            while j > 0 && out[j - 1].at > out[j].at {
                out.swap(j - 1, j);
                j -= 1;
            }
        }
        count
    }
}

/// POSIX TZ の遷移。
#[derive(Debug, Clone, Copy)]
struct Transition {
    /// 遷移の UTC 秒。
    at: i64,
    /// 遷移前のオフセット秒。
    before: i32,
    /// 遷移後のオフセット秒。
    after: i32,
}

/// POSIX TZ の日付規則。
#[derive(Debug, Clone, Copy)]
struct PosixRule {
    /// 日付の種類。
    kind: PosixRuleKind,
    /// 遷移のローカル時刻 (秒)。負の値や 24 時間以上もあり得る。
    time: i32,
}

/// POSIX TZ の日付規則の種類。
#[derive(Debug, Clone, Copy)]
enum PosixRuleKind {
    /// `Mm.w.d`。
    MonthWeekDay {
        /// 月 (1 から 12)。
        month: u8,
        /// 週 (1 から 5)。5 は最後。
        week: u8,
        /// 曜日 (0 が日曜)。
        day: u8,
    },
    /// `Jn`。2 月 29 日を数えない。
    JulianNoLeap(u16),
    /// `n`。1 月 1 日を 0 とする。
    JulianLeap(u16),
}

impl PosixRule {
    /// 指定した年のローカル時刻をエポックからの秒で返す。
    fn local_seconds(self, year: i64) -> i64 {
        let days = match self.kind {
            PosixRuleKind::MonthWeekDay { month, week, day } => {
                let month = i64::from(month);
                let first = days_from_civil(year, month, 1);
                let first_weekday = weekday_from_days(first);
                let mut day_of_month =
                    1 + (i64::from(day) - first_weekday + 7) % 7 + (i64::from(week) - 1) * 7;
                let last_day = days_in_month(year, month);
                if day_of_month > last_day {
                    day_of_month -= 7;
                }
                days_from_civil(year, month, day_of_month)
            }
            PosixRuleKind::JulianNoLeap(n) => {
                let mut days = days_from_civil(year, 1, 1) + i64::from(n) - 1;
                if is_leap_year(year) && n >= 60 {
                    days += 1;
                }
                days
            }
            PosixRuleKind::JulianLeap(n) => days_from_civil(year, 1, 1) + i64::from(n),
        };
        days * SECONDS_PER_DAY + i64::from(self.time)
    }
}

/// タイムゾーン名を読み飛ばす。
fn parse_zone_name(bytes: &[u8], index: usize) -> Result<usize, TimeError> {
    let first = *bytes.get(index).ok_or(TimeError::InvalidFormat)?;
    if first == b'<' {
        let start = index.checked_add(1).ok_or(TimeError::InvalidFormat)?;
        let mut i = start;
        while i < bytes.len() && bytes[i] != b'>' {
            i += 1;
        }
        if i >= bytes.len() || i == start {
            return Err(TimeError::InvalidFormat);
        }
        return i.checked_add(1).ok_or(TimeError::InvalidFormat);
    }
    let mut i = index;
    while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
        i += 1;
    }
    if i - index < 3 {
        return Err(TimeError::InvalidFormat);
    }
    Ok(i)
}

/// 数字を読む。
fn parse_number(bytes: &[u8], index: usize) -> Result<(u32, usize), TimeError> {
    let mut i = index;
    let mut value = 0u32;
    let mut digits = 0usize;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        let digit = u32::from(bytes[i] - b'0');
        value = value
            .checked_mul(10)
            .and_then(|current| current.checked_add(digit))
            .ok_or(TimeError::InvalidFormat)?;
        i += 1;
        digits += 1;
    }
    if digits == 0 {
        return Err(TimeError::InvalidFormat);
    }
    Ok((value, i))
}

/// `[+|-]hh[:mm[:ss]]` を秒で読む。
fn parse_hms(bytes: &[u8], index: usize, max_hours: u32) -> Result<(i64, usize), TimeError> {
    let mut i = index;
    let mut negative = false;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        negative = bytes[i] == b'-';
        i += 1;
    }
    let (hours, next) = parse_number(bytes, i)?;
    i = next;
    if hours > max_hours {
        return Err(TimeError::InvalidFormat);
    }
    let mut minutes = 0u32;
    let mut seconds = 0u32;
    if i < bytes.len() && bytes[i] == b':' {
        i += 1;
        let (value, next) = parse_number(bytes, i)?;
        i = next;
        if value > 59 {
            return Err(TimeError::InvalidFormat);
        }
        minutes = value;
        if i < bytes.len() && bytes[i] == b':' {
            i += 1;
            let (value, next) = parse_number(bytes, i)?;
            i = next;
            if value > 59 {
                return Err(TimeError::InvalidFormat);
            }
            seconds = value;
        }
    }
    let total = i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds);
    let signed = if negative { -total } else { total };
    Ok((signed, i))
}

/// POSIX TZ のオフセットを秒で読む。
///
/// POSIX の符号は UTC からの東向きと逆なので、呼び出し側で符号を反転する。
fn parse_offset_seconds(bytes: &[u8], index: usize) -> Result<(i64, usize), TimeError> {
    parse_hms(bytes, index, 167)
}

/// POSIX TZ の日付規則を読む。
fn parse_posix_rule(bytes: &[u8], index: usize) -> Result<(PosixRule, usize), TimeError> {
    let first = *bytes.get(index).ok_or(TimeError::InvalidFormat)?;
    let mut i = index;
    let kind = match first {
        b'M' => {
            i += 1;
            let (month, next) = parse_number(bytes, i)?;
            i = next;
            if i >= bytes.len() || bytes[i] != b'.' {
                return Err(TimeError::InvalidFormat);
            }
            i += 1;
            let (week, next) = parse_number(bytes, i)?;
            i = next;
            if i >= bytes.len() || bytes[i] != b'.' {
                return Err(TimeError::InvalidFormat);
            }
            i += 1;
            let (day, next) = parse_number(bytes, i)?;
            i = next;
            if !(1..=12).contains(&month) || !(1..=5).contains(&week) || day > 6 {
                return Err(TimeError::InvalidFormat);
            }
            PosixRuleKind::MonthWeekDay {
                month: month as u8,
                week: week as u8,
                day: day as u8,
            }
        }
        b'J' => {
            i += 1;
            let (n, next) = parse_number(bytes, i)?;
            i = next;
            if !(1..=365).contains(&n) {
                return Err(TimeError::InvalidFormat);
            }
            PosixRuleKind::JulianNoLeap(n as u16)
        }
        b'0'..=b'9' => {
            let (n, next) = parse_number(bytes, i)?;
            i = next;
            if n > 365 {
                return Err(TimeError::InvalidFormat);
            }
            PosixRuleKind::JulianLeap(n as u16)
        }
        _ => return Err(TimeError::InvalidFormat),
    };
    let time = if i < bytes.len() && bytes[i] == b'/' {
        i += 1;
        let (seconds, next) = parse_hms(bytes, i, 167)?;
        i = next;
        i32::try_from(seconds).map_err(|_| TimeError::InvalidFormat)?
    } else {
        2 * 3600
    };
    Ok((PosixRule { kind, time }, i))
}

/// 1970-01-01 からの日数を返す。
///
/// Howard Hinnant の `days_from_civil` と同じ式を使う。
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = (if year >= 0 { year } else { year - 399 }) / 400;
    let year_of_era = year - era * 400;
    let month_of_year = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_of_year + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// 1970-01-01 からの日数を年月日に戻す。
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = (if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    }) / 146_097;
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_of_year = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_of_year + 2) / 5 + 1;
    let month = month_of_year + if month_of_year < 10 { 3 } else { -9 };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month, day)
}

/// 1970-01-01 を 0 とする曜日を返す (0 が日曜)。
fn weekday_from_days(days: i64) -> i64 {
    (days + 4).rem_euclid(7)
}

/// うるう年かどうかを返す。
fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// 指定した年月の日数を返す。
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::TimeError;

    /// 日時のマイクロ秒を作る。
    fn micros(year: i64, month: i64, day: i64, hour: i64, minute: i64, second: i64) -> i64 {
        (days_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second)
            * MICROS_PER_SECOND
    }

    /// オフセットを検証する。
    fn assert_offset(name: &str, instant: i64, expected: i32) {
        assert_eq!(
            offset_at_utc(instant, name),
            Ok(expected),
            "オフセットが一致する: {name}"
        );
    }

    /// UTC からローカルへの変換を検証する。
    fn assert_utc_to_local(name: &str, instant: i64, expected: i64) {
        assert_eq!(
            utc_to_local(instant, name),
            Ok(expected),
            "ローカル時刻が一致する: {name}"
        );
    }

    /// ローカルから UTC への変換を検証する。
    fn assert_local_to_utc(name: &str, local: i64, expected: i64) {
        assert_eq!(
            local_to_utc(local, name),
            Ok(expected),
            "UTC の instant が一致する: {name}"
        );
    }

    #[test]
    fn exists_accepts_aliases_and_rejects_unknown_names() {
        for name in [
            "America/New_York",
            "america/new_york",
            "US/Eastern",
            "UTC",
            "utc",
            "Etc/UTC",
            "GMT",
            "Asia/Tokyo",
            "Europe/Dublin",
            "Australia/Lord_Howe",
        ] {
            assert!(exists(name), "タイムゾーンが存在する: {name}");
        }
        for name in [
            "Z",
            "z",
            "+05:30",
            "UTC+05:30",
            "Invalid/Zone",
            "",
            "Asia/Tokyo ",
        ] {
            assert!(!exists(name), "タイムゾーンが存在しない: {name}");
        }
    }

    #[test]
    fn timezone_table_is_sorted_case_insensitively() {
        for window in tzname::TZNAME_TO_OFFSET.windows(2) {
            let (first, _) = window[0];
            let (second, _) = window[1];
            assert_eq!(
                compare_ignore_ascii_case(first, second),
                core::cmp::Ordering::Less,
                "タイムゾーン名が大文字小文字を無視して昇順である: {first}, {second}"
            );
        }
    }

    #[test]
    fn offsets_match_duckdb_at_dst_boundaries_and_future_years() {
        assert_offset("America/New_York", micros(2024, 1, 15, 12, 0, 0), -18_000);
        assert_offset("America/New_York", micros(2024, 7, 15, 12, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2024, 3, 10, 6, 59, 59), -18_000);
        assert_offset("America/New_York", micros(2024, 3, 10, 7, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2024, 11, 3, 5, 59, 59), -14_400);
        assert_offset("America/New_York", micros(2024, 11, 3, 6, 0, 0), -18_000);
        assert_offset("America/New_York", micros(2040, 1, 1, 0, 0, 0), -18_000);
        assert_offset("America/New_York", micros(2040, 7, 1, 0, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2040, 3, 11, 6, 59, 59), -18_000);
        assert_offset("America/New_York", micros(2040, 3, 11, 7, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2040, 11, 4, 5, 59, 59), -14_400);
        assert_offset("America/New_York", micros(2040, 11, 4, 6, 0, 0), -18_000);
        assert_offset("America/New_York", micros(2100, 1, 1, 0, 0, 0), -18_000);
        assert_offset("America/New_York", micros(2100, 7, 1, 0, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2100, 3, 14, 6, 59, 59), -18_000);
        assert_offset("America/New_York", micros(2100, 3, 14, 7, 0, 0), -14_400);
        assert_offset("America/New_York", micros(2100, 11, 7, 5, 59, 59), -14_400);
        assert_offset("America/New_York", micros(2100, 11, 7, 6, 0, 0), -18_000);

        assert_offset("Europe/Dublin", micros(2024, 1, 15, 12, 0, 0), 0);
        assert_offset("Europe/Dublin", micros(2024, 7, 15, 12, 0, 0), 3_600);
        assert_offset("Europe/Dublin", micros(2024, 3, 31, 0, 59, 59), 0);
        assert_offset("Europe/Dublin", micros(2024, 3, 31, 1, 0, 0), 3_600);
        assert_offset("Europe/Dublin", micros(2024, 10, 27, 0, 59, 59), 3_600);
        assert_offset("Europe/Dublin", micros(2024, 10, 27, 1, 0, 0), 0);
        assert_offset("Europe/Dublin", micros(2040, 3, 25, 1, 0, 0), 3_600);
        assert_offset("Europe/Dublin", micros(2040, 10, 28, 1, 0, 0), 0);
        assert_offset("Europe/Dublin", micros(2100, 3, 28, 1, 0, 0), 3_600);
        assert_offset("Europe/Dublin", micros(2100, 10, 31, 1, 0, 0), 0);

        assert_offset("Australia/Sydney", micros(2024, 1, 1, 0, 0, 0), 39_600);
        assert_offset("Australia/Sydney", micros(2024, 7, 1, 0, 0, 0), 36_000);
        assert_offset("Australia/Sydney", micros(2024, 4, 6, 15, 59, 59), 39_600);
        assert_offset("Australia/Sydney", micros(2024, 4, 6, 16, 0, 0), 36_000);
        assert_offset("Australia/Sydney", micros(2024, 10, 5, 15, 59, 59), 36_000);
        assert_offset("Australia/Sydney", micros(2024, 10, 5, 16, 0, 0), 39_600);
        assert_offset("Australia/Sydney", micros(2040, 1, 1, 0, 0, 0), 39_600);
        assert_offset("Australia/Sydney", micros(2040, 7, 1, 0, 0, 0), 36_000);

        assert_offset(
            "Australia/Lord_Howe",
            micros(2024, 4, 6, 14, 59, 59),
            39_600,
        );
        assert_offset("Australia/Lord_Howe", micros(2024, 4, 6, 15, 0, 0), 37_800);
        assert_offset(
            "Australia/Lord_Howe",
            micros(2024, 10, 5, 15, 29, 59),
            37_800,
        );
        assert_offset(
            "Australia/Lord_Howe",
            micros(2024, 10, 5, 15, 30, 0),
            39_600,
        );

        assert_offset("Pacific/Apia", micros(2011, 12, 30, 9, 59, 59), -36_000);
        assert_offset("Pacific/Apia", micros(2011, 12, 30, 10, 0, 0), 50_400);
        assert_offset("Pacific/Apia", micros(2040, 7, 1, 0, 0, 0), 46_800);

        assert_offset("America/St_Johns", micros(2040, 3, 11, 5, 29, 59), -12_600);
        assert_offset("America/St_Johns", micros(2040, 3, 11, 5, 30, 0), -9_000);
        assert_offset("America/St_Johns", micros(2040, 11, 4, 4, 29, 59), -9_000);
        assert_offset("America/St_Johns", micros(2040, 11, 4, 4, 30, 0), -12_600);

        assert_offset("Pacific/Chatham", micros(2040, 1, 1, 0, 0, 0), 49_500);
        assert_offset("Pacific/Chatham", micros(2040, 7, 1, 0, 0, 0), 45_900);
        assert_offset("Pacific/Chatham", micros(2040, 9, 29, 13, 59, 59), 45_900);
        assert_offset("Pacific/Chatham", micros(2040, 9, 29, 14, 0, 0), 49_500);
        assert_offset("Pacific/Chatham", micros(2040, 3, 31, 13, 59, 59), 49_500);
        assert_offset("Pacific/Chatham", micros(2040, 3, 31, 14, 0, 0), 45_900);

        assert_offset("Asia/Kathmandu", micros(2040, 7, 1, 0, 0, 0), 20_700);
        assert_offset("Asia/Kolkata", micros(2040, 7, 1, 0, 0, 0), 19_800);
        assert_offset("Asia/Tokyo", micros(2040, 7, 1, 0, 0, 0), 32_400);
        assert_offset("Asia/Shanghai", micros(2040, 7, 1, 0, 0, 0), 28_800);
        assert_offset("Europe/Moscow", micros(2040, 7, 1, 0, 0, 0), 10_800);
        assert_offset("Europe/London", micros(2040, 7, 1, 0, 0, 0), 3_600);
        assert_offset("Europe/London", micros(2040, 1, 1, 0, 0, 0), 0);
        assert_offset("America/Asuncion", micros(2040, 7, 1, 0, 0, 0), -10_800);
        assert_offset("America/Sao_Paulo", micros(2040, 7, 1, 0, 0, 0), -10_800);

        assert_offset("Africa/Casablanca", micros(2026, 9, 20, 0, 59, 59), 3_600);
        assert_offset("Africa/Casablanca", micros(2026, 9, 20, 1, 0, 0), 0);
        assert_offset("Africa/Casablanca", micros(2040, 7, 1, 0, 0, 0), 0);

        assert_offset("Africa/Cairo", micros(2040, 4, 26, 21, 59, 59), 7_200);
        assert_offset("Africa/Cairo", micros(2040, 4, 26, 22, 0, 0), 10_800);
        assert_offset("Africa/Cairo", micros(2040, 10, 25, 20, 59, 59), 10_800);
        assert_offset("Africa/Cairo", micros(2040, 10, 25, 21, 0, 0), 7_200);
        assert_offset("Asia/Jerusalem", micros(2040, 3, 22, 23, 59, 59), 7_200);
        assert_offset("Asia/Jerusalem", micros(2040, 3, 23, 0, 0, 0), 10_800);
        assert_offset("Asia/Jerusalem", micros(2040, 10, 27, 22, 59, 59), 10_800);
        assert_offset("Asia/Jerusalem", micros(2040, 10, 27, 23, 0, 0), 7_200);
        assert_offset("Asia/Gaza", micros(2040, 3, 23, 23, 59, 59), 7_200);
        assert_offset("Asia/Gaza", micros(2040, 3, 24, 0, 0, 0), 10_800);
        assert_offset("Asia/Gaza", micros(2040, 10, 26, 22, 59, 59), 10_800);
        assert_offset("Asia/Gaza", micros(2040, 10, 26, 23, 0, 0), 7_200);

        for name in ["UTC", "Etc/UTC", "GMT"] {
            assert_offset(name, micros(2024, 1, 1, 0, 0, 0), 0);
            assert_offset(name, micros(2040, 7, 1, 0, 0, 0), 0);
            assert_offset(name, micros(2100, 1, 1, 0, 0, 0), 0);
        }
    }

    #[test]
    fn utc_to_local_matches_duckdb() {
        assert_utc_to_local(
            "America/New_York",
            micros(2024, 3, 10, 7, 0, 0),
            micros(2024, 3, 10, 3, 0, 0),
        );
        assert_utc_to_local(
            "America/New_York",
            micros(2024, 11, 3, 6, 0, 0),
            micros(2024, 11, 3, 1, 0, 0),
        );
        assert_utc_to_local(
            "America/New_York",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 6, 30, 20, 0, 0),
        );
        assert_utc_to_local(
            "America/New_York",
            micros(2040, 1, 1, 0, 0, 0),
            micros(2039, 12, 31, 19, 0, 0),
        );
        assert_utc_to_local(
            "America/New_York",
            micros(2100, 7, 1, 0, 0, 0),
            micros(2100, 6, 30, 20, 0, 0),
        );
        assert_utc_to_local(
            "America/New_York",
            micros(2100, 1, 1, 0, 0, 0),
            micros(2099, 12, 31, 19, 0, 0),
        );

        assert_utc_to_local(
            "Europe/Dublin",
            micros(2024, 1, 15, 12, 0, 0),
            micros(2024, 1, 15, 12, 0, 0),
        );
        assert_utc_to_local(
            "Europe/Dublin",
            micros(2024, 7, 15, 12, 0, 0),
            micros(2024, 7, 15, 13, 0, 0),
        );
        assert_utc_to_local(
            "Europe/Dublin",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 1, 0, 0),
        );
        assert_utc_to_local(
            "Europe/Dublin",
            micros(2100, 7, 1, 0, 0, 0),
            micros(2100, 7, 1, 1, 0, 0),
        );

        assert_utc_to_local(
            "Australia/Sydney",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 10, 0, 0),
        );
        assert_utc_to_local(
            "Australia/Sydney",
            micros(2040, 1, 1, 0, 0, 0),
            micros(2040, 1, 1, 11, 0, 0),
        );
        assert_utc_to_local(
            "Australia/Lord_Howe",
            micros(2024, 1, 1, 0, 0, 0),
            micros(2024, 1, 1, 11, 0, 0),
        );
        assert_utc_to_local(
            "Australia/Lord_Howe",
            micros(2024, 7, 1, 0, 0, 0),
            micros(2024, 7, 1, 10, 30, 0),
        );

        assert_utc_to_local(
            "Pacific/Apia",
            micros(2011, 12, 30, 10, 0, 0),
            micros(2011, 12, 31, 0, 0, 0),
        );
        assert_utc_to_local(
            "Pacific/Apia",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 13, 0, 0),
        );

        assert_utc_to_local(
            "America/St_Johns",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 6, 30, 21, 30, 0),
        );
        assert_utc_to_local(
            "Pacific/Chatham",
            micros(2040, 1, 1, 0, 0, 0),
            micros(2040, 1, 1, 13, 45, 0),
        );
        assert_utc_to_local(
            "Pacific/Chatham",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 12, 45, 0),
        );

        assert_utc_to_local(
            "Asia/Kathmandu",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 5, 45, 0),
        );
        assert_utc_to_local(
            "Asia/Kolkata",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 5, 30, 0),
        );
        assert_utc_to_local(
            "Asia/Tokyo",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 9, 0, 0),
        );
        assert_utc_to_local(
            "Asia/Shanghai",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 8, 0, 0),
        );
        assert_utc_to_local(
            "Europe/Moscow",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 3, 0, 0),
        );
        assert_utc_to_local(
            "Europe/London",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 1, 0, 0),
        );
        assert_utc_to_local(
            "America/Asuncion",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 6, 30, 21, 0, 0),
        );
        assert_utc_to_local(
            "Africa/Casablanca",
            micros(2026, 9, 20, 1, 0, 0),
            micros(2026, 9, 20, 1, 0, 0),
        );
        assert_utc_to_local(
            "Africa/Cairo",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 3, 0, 0),
        );
        assert_utc_to_local(
            "Asia/Jerusalem",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 3, 0, 0),
        );
        assert_utc_to_local(
            "Asia/Gaza",
            micros(2040, 7, 1, 0, 0, 0),
            micros(2040, 7, 1, 3, 0, 0),
        );
    }

    #[test]
    fn local_to_utc_matches_duckdb_for_gaps_folds_and_future_years() {
        assert_local_to_utc(
            "America/New_York",
            micros(2024, 3, 10, 2, 30, 0),
            micros(2024, 3, 10, 7, 30, 0),
        );
        assert_local_to_utc(
            "America/New_York",
            micros(2024, 11, 3, 1, 30, 0),
            micros(2024, 11, 3, 6, 30, 0),
        );
        assert_local_to_utc(
            "America/New_York",
            micros(2040, 3, 11, 2, 30, 0),
            micros(2040, 3, 11, 7, 30, 0),
        );
        assert_local_to_utc(
            "America/New_York",
            micros(2040, 11, 4, 1, 30, 0),
            micros(2040, 11, 4, 6, 30, 0),
        );
        assert_local_to_utc(
            "America/New_York",
            micros(2100, 3, 14, 2, 30, 0),
            micros(2100, 3, 14, 7, 30, 0),
        );
        assert_local_to_utc(
            "America/New_York",
            micros(2100, 11, 7, 1, 30, 0),
            micros(2100, 11, 7, 6, 30, 0),
        );

        assert_local_to_utc(
            "Europe/Dublin",
            micros(2024, 3, 31, 1, 30, 0),
            micros(2024, 3, 31, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/Dublin",
            micros(2024, 10, 27, 1, 30, 0),
            micros(2024, 10, 27, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/Dublin",
            micros(2040, 3, 25, 1, 30, 0),
            micros(2040, 3, 25, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/Dublin",
            micros(2040, 10, 28, 1, 30, 0),
            micros(2040, 10, 28, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/Dublin",
            micros(2100, 3, 28, 1, 30, 0),
            micros(2100, 3, 28, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/Dublin",
            micros(2100, 10, 31, 1, 30, 0),
            micros(2100, 10, 31, 1, 30, 0),
        );

        assert_local_to_utc(
            "Australia/Sydney",
            micros(2024, 10, 6, 2, 30, 0),
            micros(2024, 10, 5, 16, 30, 0),
        );
        assert_local_to_utc(
            "Australia/Sydney",
            micros(2024, 4, 7, 2, 30, 0),
            micros(2024, 4, 6, 16, 30, 0),
        );
        assert_local_to_utc(
            "Australia/Lord_Howe",
            micros(2024, 10, 6, 2, 15, 0),
            micros(2024, 10, 5, 15, 45, 0),
        );
        assert_local_to_utc(
            "Australia/Lord_Howe",
            micros(2024, 4, 7, 1, 45, 0),
            micros(2024, 4, 6, 15, 15, 0),
        );

        assert_local_to_utc(
            "Pacific/Apia",
            micros(2011, 12, 30, 12, 0, 0),
            micros(2011, 12, 30, 22, 0, 0),
        );
        assert_local_to_utc(
            "Pacific/Apia",
            micros(2011, 12, 31, 0, 0, 0),
            micros(2011, 12, 30, 10, 0, 0),
        );

        assert_local_to_utc(
            "America/St_Johns",
            micros(2040, 3, 11, 2, 30, 0),
            micros(2040, 3, 11, 6, 0, 0),
        );
        assert_local_to_utc(
            "America/St_Johns",
            micros(2040, 11, 4, 1, 30, 0),
            micros(2040, 11, 4, 5, 0, 0),
        );
        assert_local_to_utc(
            "Pacific/Chatham",
            micros(2040, 9, 30, 3, 0, 0),
            micros(2040, 9, 29, 14, 15, 0),
        );
        assert_local_to_utc(
            "Pacific/Chatham",
            micros(2040, 4, 1, 3, 0, 0),
            micros(2040, 3, 31, 14, 15, 0),
        );

        assert_local_to_utc(
            "Asia/Kathmandu",
            micros(2040, 7, 1, 12, 0, 0),
            micros(2040, 7, 1, 6, 15, 0),
        );
        assert_local_to_utc(
            "Asia/Tokyo",
            micros(2040, 7, 1, 12, 0, 0),
            micros(2040, 7, 1, 3, 0, 0),
        );
        assert_local_to_utc(
            "Africa/Casablanca",
            micros(2026, 3, 22, 2, 30, 0),
            micros(2026, 3, 22, 2, 30, 0),
        );
        assert_local_to_utc(
            "Africa/Casablanca",
            micros(2026, 9, 20, 1, 30, 0),
            micros(2026, 9, 20, 1, 30, 0),
        );

        assert_local_to_utc(
            "Africa/Cairo",
            micros(2040, 4, 27, 0, 30, 0),
            micros(2040, 4, 26, 22, 30, 0),
        );
        assert_local_to_utc(
            "Africa/Cairo",
            micros(2040, 10, 25, 23, 30, 0),
            micros(2040, 10, 25, 21, 30, 0),
        );
        assert_local_to_utc(
            "Asia/Jerusalem",
            micros(2040, 3, 23, 2, 30, 0),
            micros(2040, 3, 23, 0, 30, 0),
        );
        assert_local_to_utc(
            "Asia/Jerusalem",
            micros(2040, 10, 28, 1, 30, 0),
            micros(2040, 10, 27, 23, 30, 0),
        );
        assert_local_to_utc(
            "Asia/Gaza",
            micros(2040, 3, 24, 2, 30, 0),
            micros(2040, 3, 24, 0, 30, 0),
        );
        assert_local_to_utc(
            "Asia/Gaza",
            micros(2040, 10, 27, 1, 30, 0),
            micros(2040, 10, 26, 23, 30, 0),
        );
        assert_local_to_utc(
            "Europe/London",
            micros(2040, 3, 25, 1, 30, 0),
            micros(2040, 3, 25, 1, 30, 0),
        );
        assert_local_to_utc(
            "Europe/London",
            micros(2040, 10, 28, 1, 30, 0),
            micros(2040, 10, 28, 1, 30, 0),
        );
    }

    #[test]
    fn parses_negative_dst_posix_footer() {
        let Ok(tz) = PosixTz::parse("IST-1GMT0,M10.5.0,M3.5.0/1") else {
            panic!("負の DST の POSIX TZ フッターを解析できる");
        };
        assert_eq!(tz.std_offset, 3_600, "標準時は UTC+1 である");
        assert_eq!(tz.dst_offset, 0, "夏時間は UTC+0 である");
        assert!(tz.has_dst, "夏時間の規則がある");
        let cases = [
            (micros(2024, 1, 15, 12, 0, 0), 0),
            (micros(2024, 7, 15, 12, 0, 0), 3_600),
            (micros(2024, 3, 31, 0, 59, 59), 0),
            (micros(2024, 3, 31, 1, 0, 0), 3_600),
            (micros(2024, 10, 27, 0, 59, 59), 3_600),
            (micros(2024, 10, 27, 1, 0, 0), 0),
            (micros(2040, 7, 1, 0, 0, 0), 3_600),
            (micros(2100, 1, 1, 0, 0, 0), 0),
        ];
        for (instant, expected) in cases {
            assert_eq!(
                tz.offset_at_utc(instant.div_euclid(MICROS_PER_SECOND)),
                expected,
                "負の DST のオフセットが一致する"
            );
        }
    }

    #[test]
    fn parses_julian_rules_in_posix_footer() {
        let Ok(tz) = PosixTz::parse("EST5EDT,J60/2,J300/2") else {
            panic!("J の日付規則を解析できる");
        };
        assert_eq!(
            tz.offset_at_utc(micros(2024, 3, 1, 6, 59, 59).div_euclid(MICROS_PER_SECOND)),
            -18_000,
            "うるう年の J60 は 3 月 1 日である"
        );
        assert_eq!(
            tz.offset_at_utc(micros(2024, 3, 1, 7, 0, 0).div_euclid(MICROS_PER_SECOND)),
            -14_400,
            "うるう年の J60 に夏時間が始まる"
        );
        assert_eq!(
            tz.offset_at_utc(micros(2024, 10, 27, 5, 59, 59).div_euclid(MICROS_PER_SECOND)),
            -14_400,
            "J300 の直前は夏時間である"
        );
        assert_eq!(
            tz.offset_at_utc(micros(2024, 10, 27, 6, 0, 0).div_euclid(MICROS_PER_SECOND)),
            -18_000,
            "J300 に標準時へ戻る"
        );

        let Ok(tz) = PosixTz::parse("EST5EDT,59/2,300/2") else {
            panic!("0 始まりの日付規則を解析できる");
        };
        assert_eq!(
            tz.offset_at_utc(micros(2024, 2, 29, 6, 59, 59).div_euclid(MICROS_PER_SECOND)),
            -18_000,
            "うるう年の 2 月 29 日の直前は標準時である"
        );
        assert_eq!(
            tz.offset_at_utc(micros(2024, 2, 29, 7, 0, 0).div_euclid(MICROS_PER_SECOND)),
            -14_400,
            "0 始まりの 59 日目に夏時間が始まる"
        );
    }

    #[test]
    fn all_bundled_zones_parse_and_convert() {
        let instants = [
            micros(2024, 1, 1, 0, 0, 0),
            micros(2040, 7, 1, 0, 0, 0),
            micros(2100, 1, 1, 0, 0, 0),
        ];
        for &(name, _) in tzname::TZNAME_TO_OFFSET {
            let Some(data) = zone_data(name) else {
                panic!("TZif データがある: {name}");
            };
            let Ok(tzif) = Tzif::parse(data) else {
                panic!("TZif を解析できる: {name}");
            };
            for &instant in &instants {
                let Ok(_) = tzif.offset_at_utc_micros(instant) else {
                    panic!("オフセットを返せる: {name}");
                };
                let Ok(_) = tzif.resolve_local(instant) else {
                    panic!("ローカル時刻を解決できる: {name}");
                };
            }
        }
    }

    #[test]
    fn unknown_names_and_out_of_range_values_return_errors() {
        assert_eq!(
            offset_at_utc(0, "Invalid/Zone"),
            Err(TimeError::InvalidFormat),
            "未知名は InvalidFormat になる"
        );
        assert_eq!(
            utc_to_local(0, "Z"),
            Err(TimeError::InvalidFormat),
            "Z は未知名として拒否する"
        );
        assert_eq!(
            local_to_utc(0, "+05:30"),
            Err(TimeError::InvalidFormat),
            "オフセット文字列は未知名として拒否する"
        );
        assert_eq!(
            utc_to_local(i64::MAX, "Asia/Tokyo"),
            Err(TimeError::OutOfRange),
            "オフセットの加算が範囲外になる"
        );
        assert_eq!(
            local_to_utc(i64::MIN, "Asia/Tokyo"),
            Err(TimeError::OutOfRange),
            "オフセットの減算が範囲外になる"
        );
    }
}
