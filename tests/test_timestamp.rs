//! `timestamp` モジュールのエラーパスと境界を検証する単体テスト。
//!
//! 正しい表記が正しいマイクロ秒になることは、Property-Based Testing で確かめている。

use ake::timestamp;

/// RFC 3339 の形に合わない文字列は拒否される。
#[test]
fn malformed_rfc3339_is_rejected() {
    for text in [
        "",
        // オフセットがない
        "2026-12-01T00:00:00",
        "2026-12-01T00:00:00.5",
        // 日付だけ、時刻だけ
        "2026-12-01",
        "00:00:00Z",
        // 秒がない
        "2026-12-01T00:00Z",
        // 日付と時刻を空白で区切っている
        "2026-12-01 00:00:00Z",
        // 区切り文字が違う
        "2026/12/01T00:00:00Z",
        "2026-12-01T00.00.00Z",
        // 桁数が違う
        "26-12-01T00:00:00Z",
        "02026-12-01T00:00:00Z",
        "2026-1-01T00:00:00Z",
        "2026-12-1T00:00:00Z",
        "2026-12-01T0:00:00Z",
        // 小数点の後に数字がない
        "2026-12-01T00:00:00.Z",
        // 小数点がカンマである (ISO 8601 では許されるが、RFC 3339 では許されない)
        "2026-12-01T00:00:00,5Z",
        // オフセットにコロンがない、分がない
        "2026-12-01T00:00:00+0900",
        "2026-12-01T00:00:00+09",
        // 末尾に余分な文字がある
        "2026-12-01T00:00:00Z ",
        "2026-12-01T00:00:00ZZ",
        "2026-12-01T00:00:00+09:00Z",
        // 先頭に余分な文字がある
        " 2026-12-01T00:00:00Z",
        "+2026-12-01T00:00:00Z",
        // 数字ではない文字 (符号や全角の数字) が数字の位置にある
        "2026-12-01T00:00:-1Z",
        "２０２６-12-01T00:00:00Z",
        // ISO 8601 の別の表記 (週番号、年間通算日、区切りなし)
        "2026-W49-2T00:00:00Z",
        "2026-335T00:00:00Z",
        "20261201T000000Z",
    ] {
        assert_eq!(timestamp::from_rfc3339(text), None, "入力: {text:?}");
    }
}

/// 存在しない日付と時刻は拒否される。
#[test]
fn nonexistent_date_and_time_are_rejected() {
    for text in [
        // 月と日の範囲
        "2026-00-01T00:00:00Z",
        "2026-13-01T00:00:00Z",
        "2026-12-00T00:00:00Z",
        "2026-12-32T00:00:00Z",
        "2026-11-31T00:00:00Z",
        // うるう年ではない年の 2 月 29 日 (100 で割り切れて 400 で割り切れない年を含む)
        "2025-02-29T00:00:00Z",
        "1900-02-29T00:00:00Z",
        "2024-02-30T00:00:00Z",
        // 時・分の範囲
        "2026-12-01T24:00:00Z",
        "2026-12-01T00:60:00Z",
        // うるう秒は、保存先の型で表現できないため拒否する
        "2016-12-31T23:59:60Z",
        "2026-12-01T00:00:61Z",
        // オフセットの範囲
        "2026-12-01T00:00:00+24:00",
        "2026-12-01T00:00:00-00:60",
    ] {
        assert_eq!(timestamp::from_rfc3339(text), None, "入力: {text:?}");
    }
}

/// 受け付ける範囲の両端と、うるう年の 2 月 29 日は受け付けられる。
#[test]
fn boundary_dates_are_accepted() {
    let cases = [
        // 年の両端
        ("0000-01-01T00:00:00Z", -62_167_219_200_000_000),
        ("9999-12-31T23:59:59.999999Z", 253_402_300_799_999_999),
        // オフセットによって、年の範囲の外側の時刻になる
        ("0000-01-01T00:00:00+23:59", -62_167_305_540_000_000),
        ("9999-12-31T23:59:59-23:59", 253_402_387_139_000_000),
        // 400 で割り切れる年と、4 で割り切れる年は、うるう年である
        ("2000-02-29T00:00:00Z", 951_782_400_000_000),
        ("2024-02-29T00:00:00Z", 1_709_164_800_000_000),
        // オフセットが不明な UTC を表す "-00:00" は、"Z" と同じである
        ("1970-01-01T00:00:00-00:00", 0),
    ];
    for (text, expected) in cases {
        assert_eq!(
            timestamp::from_rfc3339(text),
            Some(expected),
            "入力: {text}"
        );
    }
}

/// JSON の数値の形に合わない文字列は拒否される。
#[test]
fn malformed_numbers_are_rejected() {
    for text in [
        "", "-", "+1", "01", "-01", "1.", ".5", "1e", "1e+", "1e-", "1.5.5", "1e1.5", "1 ", " 1",
        "1_000", "0x10", "NaN", "Infinity", "１",
    ] {
        assert_eq!(timestamp::from_unix_seconds(text), None, "入力: {text:?}");
        assert_eq!(timestamp::from_unix_millis(text), None, "入力: {text:?}");
    }
}

/// 結果が符号付き 64 bit のマイクロ秒に収まる限界までは受け付けられ、それを超えると拒否される。
#[test]
fn numbers_are_bounded_by_the_microsecond_range() {
    // 秒
    assert_eq!(
        timestamp::from_unix_seconds("9223372036854.775807"),
        Some(i64::MAX)
    );
    assert_eq!(timestamp::from_unix_seconds("9223372036854.775808"), None);
    assert_eq!(
        timestamp::from_unix_seconds("-9223372036854.775808"),
        Some(i64::MIN)
    );
    // 切り捨てた桁があると、負の無限大の方向へ 1 つ進むため、最小値を下回る
    assert_eq!(timestamp::from_unix_seconds("-9223372036854.7758081"), None);
    // ミリ秒
    assert_eq!(
        timestamp::from_unix_millis("9223372036854775.807"),
        Some(i64::MAX)
    );
    assert_eq!(timestamp::from_unix_millis("9223372036854775.808"), None);
    assert_eq!(
        timestamp::from_unix_millis("-9223372036854775.808"),
        Some(i64::MIN)
    );
}

/// 桁数の多い指数でも、あふれずに正しい結果になる。
#[test]
fn huge_exponents_do_not_overflow() {
    let huge = "9".repeat(60);
    // ゼロは、指数がどれだけ大きくてもゼロである
    assert_eq!(timestamp::from_unix_seconds(&format!("0e{huge}")), Some(0));
    assert_eq!(
        timestamp::from_unix_seconds(&format!("0.000e{huge}")),
        Some(0)
    );
    // ゼロでない値は、指数が大きければ範囲を超える
    assert_eq!(timestamp::from_unix_seconds(&format!("1e{huge}")), None);
    assert_eq!(timestamp::from_unix_seconds(&format!("0.001e{huge}")), None);
    // 指数が小さければ、切り捨てによってゼロ (負の値では -1) になる
    assert_eq!(timestamp::from_unix_seconds(&format!("1e-{huge}")), Some(0));
    assert_eq!(
        timestamp::from_unix_seconds(&format!("-1e-{huge}")),
        Some(-1)
    );
    // 桁数の多い値でも、切り捨てる桁を正しく見る
    let long = format!("0.{}1", "0".repeat(1000));
    assert_eq!(timestamp::from_unix_seconds(&long), Some(0));
    assert_eq!(timestamp::from_unix_seconds(&format!("-{long}")), Some(-1));
    assert_eq!(
        timestamp::from_unix_seconds(&format!("1{}", "0".repeat(1000))),
        None
    );
}
