# タイムゾーンデータ

このディレクトリのデータは、Ake の SQL エンジンに IANA タイムゾーン名の変換を
同梱するためのものである。新しい依存クレートは使わず、データだけをベンダーしている。

## 出典

- `jiff-tzdb` 0.1.10 (https://crates.io/crates/jiff-tzdb/0.1.10)
- 同クレートが同梱する IANA Time Zone Database 2026f の TZif データ
- `concatenated-zoneinfo.dat`: 同クレートの `concatenated-zoneinfo.dat` をそのまま複製した。
- `tzname.rs`: 同クレートの `tzname.rs` から `VERSION` の行だけを除いて複製した。
  タイムゾーン名と `concatenated-zoneinfo.dat` の範囲の対応表である。
- `README-jiff-tzdb.md`: 同クレートの README をそのまま複製した。データの生成方法
  (IANA の data-only 配布、rearguard、slim 形式) はこちらを参照すること。

## ライセンス

`jiff-tzdb` 0.1.10 は Unlicense と MIT のデュアルライセンスである。同クレートの
`COPYING`、`LICENSE-MIT`、`UNLICENSE` をこのディレクトリに同梱している。

- `COPYING`: デュアルライセンスの案内
- `LICENSE-MIT`: MIT ライセンス
- `UNLICENSE`: Unlicense

## データの形式

`concatenated-zoneinfo.dat` は、各タイムゾーンの TZif バイナリを連結したものである。
`tzname.rs` の `TZNAME_TO_OFFSET` が、タイムゾーン名からこのファイル内の範囲を引く。
TZif の解析と POSIX TZ フッターの解釈は `ake-sql/src/timezone.rs` で行う。

`jiff-tzdb` 0.1.10 のデータは rearguard 形式のため、`Europe/Dublin` のフッターは
`GMT0IST,M3.5.0/1,M10.5.0` になる。負の DST を表す
`IST-1GMT0,M10.5.0,M3.5.0/1` 形式も `timezone.rs` の POSIX TZ パーサーで扱える。
