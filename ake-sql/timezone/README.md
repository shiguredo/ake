# タイムゾーンデータ

このディレクトリのデータは、Ake の SQL エンジンに IANA タイムゾーン名の変換を
同梱するためのものである。新しい依存クレートは使わず、IANA Time Zone Database から
生成したデータだけをベンダーしている。

## 出典

- IANA Time Zone Database (https://www.iana.org/time-zones)
- 同梱するバージョンは `VERSION` に記録する。
- `concatenated-zoneinfo.dat`: 各タイムゾーンの TZif バイナリから重複するものを除いて
  連結したもの。
- `tzname.rs`: タイムゾーン名と `concatenated-zoneinfo.dat` の範囲の対応表。
- `LICENSE`: IANA Time Zone Database のライセンス (パブリックドメイン)。

`ake-sql/src/timezone.rs` が TZif の解析と POSIX TZ フッターの解釈を行う。

## 生成方法

`ake-sql/scripts/generate_timezone.py` で生成する。手で編集しない。

    python3 ake-sql/scripts/generate_timezone.py 2026f

スクリプトは IANA のリリースページから `tzdata<version>.tar.gz` と
`tzcode<version>.tar.gz` を取得し、tzdata と同じリリースの tzcode に含まれる `zic` を
ビルドして使う。Python 3、C コンパイラ、`make`、`awk` が必要である。`--zic` で
インストール済みの `zic` を指定することもできる。

データは rearguard と slim 形式で生成する。同じリリースの tzcode の `zic` を使うと
出力は再現する。異なるバージョンの `zic` を使うと TZif のバイト列は変わることがあるが、
オフセットの結果は変わらない。

生成したあとはテストを実行する。

    cargo test --workspace

## 更新方針

IANA の新しいリリースは不定期に年に数回公開される。`VERSION` と
https://data.iana.org/time-zones/tzdb/version を週次で比較する GitHub Actions の
workflow があり、差があればジョブが失敗する。失敗したらスクリプトで生成し直し、
Ake のリリースに含める。実行時に自動で更新することはない。

## データの形式

`concatenated-zoneinfo.dat` は、各タイムゾーンの TZif バイナリを連結したものである。
`tzname.rs` の `TZNAME_TO_OFFSET` が、タイムゾーン名からこのファイル内の範囲を引く。
TZif の解析と POSIX TZ フッターの解釈は `ake-sql/src/timezone.rs` で行う。

slim 形式は将来の遷移を POSIX TZ フッターで表すため、通常の夏時間のルールは
データを更新しなくても将来にわたって計算できる。更新が必要になるのは、地域の
ルール変更や新しいタイムゾーンが追加されたときである。

rearguard 形式のため、`Europe/Dublin` のフッターは
`GMT0IST,M3.5.0/1,M10.5.0` になる。負の DST を表す
`IST-1GMT0,M10.5.0,M3.5.0/1` 形式も `timezone.rs` の POSIX TZ パーサーで扱える。
