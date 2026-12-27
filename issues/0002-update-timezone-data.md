# タイムゾーンデータを IANA から自前で生成して更新する

- Created: 2026-12-27
- Completed: 2026-12-27
- Branch: feature/update-timezone-data
- Polished: {YYYY-MM-DD}

## 目的

同梱している IANA Time Zone Database のデータを、jiff-tzdb の複製に頼らず IANA のリリースから自前で生成して更新できるようにする。あわせて、新しいリリースが出たときに更新が必要なことを定期チェックで検知する。

## 現状

- `ake-sql/timezone/` のデータは `jiff-tzdb` 0.1.10 から複製した `concatenated-zoneinfo.dat` と `tzname.rs` であり、更新手順が文書化されていない
- IANA の新しいリリースへの追随が `jiff-tzdb` の更新状況に依存し、`jiff-tzdb` が更新されなくなった場合はデータを更新できない
- 同梱するタイムゾーンデータが古くなったことを検知する仕組みがない

## 設計方針

`ake-sql/scripts/generate_timezone.py` を追加し、指定したバージョンの IANA の `tzdata` と `tzcode` を取得して、同じリリースの `zic` で rearguard と slim 形式の TZif を生成する。重複する TZif を排除して連結し、`concatenated-zoneinfo.dat`、`tzname.rs`、`VERSION`、`LICENSE` を書き出す。

更新の検知は GitHub Actions の週次 workflow で `https://data.iana.org/time-zones/tzdb/version` と `VERSION` を比較して行う。リポジトリの issues は無効なため issue は作成せず、workflow の失敗で検知する。

## 完了条件

- 生成スクリプトで IANA 2026f から現在のデータを再現できる
- `ake-sql/timezone/` のデータとライセンスと README が IANA 由来になっている
- 週次でタイムゾーンデータの更新を確認する workflow がある
- 関連するテストと lint が通る

## 解決方法

- `ake-sql/scripts/generate_timezone.py` を追加し、`ake-sql/timezone/` のデータを IANA 2026f から再生成した
- `ake-sql/timezone/README.md` に生成方法と更新方針を記載し、`ake-sql/src/timezone.rs` と `docs/SQL.md` の記述を IANA 由来に更新した
- `.github/workflows/tzdata-check.yml` を追加した
- `cargo test --workspace`、`cargo clippy -p ake-sql --all-targets -- -D warnings`、`cargo doc`、`cargo fmt --all -- --check` で確認した
