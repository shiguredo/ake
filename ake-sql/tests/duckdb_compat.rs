//! DuckDB 2.0.1 との差分テスト。
//!
//! Ake SQL は DuckDB-Wasm 互換 SQL の一部を実装している。`docs/SQL.md` に記載した
//! 既知の差異 (例: `upper('ß')`、正規表現の Unicode クラス、JSON の正規化、浮動小数点
//! 集計の加算順序、`arg_max` の同値時の選択) を除き、同じスキーマ、同じ行、同じ SQL
//! に対して DuckDB と同じ列名、型、行順、値を返すことを確かめる。
//!
//! DuckDB CLI の v2.0.1 をオラクルにする。DuckDB が無い環境ではテストをスキップする。
//! CI では環境変数 `AKE_REQUIRE_DUCKDB` を設定して、DuckDB が無い場合を失敗にする。
//! タイムゾーンのケースは DuckDB の ICU 拡張を使う。CI では事前に `INSTALL icu;` を
//! 実行する。Ake 側の実行は `tests/helpers/batch.rs` を通すため、各 SQL について
//! 入力バッチの分割とストリーミングの一致もあわせて検証する。

#[path = "helpers/duckdb.rs"]
mod duckdb;

use ake_sql::batch::Batch;
use ake_sql::decimal::Decimal;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

use duckdb::TestTable;

/// `events` テーブルのスキーマ。
fn events_schema() -> TableSchema {
    TableSchema {
        name: String::from("events"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("kind"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("score"),
                data_type: Type::Float64,
                nullable: true,
            },
            ColumnDef {
                name: String::from("small"),
                data_type: Type::Float32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("flag"),
                data_type: Type::Boolean,
                nullable: true,
            },
            ColumnDef {
                name: String::from("huge"),
                data_type: Type::Int128,
                nullable: true,
            },
            ColumnDef {
                name: String::from("payload"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("blob"),
                data_type: Type::Binary,
                nullable: true,
            },
            ColumnDef {
                name: String::from("dec"),
                data_type: Type::Decimal {
                    precision: 10,
                    scale: 2,
                },
                nullable: true,
            },
        ],
    }
}

/// `events` テーブルの行。
fn events_table() -> TestTable {
    let payload_offer = String::from(
        "{\"signaling\":{\"type\":\"offer\",\"codec\":\"opus\"},\"bytes\":120,\"ok\":true,\"tags\":[\"a\",\"b\"],\"none\":null}",
    );
    let payload_answer =
        String::from("{\"signaling\":{\"type\":\"answer\"},\"bytes\":80,\"ok\":false}");
    let payload_vp8 =
        String::from("{\"signaling\":{\"type\":\"offer\",\"codec\":\"vp8\"},\"bytes\":240}");
    let batch = Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("audio")),
                Value::Int32(10),
                Value::Float64(0.5),
                Value::Float32(0.25),
                Value::Boolean(true),
                Value::Int128(100),
                Value::Varchar(payload_offer),
                Value::Binary(vec![0x01, 0x02, 0xFF]),
                Value::Decimal(Decimal::new(125, 10, 2).expect("桁数の範囲に収めている")),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("audio")),
                Value::Int32(20),
                Value::Float64(1.5),
                Value::Float32(0.5),
                Value::Boolean(false),
                Value::Int128(200),
                Value::Varchar(payload_answer),
                Value::Binary(vec![0xFF]),
                Value::Decimal(Decimal::new(250, 10, 2).expect("桁数の範囲に収めている")),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("video")),
                Value::Int32(30),
                Value::Float64(2.5),
                Value::Float32(1.5),
                Value::Boolean(true),
                Value::Int128(300),
                Value::Varchar(payload_vp8),
                Value::Binary(vec![0x41, 0x42]),
                Value::Decimal(Decimal::new(-375, 10, 2).expect("桁数の範囲に収めている")),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("video")),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ],
        &[
            Type::Int64,
            Type::Varchar,
            Type::Int32,
            Type::Float64,
            Type::Float32,
            Type::Boolean,
            Type::Int128,
            Type::Varchar,
            Type::Binary,
            Type::Decimal {
                precision: 10,
                scale: 2,
            },
        ],
    )
    .expect("バッチを作れる");
    TestTable::new(events_schema(), batch)
}

/// `labels` テーブルのスキーマと行。
fn labels_table() -> TestTable {
    let schema = TableSchema {
        name: String::from("labels"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("extra"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    };
    let batch = Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("alpha")),
                Value::Int32(100),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("beta")),
                Value::Int32(200),
            ],
            vec![Value::Int64(3), Value::Null, Value::Null],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる");
    TestTable::new(schema, batch)
}

/// `left_table` と `right_table` のスキーマと行。
fn set_tables() -> [TestTable; 2] {
    let left_schema = TableSchema {
        name: String::from("left_table"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("name"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("score"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    };
    let left_batch = Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("a")),
                Value::Int32(10),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("b")),
                Value::Int32(20),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("c")),
                Value::Int32(30),
            ],
            vec![
                Value::Int64(3),
                Value::Varchar(String::from("d")),
                Value::Null,
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる");
    let right_schema = TableSchema {
        name: String::from("right_table"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("label"),
                data_type: Type::Varchar,
                nullable: true,
            },
            ColumnDef {
                name: String::from("value"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    };
    let right_batch = Batch::from_rows(
        vec![
            vec![
                Value::Int64(1),
                Value::Varchar(String::from("x")),
                Value::Int32(100),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("y")),
                Value::Int32(200),
            ],
            vec![
                Value::Int64(2),
                Value::Varchar(String::from("z")),
                Value::Int32(300),
            ],
            vec![
                Value::Int64(4),
                Value::Varchar(String::from("w")),
                Value::Int32(400),
            ],
        ],
        &[Type::Int64, Type::Varchar, Type::Int32],
    )
    .expect("バッチを作れる");
    [
        TestTable::new(left_schema, left_batch),
        TestTable::new(right_schema, right_batch),
    ]
}

/// `numbers` テーブルのスキーマと行。
fn numbers_table() -> TestTable {
    let schema = TableSchema {
        name: String::from("numbers"),
        columns: vec![ColumnDef {
            name: String::from("n"),
            data_type: Type::Int32,
            nullable: false,
        }],
    };
    let rows: Vec<Vec<Value>> = (1..=5).map(|n| vec![Value::Int32(n)]).collect();
    let batch = Batch::from_rows(rows, &[Type::Int32]).expect("バッチを作れる");
    TestTable::new(schema, batch)
}

/// `sales` テーブルのスキーマと行。
fn sales_table() -> TestTable {
    let schema = TableSchema {
        name: String::from("sales"),
        columns: vec![
            ColumnDef {
                name: String::from("empid"),
                data_type: Type::Int32,
                nullable: false,
            },
            ColumnDef {
                name: String::from("dept"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("jan"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("feb"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("mar"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    };
    let batch = Batch::from_rows(
        vec![
            vec![
                Value::Int32(1),
                Value::Varchar(String::from("electronics")),
                Value::Int32(1),
                Value::Int32(2),
                Value::Int32(3),
            ],
            vec![
                Value::Int32(2),
                Value::Varchar(String::from("clothes")),
                Value::Int32(10),
                Value::Int32(20),
                Value::Int32(30),
            ],
            vec![
                Value::Int32(3),
                Value::Varchar(String::from("cars")),
                Value::Int32(100),
                Value::Null,
                Value::Int32(300),
            ],
        ],
        &[
            Type::Int32,
            Type::Varchar,
            Type::Int32,
            Type::Int32,
            Type::Int32,
        ],
    )
    .expect("バッチを作れる");
    TestTable::new(schema, batch)
}

#[test]
fn expressions_match_duckdb() {
    // 式、算術、比較、論理、CASE、CAST、LIKE、||、JSON 抽出の結果と型が DuckDB と一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT id, kind FROM events ORDER BY id",
            "SELECT id, value + 1 AS plus FROM events ORDER BY id",
            "SELECT id, value - 5 AS minus, value * 2 AS times, value // 3 AS div, value % 3 AS rem FROM events ORDER BY id",
            "SELECT id, value / 4 AS ratio FROM events ORDER BY id",
            "SELECT id, value = 10 AS eq, value <> 10 AS ne, value < 20 AS lt, value >= 20 AS ge FROM events ORDER BY id",
            "SELECT id, flag AND value > 10 AS a, flag OR value > 20 AS o, NOT flag AS n FROM events ORDER BY id",
            "SELECT id, value IS NULL AS is_null, value IS NOT NULL AS not_null FROM events ORDER BY id",
            "SELECT id, value IS DISTINCT FROM 10 AS distinct_from, value IS NOT DISTINCT FROM 10 AS not_distinct_from FROM events ORDER BY id",
            "SELECT id, value IS DISTINCT FROM NULL AS distinct_from_null, NULL IS DISTINCT FROM NULL AS null_distinct FROM events ORDER BY id",
            "SELECT id, CAST('NaN' AS DOUBLE) IS DISTINCT FROM CAST('NaN' AS DOUBLE) AS n FROM events ORDER BY id",
            "SELECT id, [1, NULL] IS DISTINCT FROM [1, NULL] AS l FROM events ORDER BY id",
            "SELECT id, 1 IS DISTINCT FROM 1.0 AS t FROM events ORDER BY id",
            "SELECT id, true IS DISTINCT FROM false = false AS p FROM events ORDER BY id",
            "SELECT id, value IN (10, 30) AS in_list, value NOT IN (10, 30) AS not_in FROM events ORDER BY id",
            "SELECT id, value BETWEEN 10 AND 20 AS bt FROM events ORDER BY id",
            "SELECT id, CASE WHEN value IS NULL THEN 'missing' WHEN value > 20 THEN 'high' ELSE 'low' END AS label FROM events ORDER BY id",
            "SELECT id, CASE kind WHEN 'audio' THEN 1 WHEN 'video' THEN 2 ELSE 0 END AS code FROM events ORDER BY id",
            "SELECT id, COALESCE(value, -1) AS v FROM events ORDER BY id",
            "SELECT id, CAST(value AS BIGINT) AS v FROM events ORDER BY id",
            "SELECT id, CAST(value AS DOUBLE) AS v FROM events ORDER BY id",
            "SELECT id, CAST(value AS VARCHAR) AS v FROM events ORDER BY id",
            "SELECT id, TRY_CAST(CAST(value AS VARCHAR) AS INTEGER) AS v FROM events ORDER BY id",
            "SELECT id, kind LIKE 'a%' AS a, kind ILIKE 'A%' AS ai FROM events ORDER BY id",
            "SELECT id, id || ':' || kind AS s FROM events ORDER BY id",
            "SELECT id, flag || 'x' AS s FROM events ORDER BY id",
            "SELECT id, value || 'x' AS s FROM events ORDER BY id",
            "SELECT id, huge || 'x' AS s FROM events ORDER BY id",
            "SELECT id, payload ->> '$.signaling.type' AS t, payload ->> '$.bytes' AS b, payload ->> '$.ok' AS ok FROM events ORDER BY id",
            "SELECT id, payload ->> '$.missing' AS m FROM events ORDER BY id",
            "SELECT id, payload ->> '$.tags[0]' AS t, payload ->> '$.none' AS n FROM events ORDER BY id",
            "SELECT id, dec > 2.0 AS d FROM events ORDER BY id",
            "SELECT id FROM events WHERE flag ORDER BY id",
            "SELECT id FROM events WHERE NOT flag ORDER BY id",
            "SELECT id, COALESCE(NULL, value, 0) AS v FROM events ORDER BY id",
            "SELECT id, CASE WHEN value BETWEEN 10 AND 20 THEN 'low' WHEN value > 20 THEN 'high' ELSE 'other' END AS c FROM events ORDER BY id",
            "SELECT id, dec || 'x' AS s FROM events ORDER BY id",
            "SELECT id, CAST(flag AS INTEGER) AS f FROM events ORDER BY id",
            "SELECT id, CAST(score AS INTEGER) AS s FROM events ORDER BY id",
            "SELECT id, CAST(huge AS BIGINT) AS h FROM events ORDER BY id",
            "SELECT id, TRY_CAST('abc' AS INTEGER) AS v FROM events ORDER BY id",
            "SELECT id, TRY_CAST('999999999999999999999999' AS BIGINT) AS v FROM events ORDER BY id",
            "SELECT id, CAST(TRUE AS VARCHAR) AS s FROM events ORDER BY id",
            "SELECT id, CAST(123 AS VARCHAR) AS s FROM events ORDER BY id",
            "SELECT id, payload ->> '$.signaling' AS s FROM events ORDER BY id",
            "SELECT string_agg(kind, ',') AS kinds FROM events",
            "SELECT string_agg(kind, NULL) AS kinds FROM events",
            "SELECT string_agg(kind, ',') FILTER (WHERE value > 10) AS kinds FROM events",
            "SELECT id, string_agg(kind, ',') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS kinds FROM events ORDER BY id",
        ],
    );
}

#[test]
fn scalar_functions_match_duckdb() {
    // 文字列関数、正規表現関数、JSON 文字列抽出の結果と型が DuckDB と一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT id, lower(kind) AS l, upper(kind) AS u, length(kind) AS n FROM events ORDER BY id",
            "SELECT id, split_part('a,b,c', ',', 2) AS s FROM events ORDER BY id",
            "SELECT id, split_part(payload ->> '$.signaling.type', '-', 1) AS s FROM events ORDER BY id",
            "SELECT id, regexp_matches(kind, '^a') AS m FROM events ORDER BY id",
            "SELECT id, regexp_full_match(kind, 'audio|video') AS m FROM events ORDER BY id",
            "SELECT id, regexp_matches(kind, '^A', 'i') AS m FROM events ORDER BY id",
            "SELECT id, regexp_extract(kind, '(a)(u)', 1) AS e FROM events ORDER BY id",
            "SELECT id, regexp_extract(kind, 'a(u)', 0) AS e FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.signaling.type') AS t FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.signaling.codec') AS c FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.tags[0]') AS t FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.bytes') AS b FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.ok') AS o FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.none') AS n FROM events ORDER BY id",
            "SELECT id FROM events WHERE payload ->> '$.ok' = 'true' ORDER BY id",
            "SELECT id, split_part('a,b,c', ',', -1) AS s FROM events ORDER BY id",
            "SELECT id, split_part('a,b,c', ',', 0) AS s FROM events ORDER BY id",
            "SELECT id, split_part('abc', '', 2) AS s FROM events ORDER BY id",
            "SELECT id, regexp_matches(kind, 'a.u', 's') AS m FROM events ORDER BY id",
            "SELECT id, regexp_matches(kind, 'a.u', 'l') AS m FROM events ORDER BY id",
            "SELECT id, regexp_matches(kind, 'AUDIO', 'i') AS m FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '/signaling/type') AS t FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.signaling') AS s FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.tags[#-1]') AS t FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.tags[-1]') AS t FROM events ORDER BY id",
            "SELECT id, json_extract_string('[10,20,30]', 1) AS v FROM events ORDER BY id",
            "SELECT id, json_extract_string(payload, '$.signaling.type') || '!' AS s FROM events ORDER BY id",
        ],
    );
}

#[test]
fn aggregates_match_duckdb() {
    // 集計、GROUP BY、HAVING、DISTINCT、FILTER、ORDER BY の NULL の位置が DuckDB と一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT count(*) AS n, count(value) AS nv, sum(value) AS s, min(value) AS mn, max(value) AS mx FROM events",
            "SELECT kind, count(*) AS n, sum(value) AS s, min(value) AS mn, max(value) AS mx FROM events GROUP BY kind ORDER BY kind",
            "SELECT kind, count(*) AS n FROM events GROUP BY kind HAVING count(*) > 1 ORDER BY kind",
            "SELECT DISTINCT kind FROM events ORDER BY kind",
            "SELECT count(DISTINCT value) AS n, count(DISTINCT kind) AS nk FROM events",
            "SELECT count(*) FILTER (WHERE flag) AS n, sum(value) FILTER (WHERE flag) AS s FROM events",
            "SELECT kind, count(*) AS n FROM events GROUP BY ALL ORDER BY kind",
            "SELECT id, value FROM events ORDER BY value ASC NULLS FIRST, id",
            "SELECT id, value FROM events ORDER BY value DESC NULLS LAST, id",
            "SELECT id, value FROM events ORDER BY value DESC NULLS FIRST, id",
            "SELECT id FROM events ORDER BY id LIMIT 2 OFFSET 1",
            "SELECT id FROM events ORDER BY id LIMIT 0",
            "SELECT count(*) AS n FROM events WHERE value = 999",
            "SELECT sum(value) AS s FROM events WHERE value = 999",
            "SELECT avg(value) AS a FROM events",
            "SELECT avg(score) AS a FROM events",
            "SELECT arg_max(id, value) AS id FROM events",
            "SELECT arg_min(id, value) AS id FROM events",
            "SELECT kind, value, count(*) AS n FROM events GROUP BY kind, value ORDER BY kind, value",
            "SELECT kind, count(*) AS n FROM events GROUP BY 1 ORDER BY 1",
            "SELECT kind AS k, count(*) AS n FROM events GROUP BY k ORDER BY k",
            "SELECT kind, count(*) AS n FROM events GROUP BY kind ORDER BY n DESC, kind",
            "SELECT id, count(*) AS n FROM events GROUP BY id HAVING count(*) = 1 ORDER BY id",
            "SELECT count(*) AS n FROM events HAVING count(*) > 0",
            "SELECT min(ts) AS mn, max(ts) AS mx FROM (SELECT TIMESTAMP '2024-06-15 12:34:56' AS ts FROM events WHERE id = 1) AS t",
            "SELECT sum(value) AS s FROM events WHERE kind = 'audio'",
            "SELECT count(DISTINCT value) AS n FROM events WHERE flag",
            "SELECT count(*) FILTER (WHERE kind = 'audio') AS n FROM events",
            "SELECT kind, count(*) FILTER (WHERE flag) AS n FROM events GROUP BY kind ORDER BY kind",
        ],
    );
}

#[test]
fn joins_match_duckdb() {
    // INNER、LEFT、RIGHT、FULL、CROSS、自己結合、カンマ結合の結果が DuckDB と一致する
    let events = events_table();
    let labels = labels_table();
    duckdb::assert_queries_match(
        &[events, labels],
        &[
            "SELECT events.id AS eid, labels.label AS label FROM events INNER JOIN labels ON events.id = labels.id ORDER BY eid, label",
            "SELECT events.id AS eid, labels.label AS label FROM events LEFT JOIN labels ON events.id = labels.id ORDER BY eid, label",
            "SELECT events.id AS eid, labels.label AS label FROM events RIGHT JOIN labels ON events.id = labels.id ORDER BY label, eid",
            "SELECT events.id AS eid, labels.id AS lid FROM events FULL JOIN labels ON events.id = labels.id ORDER BY eid NULLS LAST, lid NULLS LAST",
            "SELECT count(*) AS n FROM events CROSS JOIN labels",
            "SELECT a.id AS aid, b.id AS bid FROM events AS a INNER JOIN events AS b ON a.id = b.id ORDER BY aid, bid",
            "SELECT events.id AS eid, labels.label AS label FROM events, labels WHERE events.id = labels.id ORDER BY eid, label",
            "SELECT events.id AS eid, labels.extra AS extra FROM events LEFT JOIN labels ON events.id = labels.id ORDER BY eid",
            "SELECT a.id AS aid, b.id AS bid FROM events AS a LEFT JOIN events AS b ON a.id = b.id + 1 ORDER BY aid",
            "SELECT a.id AS aid, b.id AS bid FROM events AS a JOIN events AS b ON a.id < b.id ORDER BY aid, bid",
            "SELECT labels.id AS lid, events.kind AS kind FROM labels LEFT JOIN events ON labels.id = events.id ORDER BY lid",
            "SELECT events.id AS eid, labels.id AS lid FROM events FULL JOIN labels ON events.id = labels.id WHERE events.id IS NULL OR labels.id IS NULL ORDER BY eid NULLS LAST, lid NULLS LAST",
            "SELECT events.id AS eid, labels.label AS label FROM events JOIN labels ON events.id = labels.id AND labels.extra > 150 ORDER BY eid",
        ],
    );
}

#[test]
fn set_operations_match_duckdb() {
    // UNION、INTERSECT、EXCEPT と ALL の結果が DuckDB と一致する
    let tables = set_tables();
    duckdb::assert_queries_match(
        &tables,
        &[
            "SELECT id, name FROM left_table UNION SELECT id, label FROM right_table ORDER BY id, name",
            "SELECT id FROM left_table UNION ALL SELECT id FROM right_table ORDER BY id",
            "SELECT id FROM left_table INTERSECT SELECT id FROM right_table ORDER BY id",
            "SELECT id FROM left_table EXCEPT SELECT id FROM right_table ORDER BY id",
            "SELECT id FROM left_table INTERSECT ALL SELECT id FROM right_table ORDER BY id",
            "SELECT id FROM left_table EXCEPT ALL SELECT id FROM right_table ORDER BY id",
            "SELECT id, score FROM left_table UNION SELECT id, value FROM right_table ORDER BY id, score",
            "SELECT id, score FROM left_table UNION ALL SELECT id, value FROM right_table ORDER BY id, score",
            "SELECT name FROM left_table UNION SELECT label FROM right_table ORDER BY name",
            "SELECT score FROM left_table UNION SELECT value FROM right_table ORDER BY score",
            "SELECT id FROM left_table UNION SELECT id FROM right_table ORDER BY id LIMIT 2",
            "SELECT id FROM (SELECT id FROM left_table UNION SELECT id FROM right_table) AS u ORDER BY id",
            "SELECT id FROM left_table UNION SELECT id FROM right_table ORDER BY id DESC",
        ],
    );
}

#[test]
fn subqueries_match_duckdb() {
    // 派生テーブル、スカラー、IN、EXISTS、相関サブクエリ、CTE の結果が DuckDB と一致する
    let events = events_table();
    let labels = labels_table();
    let numbers = numbers_table();
    duckdb::assert_queries_match(
        &[events, labels, numbers],
        &[
            "SELECT id FROM (SELECT id FROM events WHERE value > 15) AS sub ORDER BY id",
            "SELECT id, (SELECT max(value) FROM events) AS mx FROM events ORDER BY id",
            "SELECT id FROM events WHERE id IN (SELECT id FROM labels) ORDER BY id",
            "SELECT id FROM events WHERE id NOT IN (SELECT id FROM labels) ORDER BY id",
            "SELECT id FROM events WHERE id IN (SELECT n FROM numbers) ORDER BY id",
            "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) ORDER BY id",
            "SELECT id FROM events WHERE NOT EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id) ORDER BY id",
            "SELECT id FROM events WHERE value > (SELECT avg(value) FROM events) ORDER BY id",
            "WITH recent AS (SELECT id, kind FROM events WHERE id > 2) SELECT id, kind FROM recent ORDER BY id",
            "WITH a AS (SELECT id, value FROM events), b AS (SELECT id FROM a WHERE value > 10) SELECT id FROM b ORDER BY id",
            "SELECT id, (SELECT label FROM labels WHERE labels.id = events.id) AS label FROM events ORDER BY id",
            "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels WHERE labels.id = events.id AND labels.extra > 150) ORDER BY id",
            "SELECT id FROM events WHERE value IN (SELECT value FROM events WHERE flag) ORDER BY id",
            "SELECT id FROM events WHERE value NOT IN (SELECT extra FROM labels) ORDER BY id",
            "SELECT id FROM events WHERE EXISTS (SELECT 1 FROM labels) ORDER BY id",
            "WITH recent AS (SELECT id, kind FROM events WHERE id > 2) SELECT count(*) AS n FROM recent",
            "WITH recent(id) AS (SELECT id FROM events WHERE id < 3) SELECT * FROM recent ORDER BY id",
            "WITH a AS (SELECT id FROM events), b AS (SELECT id FROM labels) SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id",
            "SELECT id FROM events WHERE id = (SELECT n FROM numbers WHERE n = events.value / 10) ORDER BY id",
            "SELECT id FROM events WHERE id IN (SELECT id FROM labels WHERE label IS NOT NULL) ORDER BY id",
        ],
    );
}

#[test]
fn windows_match_duckdb() {
    // ウィンドウ関数の結果と型、QUALIFY の絞り込みが DuckDB と一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events ORDER BY id",
            "SELECT id, rank() OVER (ORDER BY kind) AS r, dense_rank() OVER (ORDER BY kind) AS dr FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id) AS running FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS s FROM events ORDER BY id",
            "SELECT id, lag(value, 1, -1) OVER (ORDER BY id) AS p FROM events ORDER BY id",
            "SELECT id, lead(value) OVER (ORDER BY id) AS n FROM events ORDER BY id",
            "SELECT id, first_value(kind) OVER (ORDER BY id) AS f FROM events ORDER BY id",
            "SELECT id, last_value(kind) OVER (ORDER BY id) AS l FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s FROM events ORDER BY id",
            "SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS r FROM events QUALIFY r = 1 ORDER BY id",
            "SELECT id, count(*) OVER () AS n FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (PARTITION BY kind) AS s FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM events ORDER BY id",
            "SELECT id, avg(value) OVER (PARTITION BY kind ORDER BY id) AS a FROM events ORDER BY id",
            "SELECT id, min(value) OVER (PARTITION BY kind) AS mn, max(value) OVER (PARTITION BY kind) AS mx FROM events ORDER BY id",
            "SELECT id, arg_max(id, value) OVER (PARTITION BY kind) AS am FROM events ORDER BY id",
            "SELECT id, lag(kind) OVER (ORDER BY id) AS p, lead(kind) OVER (ORDER BY id) AS n FROM events ORDER BY id",
            "SELECT id, first_value(value) OVER (PARTITION BY kind ORDER BY id) AS f FROM events ORDER BY id",
            "SELECT id, last_value(value) OVER (PARTITION BY kind ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS l FROM events ORDER BY id",
            "SELECT id, rank() OVER (ORDER BY flag) AS r FROM events ORDER BY id",
            "SELECT id, count(*) OVER (PARTITION BY kind ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c FROM events ORDER BY id",
            "SELECT id, row_number() OVER (ORDER BY id DESC) AS rn FROM events ORDER BY id",
            "SELECT kind, value, sum(value) OVER (PARTITION BY kind ORDER BY value NULLS FIRST) AS s FROM events ORDER BY kind, value NULLS FIRST",
            "SELECT id, value FROM events WHERE id IN (1, 2, 3) QUALIFY row_number() OVER (ORDER BY id) <= 2 ORDER BY id",
            "SELECT id, value, row_number() OVER (ORDER BY value) AS r FROM events ORDER BY id",
            "SELECT id, sum(value) OVER (ORDER BY kind, id) AS s FROM events ORDER BY id",
            "SELECT id, median(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM events ORDER BY id",
            "SELECT id, quantile_cont(value, 0.5) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, quantile_disc(value, 0.5) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, median(value) OVER (PARTITION BY kind ORDER BY id) AS m FROM events ORDER BY id",
            "SELECT id, quantile_cont(value, 0.25) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, median(value) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM events ORDER BY id",
            "SELECT id, quantile_cont(value, 0.5) OVER () AS q FROM events ORDER BY id",
            "SELECT id, quantile_disc(value, -0.5) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, median(value) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS m FROM events ORDER BY id",
            "SELECT id, quantile_cont(value, 0.5) OVER (ORDER BY value NULLS FIRST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, quantile_disc(score, 0.5) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS q FROM events ORDER BY id",
            "SELECT id, median(value) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS m FROM events ORDER BY id",
            "SELECT id, quantile_cont(value, 0.5) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS q FROM events ORDER BY id",
        ],
    );
}

#[test]
fn time_functions_match_duckdb() {
    // 時間型のリテラル、演算、CAST、関数、タイムゾーンの結果と型が DuckDB と一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT id, date_trunc('day', TIMESTAMP '2024-06-15 12:34:56.789') AS t FROM events WHERE id = 1",
            "SELECT id, date_part('year', DATE '2024-06-15') AS y FROM events WHERE id = 1",
            "SELECT id, EXTRACT(month FROM DATE '2024-06-15') AS m FROM events WHERE id = 1",
            "SELECT id, epoch_ms(TIMESTAMP '2024-06-15 12:34:56.789') AS e FROM events WHERE id = 1",
            "SELECT id, to_timestamp(1718454896.789) AS t FROM events WHERE id = 1",
            "SELECT id, make_timestamp(2024, 6, 15, 12, 34, 56) AS t FROM events WHERE id = 1",
            "SELECT id, make_date(2024, 6, 15) AS d FROM events WHERE id = 1",
            "SELECT id, make_time(12, 34, 56) AS t FROM events WHERE id = 1",
            "SELECT id, last_day(DATE '2024-02-10') AS d FROM events WHERE id = 1",
            "SELECT id, date_diff('day', DATE '2024-01-01', DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, date_sub('day', DATE '2024-01-01', DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, strftime(TIMESTAMP '2024-06-15 12:34:56', '%Y-%m-%d') AS s FROM events WHERE id = 1",
            "SELECT id, strptime('2024-06-15', '%Y-%m-%d') AS t FROM events WHERE id = 1",
            "SELECT id, try_strptime('invalid', '%Y-%m-%d') AS t FROM events WHERE id = 1",
            "SELECT id, CAST(TIMESTAMP '2024-06-15 12:34:56' AS DATE) AS d, CAST(TIMESTAMP '2024-06-15 12:34:56' AS TIME) AS t FROM events WHERE id = 1",
            "SELECT id, TIMESTAMP '2024-06-15 12:34:56' + INTERVAL '1 day 02:03:04' AS t FROM events WHERE id = 1",
            "SELECT id, DATE '2024-06-15' + 1 AS d FROM events WHERE id = 1",
            "SELECT id, INTERVAL '1 day' + INTERVAL '2 hours' AS i FROM events WHERE id = 1",
            "SELECT id, INTERVAL '1 day' * 2 AS i FROM events WHERE id = 1",
            "SELECT id, DATE '2024-06-15' - DATE '2024-06-01' AS d FROM events WHERE id = 1",
            "SELECT id, TIMESTAMP '2024-06-15 12:34:56' AT TIME ZONE 'Asia/Tokyo' AS t FROM events WHERE id = 1",
            "SELECT id, timezone('Asia/Tokyo', TIMESTAMPTZ '2024-06-15 12:34:56+00') AS t FROM events WHERE id = 1",
            "SELECT id, time_bucket(INTERVAL '1 day', TIMESTAMP '2024-06-15 12:34:56') AS b FROM events WHERE id = 1",
            "SELECT id, date_part('hour', TIME '12:34:56') AS h FROM events WHERE id = 1",
            "SELECT id, EXTRACT(epoch FROM TIMESTAMP '2024-06-15 12:34:56') AS e FROM events WHERE id = 1",
            "SELECT id, CAST('2024-06-15' AS DATE) AS d, CAST('12:34:56' AS TIME) AS t FROM events WHERE id = 1",
            "SELECT id, TRY_CAST('invalid' AS DATE) AS d FROM events WHERE id = 1",
            "SELECT id, date_part('quarter', DATE '2024-06-15') AS q FROM events WHERE id = 1",
            "SELECT id, date_part('dayofweek', DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, date_part('yearweek', DATE '2024-06-15') AS w FROM events WHERE id = 1",
            "SELECT id, date_part('week', DATE '2024-06-15') AS w FROM events WHERE id = 1",
            "SELECT id, date_part('doy', DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, date_part('dow', DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, date_trunc('month', TIMESTAMP '2024-06-15 12:34:56') AS t FROM events WHERE id = 1",
            "SELECT id, date_trunc('year', TIMESTAMP '2024-06-15 12:34:56') AS t FROM events WHERE id = 1",
            "SELECT id, date_trunc('hour', TIMESTAMP '2024-06-15 12:34:56') AS t FROM events WHERE id = 1",
            "SELECT id, date_trunc('day', DATE '2024-06-15') AS t FROM events WHERE id = 1",
            "SELECT id, date_trunc('day', INTERVAL '1 day 02:03:04') AS i FROM events WHERE id = 1",
            "SELECT id, epoch_ms(DATE '2024-06-15') AS e FROM events WHERE id = 1",
            "SELECT id, epoch_ms(INTERVAL '1 day') AS e FROM events WHERE id = 1",
            "SELECT id, last_day(DATE '2024-06-15') AS d FROM events WHERE id = 1",
            "SELECT id, date_diff('month', DATE '2024-01-31', DATE '2024-03-01') AS d FROM events WHERE id = 1",
            "SELECT id, date_sub('month', DATE '2024-01-31', DATE '2024-03-01') AS d FROM events WHERE id = 1",
            "SELECT id, strftime(TIMESTAMP '2024-06-15 12:34:56.123456', '%Y-%m-%d %H:%M:%S.%f') AS s FROM events WHERE id = 1",
            "SELECT id, strptime('2024-06-15 12:34:56', '%Y-%m-%d %H:%M:%S') AS t FROM events WHERE id = 1",
            "SELECT id, try_strptime('2024-99-99', '%Y-%m-%d') AS t FROM events WHERE id = 1",
            "SELECT id, TIMESTAMPTZ '2024-06-15 12:34:56+00' AT TIME ZONE 'Asia/Tokyo' AS t FROM events WHERE id = 1",
            "SELECT id, TIMESTAMP '2024-06-15 12:34:56' AT TIME ZONE 'America/New_York' AS t FROM events WHERE id = 1",
            "SELECT id, TIMESTAMPTZ '2024-11-03 01:30:00+00' AT TIME ZONE 'America/New_York' AS t FROM events WHERE id = 1",
            "SELECT id, timezone('Asia/Tokyo', TIMESTAMP '2024-06-15 12:34:56') AS t FROM events WHERE id = 1",
            "SELECT id, time_bucket(INTERVAL '1 hour', TIMESTAMP '2024-06-15 12:34:56') AS b FROM events WHERE id = 1",
            "SELECT id, time_bucket(INTERVAL '1 day', TIMESTAMP '2024-06-15 12:34:56', TIMESTAMP '2024-06-15 06:00:00') AS b FROM events WHERE id = 1",
            "SELECT id, time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-06-15 12:34:56+00', 'Asia/Tokyo') AS b FROM events WHERE id = 1",
            "SELECT id, CAST(TIMESTAMPTZ '2024-06-15 12:34:56+00' AS TIMESTAMP) AS t FROM events WHERE id = 1",
            "SELECT id, CAST(DATE '2024-06-15' AS TIMESTAMP) AS t FROM events WHERE id = 1",
            "SELECT id, CAST(TIMESTAMP '2024-06-15 12:34:56' AS TIMESTAMPTZ) AS t FROM events WHERE id = 1",
            "SELECT id, CAST(INTERVAL '1 day' AS VARCHAR) AS s FROM events WHERE id = 1",
            "SELECT id, DATE '2024-06-15' - 1 AS d FROM events WHERE id = 1",
            "SELECT id, TIMESTAMP '2024-06-15 12:34:56' - INTERVAL '1 hour' AS t FROM events WHERE id = 1",
            "SELECT id, INTERVAL '1 day' / 2 AS i FROM events WHERE id = 1",
            "SELECT id, DATE '2024-06-15' < DATE '2024-06-16' AS b FROM events WHERE id = 1",
            "SELECT id, TIMESTAMP '2024-06-15 12:34:56' = DATE '2024-06-15' AS b FROM events WHERE id = 1",
            "SELECT id, DATE '2024-06-15' = TIMESTAMPTZ '2024-06-15 00:00:00+00' AS b FROM events WHERE id = 1",
            "SELECT id, EXTRACT(year FROM TIMESTAMP '2024-06-15 12:34:56') AS y FROM events WHERE id = 1",
            "SELECT id, date_part('epoch', TIMESTAMPTZ '2024-06-15 12:34:56+00') AS e FROM events WHERE id = 1",
            "SELECT id, date_part('julian', DATE '2024-06-15') AS j FROM events WHERE id = 1",
        ],
    );
}

#[test]
fn syntax_extensions_match_duckdb() {
    // GROUP BY ALL、ORDER BY ALL、DISTINCT ON、QUALIFY、UNPIVOT の結果が DuckDB と一致する
    let events = events_table();
    let sales = sales_table();
    duckdb::assert_queries_match(
        &[events, sales],
        &[
            "SELECT id, value FROM events ORDER BY ALL",
            "SELECT kind, count(*) AS n FROM events GROUP BY ALL ORDER BY kind",
            "SELECT DISTINCT ON (kind) id, kind, value FROM events ORDER BY kind, value DESC NULLS LAST",
            "SELECT id, row_number() OVER (ORDER BY id) AS r FROM events QUALIFY r <= 2 ORDER BY id",
            "UNPIVOT sales ON jan, feb, mar INTO NAME month VALUE amount ORDER BY empid, month",
            "SELECT kind AS k, count(*) AS n FROM events GROUP BY k ORDER BY k",
            "SELECT kind, value FROM events ORDER BY 1, 2",
            "SELECT id, value FROM events ORDER BY 2 DESC NULLS LAST, 1",
            "SELECT id FROM events ORDER BY id LIMIT 3 OFFSET 1",
            "UNPIVOT sales ON jan, feb, mar INTO NAME month VALUE amount ORDER BY ALL",
            "UNPIVOT sales s ON jan INTO NAME month VALUE amount ORDER BY empid, month",
            "SELECT DISTINCT ON (kind) id, kind FROM events ORDER BY kind, id DESC",
            "SELECT id FROM events QUALIFY row_number() OVER (PARTITION BY kind ORDER BY id) = 1 ORDER BY id",
            "SELECT kind, count(*) AS n FROM events GROUP BY ALL HAVING count(*) > 1 ORDER BY kind",
            "PIVOT events ON kind IN ('audio', 'video') USING sum(value) GROUP BY id ORDER BY id",
            "SELECT * FROM (SELECT id, kind, value FROM events) AS e PIVOT (sum(value) FOR kind IN ('audio', 'video')) ORDER BY id",
            "PIVOT events ON kind IN ('audio', 'video') USING sum(value) AS total, count(value) AS n GROUP BY id ORDER BY id",
            "PIVOT events ON kind IN ('audio' AS a, 'video' AS v) USING sum(value) GROUP BY id ORDER BY id",
            "PIVOT events ON kind IN ('audio', 'video') USING count(*) GROUP BY id ORDER BY id",
            "PIVOT (SELECT id, CASE WHEN value IS NULL THEN NULL ELSE kind END AS kind, value FROM events) ON kind IN (NULL, 'audio') USING count(*) GROUP BY id ORDER BY id",
            "PIVOT events ON kind IN ('audio', 'video') USING sum(value) GROUP BY id ORDER BY id DESC LIMIT 2",
            "SELECT p.id, p.audio FROM events PIVOT (sum(value) FOR kind IN ('audio', 'video')) AS p ORDER BY p.id",
            "SELECT * FROM (SELECT id, kind, value FROM events) AS e PIVOT (sum(value) AS total, count(value) AS n FOR kind IN ('audio', 'video')) ORDER BY id",
        ],
    );
}

#[test]
fn fromless_select_and_values_match_duckdb() {
    // FROM のない SELECT と VALUES は DuckDB と同じ結果になる
    duckdb::assert_queries_match(
        &[],
        &[
            "SELECT 1 AS one",
            "SELECT 1 + 1 AS two, lower('ABC') AS low",
            "SELECT 1 AS x WHERE false",
            "SELECT count(*) AS n",
            "SELECT count(*) AS n WHERE false",
            "SELECT row_number() OVER () AS rn, sum(1) OVER () AS s",
            "SELECT DISTINCT 1 AS x",
            "SELECT 1 AS x ORDER BY 1 LIMIT 1",
            "SELECT (SELECT 1 + 2) AS v",
            "SELECT EXISTS (SELECT 1) AS e",
            "VALUES (1, 'a'), (2, 'b')",
            "VALUES (1), (2) ORDER BY 1 DESC",
            "VALUES (1) UNION SELECT 2 ORDER BY 1",
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y) ORDER BY x",
            "SELECT x, y FROM (VALUES (1, 'a')) AS t(x, y)",
            "SELECT * FROM (VALUES (1))",
            "WITH v AS (VALUES (1), (2)) SELECT * FROM v ORDER BY col0",
            "SELECT * FROM (VALUES (1)) AS t(x) JOIN (VALUES (1)) AS u(y) ON t.x = u.y",
            "VALUES (NULL), (1)",
        ],
    );

    // テーブルと VALUES の混在クエリも一致する
    let events = events_table();
    duckdb::assert_queries_match(
        &[events],
        &[
            "SELECT events.id, t.x FROM events JOIN (VALUES (1), (2)) AS t(x) ON events.id = t.x ORDER BY events.id",
            "SELECT events.id, t.x FROM events, (VALUES (1), (2)) AS t(x) WHERE events.id = t.x ORDER BY events.id",
        ],
    );
}
