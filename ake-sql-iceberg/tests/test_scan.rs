//! スキャン層の統合テスト。
//!
//! 実際に Parquet と Puffin を組み立て、SQL のパースから実行までを通して確かめる。

use std::collections::BTreeMap;

use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::schema::{DataType, Field, Schema};
use ake::puffin::{PuffinBlob, write_deletion_vector, write_puffin};
use ake_sql::binder::bind;
use ake_sql::executor::{QueryResult, execute};
use ake_sql::parser::parse;
use ake_sql::types::Type;
use ake_sql::value::Value;
use ake_sql_iceberg::{
    DataFile, DeleteFile, FileStatistics, ScanColumn, ScanLimits, ScanSchema, Scanner,
};

/// テストに使うテーブルの 1 行。
#[derive(Debug, Clone, Copy)]
struct Row {
    id: i64,
    kind: &'static str,
    value: Option<i32>,
    score: Option<f32>,
}

/// テーブルのスキーマ。
fn schema() -> ScanSchema {
    ScanSchema {
        table_name: String::from("events"),
        columns: vec![
            ScanColumn {
                name: String::from("id"),
                field_id: 1,
                data_type: Type::Int64,
                nullable: false,
            },
            ScanColumn {
                name: String::from("kind"),
                field_id: 2,
                data_type: Type::Varchar,
                nullable: false,
            },
            ScanColumn {
                name: String::from("value"),
                field_id: 3,
                data_type: Type::Int32,
                nullable: true,
            },
            ScanColumn {
                name: String::from("score"),
                field_id: 4,
                data_type: Type::Float32,
                nullable: true,
            },
        ],
    }
}

/// テストの行。
fn rows() -> Vec<Row> {
    vec![
        Row {
            id: 1,
            kind: "audio",
            value: Some(10),
            score: Some(0.5),
        },
        Row {
            id: 2,
            kind: "video",
            value: Some(20),
            score: Some(1.5),
        },
        Row {
            id: 3,
            kind: "audio",
            value: None,
            score: None,
        },
        Row {
            id: 4,
            kind: "video",
            value: Some(40),
            score: Some(2.5),
        },
        Row {
            id: 5,
            kind: "audio",
            value: Some(50),
            score: Some(3.5),
        },
    ]
}

/// 行から Parquet のファイルを作る。
fn encode_file(rows: &[Row], include_value: bool) -> Vec<u8> {
    let mut fields = vec![
        Field::new("id", DataType::Int64).with_field_id(1),
        Field::new("kind", DataType::String).with_field_id(2),
    ];
    let mut columns = vec![
        Column::int64(rows.iter().map(|row| row.id).collect()),
        Column::string(rows.iter().map(|row| row.kind.to_string()).collect()),
    ];
    if include_value {
        fields.push(Field::nullable("value", DataType::Int32).with_field_id(3));
        fields.push(Field::nullable("score", DataType::Float32).with_field_id(4));
        let value = Column::int32(rows.iter().map(|row| row.value.unwrap_or(0)).collect())
            .with_validity(rows.iter().map(|row| row.value.is_some()).collect())
            .expect("有効フラグの長さが合う");
        let score = Column::float32(rows.iter().map(|row| row.score.unwrap_or(0.0)).collect())
            .with_validity(rows.iter().map(|row| row.score.is_some()).collect())
            .expect("有効フラグの長さが合う");
        columns.push(value);
        columns.push(score);
    }
    let schema = Schema::new(fields).expect("スキーマが正しい");
    let batch = ColumnBatch::new(columns).expect("バッチが正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    encoder.append_batch(&batch).expect("追加できる");
    encoder.flush_row_group().expect("ローグループを書ける");
    let mut bytes = encoder.drain();
    encoder.finish().expect("Footer を書ける");
    bytes.extend(encoder.drain());
    bytes
}

/// 削除ベクターを 1 つ含む Puffin ファイルと、削除ファイルの情報を作る。
fn puffin_with_deletions(
    data_path: &str,
    puffin_path: &str,
    positions: &[u64],
) -> (Vec<u8>, DeleteFile) {
    let vector = write_deletion_vector(positions).expect("削除ベクターを作れる");
    let content_length = vector.len() as u64;
    let mut properties = BTreeMap::new();
    properties.insert(
        String::from("referenced-data-file"),
        String::from(data_path),
    );
    properties.insert(String::from("cardinality"), positions.len().to_string());
    let blob = PuffinBlob {
        blob_type: String::from("deletion-vector-v1"),
        fields: Vec::new(),
        properties,
        data: vector,
    };
    let bytes = write_puffin(&[blob]);
    // Puffin の先頭は 4 バイトの Magic である
    let delete_file = DeleteFile {
        puffin_relative_path: String::from(puffin_path),
        content_offset: 4,
        content_length,
        referenced_data_file: String::from(data_path),
        cardinality: positions.len() as u64,
    };
    (bytes, delete_file)
}

/// スキャナを作り、ファイルを渡して SQL を実行する。
fn run(
    sql: &str,
    data_files: Vec<DataFile>,
    delete_files: Vec<DeleteFile>,
    puffins: &[(&str, &[u8])],
    data: &[(&str, &[u8])],
) -> QueryResult {
    let schema = schema();
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        data_files,
        delete_files,
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    for (path, bytes) in puffins {
        scanner.add_puffin(path, bytes).expect("Puffin を読める");
    }
    for (path, bytes) in data {
        scanner
            .add_data_file(path, bytes)
            .expect("データファイルを読める");
    }
    let plan = scanner.plan().clone();
    let batches = scanner.finish().expect("スキャンを終えられる");
    execute(&plan, batches).expect("実行できる")
}

/// 1 つのデータファイルを表す。
fn data_file(path: &str, rows: u64) -> DataFile {
    DataFile {
        relative_path: String::from(path),
        record_count: rows,
        statistics: None,
    }
}

/// カラムの値を取り出す。
fn column(result: &QueryResult, index: usize) -> &[Value] {
    &result.columns[index].values
}

#[test]
fn scans_columns_with_projection_pushdown() {
    // 射影に必要なカラムだけを読み、参照されないカラムがないファイルでも読める
    let rows = rows();
    // value と score を持たないファイルを渡す。id と kind だけを読むので成功する
    let bytes = encode_file(&rows, false);
    let sql = "SELECT kind FROM events WHERE id > 1 ORDER BY kind";
    let result = run(
        sql,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        Vec::new(),
        &[],
        &[("data/0.parquet", &bytes)],
    );
    assert_eq!(
        column(&result, 0),
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
            Value::Varchar(String::from("video")),
        ],
        "id > 1 の kind"
    );
}

#[test]
fn add_data_file_batch_returns_a_batch_without_storing_it() {
    // ストリーミング用の読み取りはバッチを返し、スキャナには溜めない
    let rows = rows();
    let bytes = encode_file(&rows, true);
    let schema = schema();
    let statement = parse("SELECT id FROM events ORDER BY id").expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        Vec::new(),
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    let batch = scanner
        .add_data_file_batch("data/0.parquet", &bytes)
        .expect("データファイルを読める");
    assert_eq!(batch.num_rows, rows.len(), "返したバッチの行数");
    assert_eq!(batch.columns.len(), 1, "射影したカラムの数");
    let batches = scanner.finish().expect("スキャンを終えられる");
    assert_eq!(batches.len(), 1, "保存していないので空のバッチだけが返る");
    assert_eq!(batches[0].num_rows, 0, "空のバッチの行数");
    assert_eq!(batches[0].columns.len(), 1, "射影したカラムの型を持つ");
}

#[test]
fn applies_deletion_vector() {
    // 削除ベクターの位置の行を除く
    let rows = rows();
    let bytes = encode_file(&rows, true);
    let (puffin, delete_file) = puffin_with_deletions("data/0.parquet", "data/dv.puffin", &[1, 3]);
    let sql = "SELECT id FROM events ORDER BY id";
    let result = run(
        sql,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        vec![delete_file],
        &[("data/dv.puffin", &puffin)],
        &[("data/0.parquet", &bytes)],
    );
    assert_eq!(
        column(&result, 0),
        &[Value::Int64(1), Value::Int64(3), Value::Int64(5),],
        "位置 1 と 3 の行を除く"
    );
}

#[test]
fn counts_rows_without_reading_columns() {
    // count(*) はカラムを読まず、削除ベクターの分だけ行数を減らす
    let rows = rows();
    let bytes = encode_file(&rows, true);
    let (puffin, delete_file) = puffin_with_deletions("data/0.parquet", "data/dv.puffin", &[1, 3]);
    let sql = "SELECT count(*) AS n FROM events";
    let result = run(
        sql,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        vec![delete_file],
        &[("data/dv.puffin", &puffin)],
        &[("data/0.parquet", &bytes)],
    );
    assert_eq!(column(&result, 0), &[Value::Int64(3)], "削除後の行数");
}

#[test]
fn counts_empty_table() {
    // データファイルが 1 つもないテーブルでも実行できる
    let result = run(
        "SELECT count(*) AS n FROM events",
        Vec::new(),
        Vec::new(),
        &[],
        &[],
    );
    assert_eq!(column(&result, 0), &[Value::Int64(0)], "空のテーブルの行数");

    let result = run(
        "SELECT id FROM events ORDER BY id",
        Vec::new(),
        Vec::new(),
        &[],
        &[],
    );
    assert_eq!(result.row_count, 0, "空のテーブルは 0 行");
    assert_eq!(result.columns.len(), 1, "射影したカラムがある");
    assert!(column(&result, 0).is_empty(), "値は空");
}

#[test]
fn scans_multiple_files_and_groups() {
    // 複数のファイルを読み、集計する
    let first = &rows()[..2];
    let second = &rows()[2..];
    let first_bytes = encode_file(first, true);
    let second_bytes = encode_file(second, true);
    let (puffin, delete_file) = puffin_with_deletions("data/1.parquet", "data/dv.puffin", &[1]);
    let sql = "SELECT kind, count(*) AS n FROM events GROUP BY kind ORDER BY kind";
    let result = run(
        sql,
        vec![
            data_file("data/0.parquet", first.len() as u64),
            data_file("data/1.parquet", second.len() as u64),
        ],
        vec![delete_file],
        &[("data/dv.puffin", &puffin)],
        &[
            ("data/0.parquet", &first_bytes),
            ("data/1.parquet", &second_bytes),
        ],
    );
    assert_eq!(
        column(&result, 0),
        &[
            Value::Varchar(String::from("audio")),
            Value::Varchar(String::from("video")),
        ],
        "kind の並び"
    );
    // audio は 3 行から 1 行削除されて 2 行、video は 2 行
    assert_eq!(
        column(&result, 1),
        &[Value::Int64(3), Value::Int64(1)],
        "kind ごとの行数"
    );
}

/// field ID ごとの境界を持つ統計情報を作る。
fn statistics(
    id: (i64, i64),
    kind: (&str, &str),
    value: (i32, i32),
    null_counts: (u64, u64),
) -> FileStatistics {
    let mut statistics = FileStatistics::default();
    statistics
        .lower_bounds
        .insert(1, id.0.to_le_bytes().to_vec());
    statistics
        .upper_bounds
        .insert(1, id.1.to_le_bytes().to_vec());
    statistics
        .lower_bounds
        .insert(2, kind.0.as_bytes().to_vec());
    statistics
        .upper_bounds
        .insert(2, kind.1.as_bytes().to_vec());
    statistics
        .lower_bounds
        .insert(3, value.0.to_le_bytes().to_vec());
    statistics
        .upper_bounds
        .insert(3, value.1.to_le_bytes().to_vec());
    statistics.null_value_counts.insert(1, null_counts.0);
    statistics.value_counts.insert(1, 3);
    statistics.null_value_counts.insert(3, null_counts.1);
    statistics.value_counts.insert(3, 5);
    statistics
}

/// 統計情報だけを持つデータファイルを作る。
fn stats_file(path: &str, statistics: FileStatistics) -> DataFile {
    DataFile {
        relative_path: String::from(path),
        record_count: 3,
        statistics: Some(statistics),
    }
}

/// 統計情報から枝刈りした後に残るデータファイルを返す。
fn pending_files(sql: &str, data_files: Vec<DataFile>) -> Vec<String> {
    pending_files_with_deletes(sql, data_files, Vec::new())
}

/// 削除ファイルも渡して、スキャナが読む対象のファイルを返す。
fn pending_files_with_deletes(
    sql: &str,
    data_files: Vec<DataFile>,
    delete_files: Vec<DeleteFile>,
) -> Vec<String> {
    let schema = schema();
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    Scanner::new(
        &schema,
        &plan,
        data_files,
        delete_files,
        ScanLimits::default(),
    )
    .expect("スキャナを作れる")
    .pending_data_files()
}

fn files() -> Vec<DataFile> {
    vec![
        stats_file(
            "data/0.parquet",
            statistics((1, 10), ("audio", "audio"), (10, 10), (0, 0)),
        ),
        stats_file(
            "data/1.parquet",
            statistics((20, 30), ("video", "video"), (20, 30), (3, 2)),
        ),
    ]
}

#[test]
fn prunes_files_by_statistics() {
    // 統計情報から一致する行がないと分かるファイルを読まない
    let sql = "SELECT id FROM events WHERE id > 15";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/1.parquet")],
        "id > 15 は 2 つ目のファイルだけ"
    );

    let sql = "SELECT id FROM events WHERE id = 5";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/0.parquet")],
        "id = 5 は 1 つ目のファイルだけ"
    );

    let sql = "SELECT id FROM events WHERE id BETWEEN 5 AND 15";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/0.parquet")],
        "BETWEEN は 1 つ目のファイルだけ"
    );

    let sql = "SELECT id FROM events WHERE id IN (25, 26)";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/1.parquet")],
        "IN は 2 つ目のファイルだけ"
    );

    let sql = "SELECT id FROM events WHERE id = 5 OR id = 25";
    assert_eq!(
        pending_files(sql, files()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "OR は両方のファイル"
    );

    let sql = "SELECT id FROM events WHERE id <> 5";
    assert_eq!(
        pending_files(sql, files()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "不等号は枝刈りしない"
    );

    let sql = "SELECT id FROM events WHERE NOT (id = 5)";
    assert_eq!(
        pending_files(sql, files()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "NOT は枝刈りしない"
    );

    let sql = "SELECT id FROM events WHERE id > 100";
    assert!(pending_files(sql, files()).is_empty(), "どちらも一致しない");
}

#[test]
fn limits_files_by_row_limit() {
    // LIMIT が伝わると、必要な行数を満たすファイルまでしか読まない
    let files = vec![
        data_file("data/0.parquet", 3),
        data_file("data/1.parquet", 3),
    ];
    assert_eq!(
        pending_files("SELECT id FROM events LIMIT 1", files.clone()),
        vec![String::from("data/0.parquet")],
        "1 行なら最初のファイルだけ"
    );
    assert_eq!(
        pending_files("SELECT id FROM events LIMIT 4", files.clone()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "4 行なら 2 つ目のファイルまで"
    );
    assert_eq!(
        pending_files("SELECT id FROM events LIMIT 3 OFFSET 1", files.clone()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "OFFSET を含めた行数が必要"
    );
    assert_eq!(
        pending_files("SELECT id FROM events LIMIT 0", files.clone()),
        Vec::<String>::new(),
        "0 行ならファイルを読まない"
    );
    assert_eq!(
        pending_files("SELECT id FROM events WHERE id > 0 LIMIT 1", files.clone()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "フィルタがあると押し下げない"
    );
    assert_eq!(
        pending_files("SELECT id FROM events ORDER BY id LIMIT 1", files.clone()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "並び替えがあると押し下げない"
    );
    assert_eq!(
        pending_files("SELECT DISTINCT id FROM events LIMIT 1", files.clone()),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "重複の除去があると押し下げない"
    );
}

#[test]
fn row_limit_keeps_files_when_deletion_vectors_remove_rows() {
    // 削除ベクターで行が減る可能性があるため、下限で足りない場合は次のファイルも読む
    let files = vec![
        data_file("data/0.parquet", 3),
        data_file("data/1.parquet", 3),
    ];
    let (_bytes, delete_file) =
        puffin_with_deletions("data/0.parquet", "delete/0.puffin", &[0, 1, 2]);
    assert_eq!(
        pending_files_with_deletes("SELECT id FROM events LIMIT 1", files, vec![delete_file]),
        vec![
            String::from("data/0.parquet"),
            String::from("data/1.parquet"),
        ],
        "削除で減る可能性があるため次のファイルも読む"
    );
}

#[test]
fn prunes_files_by_null_counts() {
    // NULL の個数から、一致する行がないと分かるファイルを読まない
    let sql = "SELECT id FROM events WHERE id IS NULL";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/1.parquet")],
        "NULL があるファイルだけ"
    );
    let sql = "SELECT id FROM events WHERE id IS NOT NULL";
    assert_eq!(
        pending_files(sql, files()),
        vec![String::from("data/0.parquet")],
        "NULL でない行があるファイルだけ"
    );
}

#[test]
fn keeps_files_without_statistics() {
    // 統計情報がないファイルは読む
    let data_files = vec![data_file("data/0.parquet", 3)];
    let sql = "SELECT id FROM events WHERE id > 100";
    assert_eq!(
        pending_files(sql, data_files),
        vec![String::from("data/0.parquet")],
        "統計情報がなければ読む"
    );
}

#[test]
fn rejects_invalid_deletion_vectors() {
    // 削除ベクターの不整合を拒否する
    let rows = rows();
    let bytes = encode_file(&rows, true);
    let schema = schema();
    let sql = "SELECT id FROM events ORDER BY id";
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let (puffin, delete_file) = puffin_with_deletions("data/0.parquet", "data/dv.puffin", &[1]);

    // Puffin を読まないまま終えるとエラー
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        vec![delete_file.clone()],
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    scanner
        .add_data_file("data/0.parquet", &bytes)
        .expect("データファイルを読める");
    assert!(scanner.finish().is_err(), "削除ベクターを読んでいない");

    // cardinality が合わないとエラー
    let mut wrong = delete_file.clone();
    wrong.cardinality = 2;
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        vec![wrong],
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    assert!(
        scanner.add_puffin("data/dv.puffin", &puffin).is_err(),
        "cardinality が合わない"
    );

    // 行数を超える位置はエラー
    let (out_of_range, delete_file) =
        puffin_with_deletions("data/0.parquet", "data/dv.puffin", &[100]);
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        vec![delete_file],
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    scanner
        .add_puffin("data/dv.puffin", &out_of_range)
        .expect("Puffin を読める");
    assert!(
        scanner.add_data_file("data/0.parquet", &bytes).is_err(),
        "削除位置が行数を超える"
    );
}

/// Timestamp カラムを含むテーブルのスキーマ。
fn timestamp_schema() -> ScanSchema {
    ScanSchema {
        table_name: String::from("events"),
        columns: vec![
            ScanColumn {
                name: String::from("id"),
                field_id: 1,
                data_type: Type::Int64,
                nullable: false,
            },
            ScanColumn {
                name: String::from("ts"),
                field_id: 2,
                data_type: Type::Timestamptz,
                nullable: true,
            },
        ],
    }
}

/// Timestamp カラムを含む Parquet ファイルを作る。
fn encode_timestamp_file(rows: &[(i64, Option<i64>)]) -> Vec<u8> {
    let fields = vec![
        Field::new("id", DataType::Int64).with_field_id(1),
        Field::nullable("ts", DataType::Timestamp).with_field_id(2),
    ];
    let id = Column::int64(rows.iter().map(|row| row.0).collect());
    let ts = Column::timestamp(rows.iter().map(|row| row.1.unwrap_or(0)).collect())
        .with_validity(rows.iter().map(|row| row.1.is_some()).collect())
        .expect("有効フラグの長さが合う");
    let schema = Schema::new(fields).expect("スキーマが正しい");
    let batch = ColumnBatch::new(vec![id, ts]).expect("バッチが正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    encoder.append_batch(&batch).expect("追加できる");
    encoder.flush_row_group().expect("ローグループを書ける");
    let mut bytes = encoder.drain();
    encoder.finish().expect("Footer を書ける");
    bytes.extend(encoder.drain());
    bytes
}

#[test]
fn scans_timestamptz_columns() {
    // Parquet の UTC マイクロ秒の Timestamp を、SQL の TIMESTAMPTZ として読む
    let rows = [(1, Some(0)), (2, None), (3, Some(1_704_067_200_000_000))];
    let bytes = encode_timestamp_file(&rows);
    let schema = timestamp_schema();
    let statement = parse(
        "SELECT id, CAST(ts AS VARCHAR) AS ts_text, epoch_ms(ts) AS ms FROM events ORDER BY id",
    )
    .expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        Vec::new(),
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    scanner
        .add_data_file("data/0.parquet", &bytes)
        .expect("データファイルを読める");
    let plan = scanner.plan().clone();
    let batches = scanner.finish().expect("スキャンを終えられる");
    let result = execute(&plan, batches).expect("実行できる");
    assert_eq!(
        column(&result, 0),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(3)],
        "id の値"
    );
    assert_eq!(
        column(&result, 1),
        &[
            Value::Varchar(String::from("1970-01-01 00:00:00+00")),
            Value::Null,
            Value::Varchar(String::from("2024-01-01 00:00:00+00")),
        ],
        "TIMESTAMPTZ の文字列化"
    );
    assert_eq!(
        column(&result, 2),
        &[
            Value::Int64(0),
            Value::Null,
            Value::Int64(1_704_067_200_000)
        ],
        "epoch_ms の値"
    );
}

#[test]
fn prunes_files_by_timestamptz_statistics() {
    // TIMESTAMPTZ の統計情報でもファイルを枝刈りできる
    let schema = timestamp_schema();
    let statement = parse("SELECT id FROM events WHERE ts > TIMESTAMPTZ '2024-01-01 00:00:00+00'")
        .expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut first = FileStatistics::default();
    first.lower_bounds.insert(2, 0_i64.to_le_bytes().to_vec());
    first
        .upper_bounds
        .insert(2, 1_000_i64.to_le_bytes().to_vec());
    let mut second = FileStatistics::default();
    second
        .lower_bounds
        .insert(2, 1_704_067_200_000_000_i64.to_le_bytes().to_vec());
    second
        .upper_bounds
        .insert(2, 1_704_067_500_000_000_i64.to_le_bytes().to_vec());
    let files = vec![
        stats_file("data/0.parquet", first),
        stats_file("data/1.parquet", second),
    ];
    let pending = Scanner::new(&schema, &plan, files, Vec::new(), ScanLimits::default())
        .expect("スキャナを作れる")
        .pending_data_files();
    assert_eq!(
        pending,
        vec![String::from("data/1.parquet")],
        "2024-01-01 より前のファイルを読まない"
    );
}

/// 日付と時刻のカラムを含むテーブルのスキーマ。
fn date_time_schema() -> ScanSchema {
    ScanSchema {
        table_name: String::from("events"),
        columns: vec![
            ScanColumn {
                name: String::from("id"),
                field_id: 1,
                data_type: Type::Int64,
                nullable: false,
            },
            ScanColumn {
                name: String::from("day"),
                field_id: 2,
                data_type: Type::Date,
                nullable: true,
            },
            ScanColumn {
                name: String::from("clock"),
                field_id: 3,
                data_type: Type::Time,
                nullable: true,
            },
        ],
    }
}

/// Date と Time のカラムを含む Parquet ファイルを作る。
fn encode_date_time_file(rows: &[(i64, Option<i32>, Option<i64>)]) -> Vec<u8> {
    let fields = vec![
        Field::new("id", DataType::Int64).with_field_id(1),
        Field::nullable("day", DataType::Date).with_field_id(2),
        Field::nullable("clock", DataType::Time).with_field_id(3),
    ];
    let id = Column::int64(rows.iter().map(|row| row.0).collect());
    let day = Column::date(rows.iter().map(|row| row.1.unwrap_or(0)).collect())
        .with_validity(rows.iter().map(|row| row.1.is_some()).collect())
        .expect("有効フラグの長さが合う");
    let clock = Column::time(rows.iter().map(|row| row.2.unwrap_or(0)).collect())
        .with_validity(rows.iter().map(|row| row.2.is_some()).collect())
        .expect("有効フラグの長さが合う");
    let schema = Schema::new(fields).expect("スキーマが正しい");
    let batch = ColumnBatch::new(vec![id, day, clock]).expect("バッチが正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    encoder.append_batch(&batch).expect("追加できる");
    encoder.flush_row_group().expect("ローグループを書ける");
    let mut bytes = encoder.drain();
    encoder.finish().expect("Footer を書ける");
    bytes.extend(encoder.drain());
    bytes
}

#[test]
fn scans_date_and_time_columns() {
    // Parquet の DATE を SQL の DATE として、TIME を SQL の TIME として読む
    let rows = [
        (1, Some(19_862), Some(45_296_789_123)),
        (2, None, None),
        (3, Some(-719_528), Some(86_400_000_000)),
    ];
    let bytes = encode_date_time_file(&rows);
    let schema = date_time_schema();
    let statement = parse(
        "SELECT id, CAST(day AS VARCHAR) AS day_text, CAST(clock AS VARCHAR) AS clock_text \
         FROM events ORDER BY id",
    )
    .expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut scanner = Scanner::new(
        &schema,
        &plan,
        vec![data_file("data/0.parquet", rows.len() as u64)],
        Vec::new(),
        ScanLimits::default(),
    )
    .expect("スキャナを作れる");
    scanner
        .add_data_file("data/0.parquet", &bytes)
        .expect("データファイルを読める");
    let plan = scanner.plan().clone();
    let batches = scanner.finish().expect("スキャンを終えられる");
    let result = execute(&plan, batches).expect("実行できる");
    assert_eq!(
        column(&result, 0),
        &[Value::Int64(1), Value::Int64(2), Value::Int64(3)],
        "id の値"
    );
    assert_eq!(
        column(&result, 1),
        &[
            Value::Varchar(String::from("2024-05-19")),
            Value::Null,
            Value::Varchar(String::from("0001-01-01 (BC)")),
        ],
        "DATE の文字列化"
    );
    assert_eq!(
        column(&result, 2),
        &[
            Value::Varchar(String::from("12:34:56.789123")),
            Value::Null,
            Value::Varchar(String::from("24:00:00")),
        ],
        "TIME の文字列化"
    );
}

#[test]
fn prunes_files_by_date_and_time_statistics() {
    // DATE と TIME の統計情報でもファイルを枝刈りできる
    let schema = date_time_schema();
    let statement =
        parse("SELECT id FROM events WHERE day > DATE '2024-01-01' AND clock > TIME '12:00:00'")
            .expect("解析できる");
    let plan = bind(&schema.table_schema(), &statement).expect("束縛できる");
    let mut first = FileStatistics::default();
    first.lower_bounds.insert(2, 0_i32.to_le_bytes().to_vec());
    first
        .upper_bounds
        .insert(2, 1_000_i32.to_le_bytes().to_vec());
    first.lower_bounds.insert(3, 0_i64.to_le_bytes().to_vec());
    first
        .upper_bounds
        .insert(3, 3_600_000_000_i64.to_le_bytes().to_vec());
    let mut second = FileStatistics::default();
    second
        .lower_bounds
        .insert(2, 19_800_i32.to_le_bytes().to_vec());
    second
        .upper_bounds
        .insert(2, 20_000_i32.to_le_bytes().to_vec());
    second
        .lower_bounds
        .insert(3, 45_000_000_000_i64.to_le_bytes().to_vec());
    second
        .upper_bounds
        .insert(3, 46_000_000_000_i64.to_le_bytes().to_vec());
    let files = vec![
        stats_file("data/0.parquet", first),
        stats_file("data/1.parquet", second),
    ];
    let pending = Scanner::new(&schema, &plan, files, Vec::new(), ScanLimits::default())
        .expect("スキャナを作れる")
        .pending_data_files();
    assert_eq!(
        pending,
        vec![String::from("data/1.parquet")],
        "2024-01-01 と 12:00:00 より前のファイルを読まない"
    );
}
