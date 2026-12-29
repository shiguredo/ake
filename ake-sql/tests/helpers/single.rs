//! 単一テーブルを読むテスト向けの、入力バッチの分割とストリーミング実行を検証するヘルパー。

#[path = "batch.rs"]
mod batch;

use std::collections::BTreeMap;

use ake_sql::batch::Batch;
use ake_sql::exec_error::ExecError;
use ake_sql::executor::QueryResult;
use ake_sql::plan::QueryPlan;

/// 1 つのテーブルだけを読むプランを実行し、入力の分割とストリーミングで結果が変わらないことを確かめる。
///
/// 1 バッチで実行した結果を返す。実行が失敗する場合は、エラーをそのまま返す。
pub fn execute(
    plan: &QueryPlan,
    table: &str,
    batches: Vec<Batch>,
    sql: &str,
) -> Result<QueryResult, ExecError> {
    let tables = BTreeMap::from([(String::from(table), batches)]);
    batch::execute(plan, tables, sql)
}
