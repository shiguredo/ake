// SQL の画面に出す目印。
//
// DuckDB-Wasm のページでは、目印を実際の iceberg_scan の呼び出しに置き換える。
// Ake SQL のページでは使わない。

/** SQL の中で iceberg_scan の呼び出しに置き換える目印 */
export const ICEBERG_SCAN = "{{iceberg_scan}}";
