// 容量の上限の境界試験で共有する定数。
//
// テストの spec から iceberg_main.ts を値として import すると、iceberg_main.ts が
// 依存する wasm を Node.js 側でも読み込もうとする。定数だけをここに置き、両方から
// 参照する。

/** 容量の境界試験で、ウィンドウの終了前に用意する時間 (ミリ秒) */
export const CAPACITY_BOUNDARY_MARGIN_MS = 15_000;
