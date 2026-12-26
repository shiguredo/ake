// SQL の性能を計測するページ。
//
// 複数のデータファイルを持つイベントテーブルとラベルテーブルを作り、公開 API の
// Store.query() だけで、射影、JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数を実行する。

import type { RowOf } from "@shiguredo/ake";
import { Store } from "@shiguredo/ake";

import type {
  SqlBenchApi,
  SqlBenchOptions,
  SqlBenchQueryResult,
  SqlBenchResult,
} from "./sql_api.ts";

/** イベントテーブルのスキーマ */
const EVENT_SCHEMA = {
  id: "int64",
  kind: "string",
  value: "int32?",
  score: "float64?",
  c0: "int64?",
  c1: "int64?",
  c2: "int64?",
  c3: "int64?",
  c4: "int64?",
  c5: "int64?",
  c6: "int64?",
  c7: "int64?",
  c8: "int64?",
  c9: "int64?",
  c10: "int64?",
  c11: "int64?",
} as const;

/** ラベルテーブルのスキーマ */
const LABEL_SCHEMA = {
  id: "int64",
  label: "string",
  l0: "int64?",
  l1: "int64?",
  l2: "int64?",
  l3: "int64?",
  l4: "int64?",
  l5: "int64?",
  l6: "int64?",
  l7: "int64?",
} as const;

type EventRow = RowOf<typeof EVENT_SCHEMA>;
type LabelRow = RowOf<typeof LABEL_SCHEMA>;

/** イベントの種類 */
const KINDS = ["audio", "video", "data"] as const;

/** イベントテーブルの 1 行を作る */
function eventRow(index: number): EventRow {
  return {
    id: BigInt(index),
    kind: KINDS[index % KINDS.length] ?? "audio",
    value: index % 7 === 0 ? undefined : index % 1000,
    score: index * 0.5,
    c0: BigInt(index + 0),
    c1: BigInt(index + 1),
    c2: BigInt(index + 2),
    c3: BigInt(index + 3),
    c4: BigInt(index + 4),
    c5: BigInt(index + 5),
    c6: BigInt(index + 6),
    c7: BigInt(index + 7),
    c8: BigInt(index + 8),
    c9: BigInt(index + 9),
    c10: BigInt(index + 10),
    c11: BigInt(index + 11),
  };
}

/** ラベルテーブルの 1 行を作る */
function labelRow(index: number): LabelRow {
  return {
    id: BigInt(index * 5),
    label: `label-${index % 100}`,
    l0: BigInt(index + 0),
    l1: BigInt(index + 1),
    l2: BigInt(index + 2),
    l3: BigInt(index + 3),
    l4: BigInt(index + 4),
    l5: BigInt(index + 5),
    l6: BigInt(index + 6),
    l7: BigInt(index + 7),
  };
}

/** 計測するクエリ */
const QUERIES: readonly { readonly name: string; readonly sql: string }[] = [
  {
    name: "tiny",
    sql: "SELECT id FROM events LIMIT 1",
  },
  {
    name: "projection_simple",
    sql: "SELECT id FROM events WHERE id < 1000",
  },
  {
    name: "aggregate_simple",
    sql: "SELECT kind, count(*) AS n, sum(value) AS total FROM events GROUP BY kind ORDER BY kind",
  },
  {
    name: "count_star",
    sql: "SELECT count(*) AS n FROM events",
  },
  {
    name: "join_projection",
    sql: "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id < 20000",
  },
  {
    name: "join_selective",
    sql: "SELECT events.id, labels.label FROM events JOIN labels ON events.id = labels.id WHERE events.id BETWEEN 50000 AND 51000",
  },
  {
    name: "join_swapped",
    sql: "SELECT labels.id, events.kind FROM labels JOIN events ON labels.id = events.id WHERE labels.id < 1000",
  },
  {
    name: "join_swapped_full",
    sql: "SELECT labels.id, events.kind FROM labels JOIN events ON labels.id = events.id",
  },
  {
    name: "union",
    sql: "SELECT id FROM events UNION SELECT id FROM labels",
  },
  {
    name: "subquery_in",
    sql: "SELECT id FROM events WHERE id IN (SELECT id FROM labels) AND id < 20000",
  },
  {
    name: "cte",
    sql: "WITH recent AS (SELECT id, kind FROM events WHERE id < 20000) SELECT id FROM recent",
  },
  {
    name: "window",
    sql: "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE id < 20000",
  },
];

/** 中央値を返す */
function median(values: readonly number[]): number {
  const sorted = values.toSorted((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  if (sorted.length % 2 === 0) {
    return ((sorted[middle - 1] ?? 0) + (sorted[middle] ?? 0)) / 2;
  }
  return sorted[middle] ?? 0;
}

/** JS ヒープの使用量を返す */
function jsHeapUsed(): number | undefined {
  const memory: unknown = Reflect.get(performance, "memory");
  if (typeof memory !== "object" || memory === null) {
    return undefined;
  }
  const used: unknown = Reflect.get(memory, "usedJSHeapSize");
  return typeof used === "number" ? used : undefined;
}

/** GC を明示的に呼べる場合は呼ぶ */
function collectGarbage(): void {
  const gc: unknown = Reflect.get(globalThis, "gc");
  if (typeof gc === "function") {
    Reflect.apply(gc, undefined, []);
  }
}

const api: SqlBenchApi = {
  async run(options: SqlBenchOptions): Promise<SqlBenchResult> {
    const directory = `sql-bench-${crypto.randomUUID()}`;
    const store = await Store.open({
      directory,
      compaction: { automatic: false },
    });
    try {
      const setupStartedAt = performance.now();
      const events = await store.openTable("events", EVENT_SCHEMA);
      const labels = await store.openTable("labels", LABEL_SCHEMA);
      for (let start = 0; start < options.eventsRows; start += options.eventsPerCommit) {
        const end = Math.min(start + options.eventsPerCommit, options.eventsRows);
        for (let index = start; index < end; index += 1) {
          events.append(eventRow(index));
        }
        await store.commit();
      }
      for (let start = 0; start < options.labelsRows; start += options.labelsPerCommit) {
        const end = Math.min(start + options.labelsPerCommit, options.labelsRows);
        for (let index = start; index < end; index += 1) {
          labels.append(labelRow(index));
        }
        await store.commit();
      }
      const snapshot = await store.snapshot();
      const eventsRecord = snapshot.records.get("events");
      const labelsRecord = snapshot.records.get("labels");
      if (eventsRecord === undefined || labelsRecord === undefined) {
        await snapshot.close();
        throw new Error("benchmark tables are missing from the snapshot");
      }
      const eventsDataFiles = eventsRecord.dataFiles.length;
      const labelsDataFiles = labelsRecord.dataFiles.length;
      const eventsBytes = eventsRecord.dataFiles.reduce(
        (total, file) => total + Number(file.sizeInBytes),
        0,
      );
      const labelsBytes = labelsRecord.dataFiles.reduce(
        (total, file) => total + Number(file.sizeInBytes),
        0,
      );
      await snapshot.close();
      const setupMs = performance.now() - setupStartedAt;

      // SQL の Wasm と Worker の起動を最初の計測に含めないよう、全体を一度温める
      await store.query("SELECT id FROM events LIMIT 1");

      const queries: SqlBenchQueryResult[] = [];
      for (const query of QUERIES) {
        for (let index = 0; index < options.warmup; index += 1) {
          await store.query(query.sql);
        }
        const durations: number[] = [];
        let rowCount = 0;
        let jsHeapBefore: number | undefined;
        let jsHeapAfter: number | undefined;
        for (let index = 0; index < options.iterations; index += 1) {
          collectGarbage();
          const heapBefore = jsHeapUsed();
          const startedAt = performance.now();
          const result = await store.query(query.sql);
          const duration = performance.now() - startedAt;
          const heapAfter = jsHeapUsed();
          const { rowCount: measuredRowCount } = result;
          rowCount = measuredRowCount;
          if (index === 0) {
            jsHeapBefore = heapBefore;
            jsHeapAfter = heapAfter;
          }
          durations.push(duration);
        }
        const sorted = durations.toSorted((left, right) => left - right);
        queries.push({
          name: query.name,
          sql: query.sql,
          rowCount,
          durationsMs: durations,
          medianMs: median(durations),
          minMs: sorted[0] ?? 0,
          maxMs: sorted.at(-1) ?? 0,
          jsHeapBefore,
          jsHeapAfter,
          jsHeapDelta:
            jsHeapBefore !== undefined && jsHeapAfter !== undefined
              ? jsHeapAfter - jsHeapBefore
              : undefined,
        });
      }
      return {
        options,
        setupMs,
        eventsDataFiles,
        labelsDataFiles,
        eventsBytes,
        labelsBytes,
        queries,
        userAgent: navigator.userAgent,
        crossOriginIsolated,
        hasPerformanceMemory: jsHeapUsed() !== undefined,
        hasGc: typeof Reflect.get(globalThis, "gc") === "function",
      };
    } finally {
      await store.close().catch(() => {});
      await Store.destroy(directory).catch(() => {});
    }
  },
};

window.sqlBench = api;
