// 配布物 (dist) を相手にする E2E テスト用のページ。
//
// 公開 API だけを使う。低レベル Store、エンジン、OPFS、カタログの直接操作は公開して
// いないため、ここでは IcebergStore (`@shiguredo/ake` の Store) と、読み取り専用の
// Parquet API だけを使う。

import { Store } from "@shiguredo/ake";
import type { SegmentInfo } from "@shiguredo/ake";
import { readParquetFooter } from "@shiguredo/ake/api";

import { SAMPLE_SCHEMA, sampleRow } from "./sample.ts";

/** テストで使うテーブルの名前 */
const TABLE = "samples";

/** 公開 API から取得したセグメント 1 つ分の情報 */
export interface PublicSegment {
  readonly path: string;
  readonly partitionStartMs: string;
  readonly rows: string;
}

/** 公開 API から取得した現在の版の情報 */
export interface PublicMetadata {
  readonly version: number;
  readonly formatVersion: number;
  readonly dataFiles: number;
}

/** 公開 API から取得した Parquet の Footer の情報 */
export interface PublicFooter {
  readonly numRows: number;
  readonly columns: number;
}

/** テストページが window に公開する関数 */
export interface PublicAkeTestApi {
  /** Store を開く */
  readonly openStore: (options: {
    readonly directory: string;
    readonly partitionMs?: number;
    readonly autoCommitIntervalMs?: number;
  }) => Promise<void>;
  /** 行を追加する */
  readonly appendRows: (start: number, count: number) => Promise<void>;
  /** 追加した行を確定する */
  readonly commit: () => Promise<void>;
  /** 指定した ID の行を削除し、削除した行数を返す */
  readonly deleteRows: (ids: readonly number[]) => Promise<number>;
  /** 削除を反映した行の ID を昇順に返す */
  readonly readIds: () => Promise<readonly number[]>;
  /** withIcebergSnapshot のコールバック内でセグメント数を数える */
  readonly scopedSegmentCount: () => Promise<number>;
  /** 公開されているセグメントを返す */
  readonly segments: () => Promise<readonly PublicSegment[]>;
  /** 現在の版の metadata を返す */
  readonly metadata: () => Promise<PublicMetadata>;
  /** 保持している版の番号を古い順に返す */
  readonly versions: () => Promise<readonly number[]>;
  /** 指定した版に含まれる行数を返す */
  readonly rowsAtVersion: (version: number) => Promise<number>;
  /** 登録しているテーブルをコンパクションする */
  readonly compact: () => Promise<{ readonly compacted: number; readonly replaced: number }>;
  /** 公開されているセグメントの Footer を読む */
  readonly footer: () => Promise<PublicFooter>;
  /** ストアを閉じる */
  readonly close: () => Promise<void>;
  /** ディレクトリを破棄する */
  readonly destroy: (directory: string) => Promise<void>;
}

declare global {
  interface Window {
    publicAkeTest: PublicAkeTestApi;
  }
}

let store: Store | undefined;

/** 開いているストアを返す */
function requireStore(): Store {
  if (store === undefined) {
    throw new Error("store is not open");
  }
  return store;
}

/** 公開されているセグメントの一覧を返す */
async function segmentsOf(): Promise<readonly SegmentInfo[]> {
  const snapshot = await requireStore().icebergSnapshot();
  try {
    return snapshot.segments;
  } finally {
    await snapshot.close();
  }
}

const api: PublicAkeTestApi = {
  async openStore(options): Promise<void> {
    if (store !== undefined) {
      throw new Error("store is already open");
    }
    store = await Store.open(options);
    // snapshot は登録したテーブルだけを返すため、テストページでも開いた時点で登録する
    await store.table(TABLE, SAMPLE_SCHEMA);
  },

  async appendRows(start, count): Promise<void> {
    const table = await requireStore().table(TABLE, SAMPLE_SCHEMA);
    for (let offset = 0; offset < count; offset += 1) {
      table.append(sampleRow(start + offset));
    }
  },

  async commit(): Promise<void> {
    await requireStore().commit();
  },

  deleteRows(ids): Promise<number> {
    return requireStore().deleteWhere(TABLE, (row) => ids.includes(Number(row["sequence"])));
  },

  async readIds(): Promise<readonly number[]> {
    const rows = await requireStore().read(TABLE);
    return rows.map((row) => Number(row["sequence"])).toSorted((left, right) => left - right);
  },

  scopedSegmentCount(): Promise<number> {
    return requireStore().withIcebergSnapshot((snapshot) => snapshot.segments.length);
  },

  async segments(): Promise<readonly PublicSegment[]> {
    const segments = await segmentsOf();
    return segments.map((segment) => ({
      path: segment.path,
      partitionStartMs: String(segment.partitionStartMs),
      rows: String(segment.rows ?? 0n),
    }));
  },

  async metadata(): Promise<PublicMetadata> {
    const snapshot = await requireStore().icebergSnapshot();
    try {
      const record = snapshot.records.get(TABLE);
      if (record === undefined) {
        throw new Error(`catalog record is missing: table=${TABLE}`);
      }
      const parsed: unknown = JSON.parse(new TextDecoder().decode(record.metadataBytes));
      if (typeof parsed !== "object" || parsed === null) {
        throw new Error("metadata is not an object");
      }
      const formatVersion: unknown = Reflect.get(parsed, "format-version");
      if (typeof formatVersion !== "number") {
        throw new TypeError("format-version is not a number");
      }
      return {
        version: record.version,
        formatVersion,
        dataFiles: record.dataFiles.length,
      };
    } finally {
      await snapshot.close();
    }
  },

  versions(): Promise<readonly number[]> {
    return requireStore().icebergSnapshotVersions(TABLE);
  },

  async rowsAtVersion(version: number): Promise<number> {
    const snapshot = await requireStore().icebergSnapshot(version);
    try {
      return snapshot.segments.reduce((total, segment) => total + Number(segment.rows ?? 0n), 0);
    } finally {
      await snapshot.close();
    }
  },

  async compact(): Promise<{ readonly compacted: number; readonly replaced: number }> {
    const result = await requireStore().compact();
    return { compacted: result.compacted, replaced: result.replaced };
  },

  async footer(): Promise<PublicFooter> {
    const snapshot = await requireStore().icebergSnapshot();
    try {
      const [segment] = snapshot.segments;
      if (segment === undefined) {
        throw new Error("segment is missing");
      }
      const file = await snapshot.getFile(segment);
      const footer = await readParquetFooter(file);
      return { numRows: footer.numRows, columns: footer.columns.length };
    } finally {
      await snapshot.close();
    }
  },

  async close(): Promise<void> {
    const opened = requireStore();
    store = undefined;
    await opened.close();
  },

  async destroy(directory): Promise<void> {
    if (store !== undefined) {
      throw new Error("store is open");
    }
    await Store.destroy(directory);
  },
};

window.publicAkeTest = api;
