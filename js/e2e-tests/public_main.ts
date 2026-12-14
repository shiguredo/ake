// 配布物 (dist) を相手にする E2E テスト用のページ。
//
// 公開 API だけを使う。低レベル Store、エンジン、OPFS、カタログの直接操作は公開して
// いないため、ここでは `@shiguredo/ake` の Store と、読み取り専用の
// Parquet API だけを使う。

import { Store, StoreEncryptionError } from "@shiguredo/ake";
import type { SegmentInfo } from "@shiguredo/ake";
import { buildIcebergTable, readParquetFooter } from "@shiguredo/ake/api";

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
  readonly openStore: (options: Parameters<typeof Store.open>[0]) => Promise<void>;
  /** 公開済みの全テーブルを新しい鍵で複製する */
  readonly copyEncrypted: typeof Store.copyEncrypted;
  /** 低レベル API の結果と保存した暗号文の対応を調べる */
  readonly checkEncryptedExport: (directory: string) => Promise<boolean>;
  /** 行を追加する */
  readonly appendRows: (start: number, count: number) => Promise<void>;
  /** 追加した行を確定する */
  readonly commit: () => Promise<void>;
  /** 指定した ID の行を削除し、削除した行数を返す */
  readonly deleteRows: (ids: readonly number[]) => Promise<number>;
  /** 削除を反映した行の ID を昇順に返す */
  readonly readIds: () => Promise<readonly number[]>;
  /** withSnapshot のコールバック内でセグメント数を数える */
  readonly scopedSegmentCount: () => Promise<number>;
  /** 公開されているセグメントを返す */
  readonly segments: () => Promise<readonly PublicSegment[]>;
  /** 復号せずに読み取ったファイルを、セグメントのパスごとに返す */
  readonly storedFiles: () => Promise<Map<string, Uint8Array>>;
  /** 現在の版の metadata を返す */
  readonly metadata: () => Promise<PublicMetadata>;
  /** 登録しているテーブルをコンパクションする */
  readonly compact: () => Promise<{ readonly compacted: number; readonly replaced: number }>;
  /** 公開されているセグメントの Footer を読む */
  readonly footer: () => Promise<PublicFooter>;
  /** ストアを閉じる */
  readonly close: () => Promise<void>;
  /** ディレクトリを破棄する */
  readonly destroy: (directory: string) => Promise<void>;
  /** 鍵に関する失敗かどうかを判定する */
  readonly isEncryptionError: (error: unknown) => boolean;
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
  const snapshot = await requireStore().snapshot();
  try {
    return snapshot.segments;
  } finally {
    await snapshot.close();
  }
}

const api: PublicAkeTestApi = {
  copyEncrypted: (source, destination) => Store.copyEncrypted(source, destination),

  async checkEncryptedExport(directory) {
    const opened = requireStore();
    const build = (decrypt: boolean) =>
      opened.withSnapshot(
        (snapshot) =>
          buildIcebergTable({ directory, table: TABLE, schema: SAMPLE_SCHEMA, snapshot }),
        { decrypt },
      );
    const { dataFiles } = await build(false);
    const [file] = dataFiles;
    if (
      file === undefined ||
      file.sizeInBytes !== BigInt(file.file.size) ||
      file.statistics !== undefined ||
      file.splitOffsets.length > 0
    ) {
      return false;
    }
    try {
      await build(true);
    } catch (error) {
      return error instanceof TypeError;
    }
    return false;
  },

  async openStore(options): Promise<void> {
    if (store !== undefined) {
      throw new Error("store is already open");
    }
    store = await Store.open(options);
    // snapshot は登録したテーブルだけを返すため、テストページでも開いた時点で登録する
    await store.openTable(TABLE, SAMPLE_SCHEMA);
  },

  async appendRows(start, count): Promise<void> {
    const table = await requireStore().openTable(TABLE, SAMPLE_SCHEMA);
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
    return requireStore().withSnapshot((snapshot) => snapshot.segments.length);
  },

  async segments(): Promise<readonly PublicSegment[]> {
    const segments = await segmentsOf();
    return segments.map((segment) => ({
      path: segment.path,
      partitionStartMs: String(segment.partitionStartMs),
      rows: String(segment.rows ?? 0n),
    }));
  },

  storedFiles(): Promise<Map<string, Uint8Array>> {
    // スナップショットを閉じた後でも比較できるように、File ではなく内容を保持する。
    return requireStore().withSnapshot(async (snapshot) => {
      const files = new Map<string, Uint8Array>();
      for (const segment of snapshot.segments) {
        const file = await snapshot.getFile(segment);
        files.set(segment.path, new Uint8Array(await file.arrayBuffer()));
      }
      return files;
    });
  },

  async metadata(): Promise<PublicMetadata> {
    const snapshot = await requireStore().snapshot();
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
      // 行は引き継ぐが、スナップショットと時刻の履歴には最新版だけが載る
      const currentId: unknown = Reflect.get(parsed, "current-snapshot-id");
      for (const key of ["snapshots", "snapshot-log"]) {
        const entries: unknown = Reflect.get(parsed, key);
        if (!Array.isArray(entries) || entries.length !== 1) {
          throw new Error(`${key} に最新版だけが残っていない`);
        }
        const entry: unknown = entries[0];
        if (
          typeof currentId !== "number" ||
          typeof entry !== "object" ||
          entry === null ||
          Reflect.get(entry, "snapshot-id") !== currentId
        ) {
          throw new Error(`${key} が最新版を指していない`);
        }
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

  async compact(): Promise<{ readonly compacted: number; readonly replaced: number }> {
    const result = await requireStore().compact();
    return { compacted: result.compacted, replaced: result.replaced };
  },

  async footer(): Promise<PublicFooter> {
    const snapshot = await requireStore().snapshot();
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

  isEncryptionError(error): boolean {
    return error instanceof StoreEncryptionError;
  },
};

window.publicAkeTest = api;
