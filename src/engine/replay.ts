import { Effect } from "effect";
import { scanValidFrames } from "../codec/frame";
import { decodeWalRecordFrame, type WalRecord } from "../codec/payload";
import type { StorageAdapterShape } from "../storage/adapter";
import { DatabaseState } from "./database-state";
import type { EngineRecoveryError } from "./errors";

export interface RecoveryReport {
  readonly validFrames: number;
  readonly committedTransactions: number;
  readonly uncommittedFramesIgnored: number;
  readonly truncatedBytes: number;
  readonly nextTxId: bigint;
}

export interface WalReplayOutcome {
  readonly state: DatabaseState;
  readonly report: RecoveryReport;
}

const applyWalRecord = (
  state: DatabaseState,
  record: Exclude<WalRecord, { readonly kind: "COMMIT" }>,
): Effect.Effect<void, EngineRecoveryError> => {
  switch (record.kind) {
    case "SCHEMA":
      return Effect.asVoid(state.createTable(record.schema));
    case "INSERT":
      return Effect.gen(function* () {
        const table = yield* state.getTable(record.tableName);
        yield* table.insert(record.row);
      });
    case "UPDATE":
      return Effect.gen(function* () {
        const table = yield* state.getTable(record.tableName);
        yield* table.update(record.row);
      });
    case "DELETE":
      return Effect.gen(function* () {
        const table = yield* state.getTable(record.tableName);
        yield* table.delete(record.primaryKey);
      });
    case "CREATE_INDEX":
      return Effect.gen(function* () {
        const table = yield* state.getTable(record.tableName);
        yield* table.createIndex(record.index);
      });
    case "DROP_INDEX":
      return Effect.gen(function* () {
        const table = yield* state.getTable(record.tableName);
        yield* table.dropIndex(record.indexName);
      });
  }
};

export const replayWalFromStorage = (
  storage: StorageAdapterShape,
): Effect.Effect<WalReplayOutcome, EngineRecoveryError> =>
  Effect.gen(function* () {
    const totalSize = yield* storage.size();
    const rawBytes =
      totalSize > 0
        ? yield* storage.read(0, totalSize)
        : new Uint8Array(0);

    const scan = scanValidFrames(rawBytes);
    const truncatedBytes = rawBytes.byteLength - scan.validByteLength;
    if (truncatedBytes > 0) {
      yield* storage.truncate(scan.validByteLength);
    }

    const state = new DatabaseState();
    const pendingByTxId = new Map<
      bigint,
      Array<Exclude<WalRecord, { readonly kind: "COMMIT" }>>
    >();
    let maxTxId = 0n;
    let committedTransactions = 0;

    for (const frame of scan.frames) {
      const record = yield* decodeWalRecordFrame(frame);
      if (record.txId > maxTxId) {
        maxTxId = record.txId;
      }

      if (record.kind === "COMMIT") {
        const pendingRecords = pendingByTxId.get(record.txId) ?? [];
        pendingByTxId.delete(record.txId);
        for (const pendingRecord of pendingRecords) {
          yield* applyWalRecord(state, pendingRecord);
        }
        committedTransactions += 1;
      } else {
        let bucket = pendingByTxId.get(record.txId);
        if (bucket === undefined) {
          bucket = [];
          pendingByTxId.set(record.txId, bucket);
        }
        bucket.push(record);
      }
    }

    let uncommittedFramesIgnored = 0;
    for (const leftovers of pendingByTxId.values()) {
      uncommittedFramesIgnored += leftovers.length;
    }

    return {
      state,
      report: {
        validFrames: scan.frames.length,
        committedTransactions,
        uncommittedFramesIgnored,
        truncatedBytes,
        nextTxId: maxTxId + 1n,
      },
    };
  });
