import { Effect } from "effect";
import { scanValidFrames } from "../codec/frame";
import { decodeWalRecordFrame, type WalRecord } from "../codec/payload";
import type { CheckpointSlot, StorageAdapterShape } from "../storage/adapter";
import {
  pickBestCheckpointSlot,
  restoreStateFromSnapshot,
} from "./compaction";
import { DatabaseState } from "./database-state";
import type { EngineRecoveryError } from "./errors";

export interface RecoveryReport {
  readonly validFrames: number;
  readonly committedTransactions: number;
  readonly uncommittedFramesIgnored: number;
  readonly truncatedBytes: number;
  readonly nextTxId: bigint;
  readonly recoveredFromSlot: CheckpointSlot | null;
  readonly checkpointTxId: bigint;
}

export interface WalReplayOutcome {
  readonly state: DatabaseState;
  readonly activeSlot: CheckpointSlot | null;
  readonly lastCommittedTxId: bigint;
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
    case "DROP_TABLE":
      return state.dropTable(record.tableName);
  }
};

export const replayWalFromStorage = (
  storage: StorageAdapterShape,
): Effect.Effect<WalReplayOutcome, EngineRecoveryError> =>
  Effect.gen(function* () {
    const selectedCheckpoint = yield* pickBestCheckpointSlot(storage);
    const state =
      selectedCheckpoint.snapshot !== null
        ? yield* restoreStateFromSnapshot(selectedCheckpoint.snapshot)
        : new DatabaseState();
    const baseTxId = selectedCheckpoint.snapshot?.checkpointTxId ?? 0n;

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

    const pendingByTxId = new Map<
      bigint,
      Array<Exclude<WalRecord, { readonly kind: "COMMIT" }>>
    >();
    let maxTxId = baseTxId;
    let lastCommittedTxId = baseTxId;
    let committedTransactions = 0;

    for (const frame of scan.frames) {
      const record = yield* decodeWalRecordFrame(frame);
      if (record.txId > maxTxId) {
        maxTxId = record.txId;
      }

      if (record.kind === "COMMIT") {
        const pendingRecords = pendingByTxId.get(record.txId) ?? [];
        pendingByTxId.delete(record.txId);
        if (record.txId > baseTxId) {
          for (const pendingRecord of pendingRecords) {
            yield* applyWalRecord(state, pendingRecord);
          }
          if (record.txId > lastCommittedTxId) {
            lastCommittedTxId = record.txId;
          }
          committedTransactions += 1;
        }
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
      activeSlot: selectedCheckpoint.activeSlot,
      lastCommittedTxId,
      report: {
        validFrames: scan.frames.length,
        committedTransactions,
        uncommittedFramesIgnored,
        truncatedBytes,
        nextTxId: maxTxId + 1n,
        recoveredFromSlot: selectedCheckpoint.activeSlot,
        checkpointTxId: baseTxId,
      },
    };
  });
