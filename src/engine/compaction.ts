import { Effect, Exit } from "effect";
import {
  decodeSnapshotFrame,
  encodeSnapshotFrame,
  type DatabaseSnapshot,
  type SnapshotTableEntry,
} from "../codec/snapshot";
import type {
  CheckpointSlot,
  StorageAdapterShape,
  StorageError,
} from "../storage/adapter";
import { DatabaseState } from "./database-state";
import type { EngineRecoveryError } from "./errors";

export interface CheckpointReport {
  readonly slot: CheckpointSlot;
  readonly checkpointTxId: bigint;
  readonly tableCount: number;
  readonly rowCount: number;
  readonly snapshotBytes: number;
  readonly walBytesBefore: number;
  readonly walBytesAfter: number;
}

export interface AutoCompactionConfig {
  readonly walSizeThresholdBytes?: number;
  readonly transactionsThreshold?: number;
}

export interface SelectedCheckpoint {
  readonly activeSlot: CheckpointSlot | null;
  readonly snapshot: DatabaseSnapshot | null;
}

export const chooseInactiveSlot = (
  activeSlot: CheckpointSlot | null,
): CheckpointSlot => (activeSlot === "A" ? "B" : "A");

export const buildSnapshotFromState = (
  state: DatabaseState,
  checkpointTxId: bigint,
): Effect.Effect<DatabaseSnapshot, never> =>
  Effect.sync(() => {
    const tables: Array<SnapshotTableEntry> = [];
    for (const schema of state.listTables()) {
      const store = Effect.runSync(state.getTable(schema.name));
      tables.push({
        schema,
        indexes: store.listIndexes(),
        rows: store.scanAll(),
      });
    }
    return {
      checkpointTxId,
      tables,
    };
  });

export const restoreStateFromSnapshot = (
  snapshot: DatabaseSnapshot,
): Effect.Effect<DatabaseState, EngineRecoveryError> =>
  Effect.gen(function* () {
    const state = new DatabaseState();
    for (const entry of snapshot.tables) {
      const store = yield* state.createTable(entry.schema);
      const desiredNames = new Set(entry.indexes.map((idx) => idx.name));
      for (const existing of store.listIndexes()) {
        if (!desiredNames.has(existing.name)) {
          yield* store.dropIndex(existing.name);
        }
      }
      const currentNames = new Set(store.listIndexes().map((idx) => idx.name));
      for (const indexDef of entry.indexes) {
        if (!currentNames.has(indexDef.name)) {
          yield* store.createIndex(indexDef);
        }
      }
      for (const row of entry.rows) {
        yield* store.insert(row);
      }
    }
    return state;
  });

const tryDecodeSlot = (
  storage: StorageAdapterShape,
  slot: CheckpointSlot,
): Effect.Effect<DatabaseSnapshot | null, StorageError> =>
  Effect.gen(function* () {
    const bytes = yield* storage.readCheckpoint(slot);
    if (bytes.byteLength === 0) {
      return null;
    }
    const exit = yield* Effect.exit(decodeSnapshotFrame(bytes));
    if (Exit.isSuccess(exit)) {
      return exit.value;
    }
    return null;
  });

export const pickBestCheckpointSlot = (
  storage: StorageAdapterShape,
): Effect.Effect<SelectedCheckpoint, StorageError> =>
  Effect.gen(function* () {
    const snapA = yield* tryDecodeSlot(storage, "A");
    const snapB = yield* tryDecodeSlot(storage, "B");

    if (snapA !== null && snapB !== null) {
      if (snapA.checkpointTxId >= snapB.checkpointTxId) {
        return { activeSlot: "A", snapshot: snapA };
      }
      return { activeSlot: "B", snapshot: snapB };
    }
    if (snapA !== null) {
      return { activeSlot: "A", snapshot: snapA };
    }
    if (snapB !== null) {
      return { activeSlot: "B", snapshot: snapB };
    }
    return { activeSlot: null, snapshot: null };
  });

export const executeCheckpoint = (
  storage: StorageAdapterShape,
  state: DatabaseState,
  activeSlot: CheckpointSlot | null,
  checkpointTxId: bigint,
): Effect.Effect<CheckpointReport, StorageError> =>
  Effect.gen(function* () {
    const targetSlot = chooseInactiveSlot(activeSlot);
    const walBytesBefore = yield* storage.size();
    const snapshot = yield* buildSnapshotFromState(state, checkpointTxId);
    const snapshotBytes = encodeSnapshotFrame(snapshot);

    yield* storage.writeCheckpoint(targetSlot, snapshotBytes);
    yield* storage.truncate(0);
    const walBytesAfter = yield* storage.size();

    let rowCount = 0;
    for (const table of snapshot.tables) {
      rowCount += table.rows.length;
    }

    return {
      slot: targetSlot,
      checkpointTxId,
      tableCount: snapshot.tables.length,
      rowCount,
      snapshotBytes: snapshotBytes.byteLength,
      walBytesBefore,
      walBytesAfter,
    };
  });
