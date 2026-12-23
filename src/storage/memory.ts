import { Effect, Layer } from "effect";
import {
  StorageAdapter,
  StorageError,
  type CheckpointSlot,
  type StorageAdapterShape,
} from "./adapter";

const concatBytes = (first: Uint8Array, second: Uint8Array): Uint8Array => {
  if (first.byteLength === 0) {
    return second.slice();
  }
  if (second.byteLength === 0) {
    return first.slice();
  }
  const combined = new Uint8Array(first.byteLength + second.byteLength);
  combined.set(first, 0);
  combined.set(second, first.byteLength);
  return combined;
};

export interface InitialCheckpointSlots {
  readonly A?: Uint8Array;
  readonly B?: Uint8Array;
}

export interface InMemoryStorageHandle {
  readonly adapter: StorageAdapterShape;
  readonly layer: Layer.Layer<StorageAdapter>;
  readonly getDurableBytes: () => Uint8Array;
  readonly getPendingBytes: () => Uint8Array;
  readonly getCheckpointBytes: (slot: CheckpointSlot) => Uint8Array;
  readonly getAllCheckpointBytes: () => {
    readonly A: Uint8Array;
    readonly B: Uint8Array;
  };
  readonly simulateCleanCrash: () => void;
  readonly simulatePartialFlushCrash: (persistedPendingBytes: number) => void;
  readonly corruptDurableByteAt: (offset: number, xorMask?: number) => void;
  readonly corruptCheckpointByteAt: (
    slot: CheckpointSlot,
    offset: number,
    xorMask?: number,
  ) => void;
  readonly truncateCheckpointBytes: (
    slot: CheckpointSlot,
    length: number,
  ) => void;
  readonly appendRawDurableBytes: (bytes: Uint8Array) => void;
  readonly setFailNextFlush: (message: string | null) => void;
  readonly setFailNextCheckpointWrite: (message: string | null) => void;
  readonly setFailNextTruncate: (message: string | null) => void;
}

export const makeInMemoryStorage = (
  initialDurableBytes: Uint8Array = new Uint8Array(0),
  initialCheckpoints: InitialCheckpointSlots = {},
): InMemoryStorageHandle => {
  let durable: Uint8Array = initialDurableBytes.slice();
  let pending: Uint8Array = new Uint8Array(0);
  const checkpoints: Record<CheckpointSlot, Uint8Array> = {
    A: initialCheckpoints.A ? initialCheckpoints.A.slice() : new Uint8Array(0),
    B: initialCheckpoints.B ? initialCheckpoints.B.slice() : new Uint8Array(0),
  };
  let nextFlushFailureMessage: string | null = null;
  let nextCheckpointWriteFailureMessage: string | null = null;
  let nextTruncateFailureMessage: string | null = null;

  const logicalBytes = (): Uint8Array => concatBytes(durable, pending);

  const adapter: StorageAdapterShape = {
    read: (offset, length) =>
      Effect.suspend(() => {
        if (!Number.isInteger(offset) || offset < 0) {
          return Effect.fail(
            new StorageError({
              operation: "read",
              message: `Invalid read offset: ${offset}`,
            }),
          );
        }
        if (!Number.isInteger(length) || length < 0) {
          return Effect.fail(
            new StorageError({
              operation: "read",
              message: `Invalid read length: ${length}`,
            }),
          );
        }
        const combined = logicalBytes();
        if (offset > combined.byteLength) {
          return Effect.fail(
            new StorageError({
              operation: "read",
              message: `Read offset ${offset} exceeds storage size ${combined.byteLength}`,
            }),
          );
        }
        const end = Math.min(offset + length, combined.byteLength);
        return Effect.succeed(combined.slice(offset, end));
      }),

    append: (data) =>
      Effect.suspend(() => {
        pending = concatBytes(pending, data);
        return Effect.succeed(durable.byteLength + pending.byteLength);
      }),

    flush: () =>
      Effect.suspend(() => {
        if (nextFlushFailureMessage !== null) {
          const message = nextFlushFailureMessage;
          nextFlushFailureMessage = null;
          return Effect.fail(
            new StorageError({
              operation: "flush",
              message,
            }),
          );
        }
        if (pending.byteLength > 0) {
          durable = concatBytes(durable, pending);
          pending = new Uint8Array(0);
        }
        return Effect.void;
      }),

    truncate: (length) =>
      Effect.suspend(() => {
        if (nextTruncateFailureMessage !== null) {
          const message = nextTruncateFailureMessage;
          nextTruncateFailureMessage = null;
          return Effect.fail(
            new StorageError({
              operation: "truncate",
              message,
            }),
          );
        }
        if (!Number.isInteger(length) || length < 0) {
          return Effect.fail(
            new StorageError({
              operation: "truncate",
              message: `Invalid truncate length: ${length}`,
            }),
          );
        }
        const combined = logicalBytes();
        if (length > combined.byteLength) {
          return Effect.fail(
            new StorageError({
              operation: "truncate",
              message: `Truncate length ${length} exceeds storage size ${combined.byteLength}`,
            }),
          );
        }
        durable = combined.slice(0, length);
        pending = new Uint8Array(0);
        return Effect.void;
      }),

    size: () => Effect.sync(() => durable.byteLength + pending.byteLength),

    readCheckpoint: (slot) => Effect.sync(() => checkpoints[slot].slice()),

    writeCheckpoint: (slot, data) =>
      Effect.suspend(() => {
        if (nextCheckpointWriteFailureMessage !== null) {
          const message = nextCheckpointWriteFailureMessage;
          nextCheckpointWriteFailureMessage = null;
          const partialLen = Math.floor(data.byteLength / 2);
          checkpoints[slot] = data.slice(0, partialLen);
          return Effect.fail(
            new StorageError({
              operation: "writeCheckpoint",
              message,
            }),
          );
        }
        checkpoints[slot] = data.slice();
        return Effect.void;
      }),
  };

  return {
    adapter,
    layer: Layer.succeed(StorageAdapter, adapter),
    getDurableBytes: () => durable.slice(),
    getPendingBytes: () => pending.slice(),
    getCheckpointBytes: (slot) => checkpoints[slot].slice(),
    getAllCheckpointBytes: () => ({
      A: checkpoints.A.slice(),
      B: checkpoints.B.slice(),
    }),
    simulateCleanCrash: () => {
      pending = new Uint8Array(0);
    },
    simulatePartialFlushCrash: (persistedPendingBytes) => {
      const clamped = Math.max(
        0,
        Math.min(Math.trunc(persistedPendingBytes), pending.byteLength),
      );
      if (clamped > 0) {
        durable = concatBytes(durable, pending.subarray(0, clamped));
      }
      pending = new Uint8Array(0);
    },
    corruptDurableByteAt: (offset, xorMask = 0x01) => {
      if (offset >= 0 && offset < durable.byteLength) {
        durable[offset] = (durable[offset]! ^ xorMask) & 0xff;
      }
    },
    corruptCheckpointByteAt: (slot, offset, xorMask = 0x01) => {
      const target = checkpoints[slot];
      if (offset >= 0 && offset < target.byteLength) {
        target[offset] = (target[offset]! ^ xorMask) & 0xff;
      }
    },
    truncateCheckpointBytes: (slot, length) => {
      const clamped = Math.max(
        0,
        Math.min(Math.trunc(length), checkpoints[slot].byteLength),
      );
      checkpoints[slot] = checkpoints[slot].slice(0, clamped);
    },
    appendRawDurableBytes: (bytes) => {
      durable = concatBytes(durable, bytes);
    },
    setFailNextFlush: (message) => {
      nextFlushFailureMessage = message;
    },
    setFailNextCheckpointWrite: (message) => {
      nextCheckpointWriteFailureMessage = message;
    },
    setFailNextTruncate: (message) => {
      nextTruncateFailureMessage = message;
    },
  };
};

export const makeInMemoryStorageLayer = (
  initialDurableBytes?: Uint8Array,
  initialCheckpoints?: InitialCheckpointSlots,
): Layer.Layer<StorageAdapter> =>
  makeInMemoryStorage(initialDurableBytes, initialCheckpoints).layer;
