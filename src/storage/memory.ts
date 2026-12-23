import { Effect, Layer } from "effect";
import {
  StorageAdapter,
  StorageError,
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

export interface InMemoryStorageHandle {
  readonly adapter: StorageAdapterShape;
  readonly layer: Layer.Layer<StorageAdapter>;
  readonly getDurableBytes: () => Uint8Array;
  readonly getPendingBytes: () => Uint8Array;
  readonly simulateCleanCrash: () => void;
  readonly simulatePartialFlushCrash: (persistedPendingBytes: number) => void;
  readonly corruptDurableByteAt: (offset: number, xorMask?: number) => void;
  readonly appendRawDurableBytes: (bytes: Uint8Array) => void;
  readonly setFailNextFlush: (message: string | null) => void;
}

export const makeInMemoryStorage = (
  initialDurableBytes: Uint8Array = new Uint8Array(0),
): InMemoryStorageHandle => {
  let durable: Uint8Array = initialDurableBytes.slice();
  let pending: Uint8Array = new Uint8Array(0);
  let nextFlushFailureMessage: string | null = null;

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
  };

  return {
    adapter,
    layer: Layer.succeed(StorageAdapter, adapter),
    getDurableBytes: () => durable.slice(),
    getPendingBytes: () => pending.slice(),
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
    appendRawDurableBytes: (bytes) => {
      durable = concatBytes(durable, bytes);
    },
    setFailNextFlush: (message) => {
      nextFlushFailureMessage = message;
    },
  };
};

export const makeInMemoryStorageLayer = (
  initialDurableBytes?: Uint8Array,
): Layer.Layer<StorageAdapter> =>
  makeInMemoryStorage(initialDurableBytes).layer;
