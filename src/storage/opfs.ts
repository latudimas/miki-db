import { Effect, Layer } from "effect";
import {
  StorageAdapter,
  StorageError,
  type CheckpointSlot,
  type StorageAdapterShape,
  type StorageOperation,
} from "./adapter";

export interface SyncAccessHandleLike {
  getSize(): number;
  read(buffer: ArrayBufferView, options?: { at?: number }): number;
  write(buffer: ArrayBufferView, options?: { at?: number }): number;
  flush(): void;
  truncate(newSize: number): void;
  close(): void;
}

export interface OpfsFileHandleLike {
  createSyncAccessHandle?: () => Promise<SyncAccessHandleLike>;
}

export interface OpfsDirectoryLike {
  getFileHandle(
    name: string,
    options?: { create?: boolean },
  ): Promise<OpfsFileHandleLike>;
  getDirectoryHandle?(
    name: string,
    options?: { create?: boolean },
  ): Promise<OpfsDirectoryLike>;
}

export interface OpfsStorageOptions {
  readonly fileName?: string;
  readonly directoryPath?: ReadonlyArray<string>;
  readonly getRootDirectory?: () => Promise<OpfsDirectoryLike>;
}

export interface OpfsCheckpointHandles {
  readonly A: SyncAccessHandleLike;
  readonly B: SyncAccessHandleLike;
}

export interface OpfsStorageHandle {
  readonly fileName: string;
  readonly adapter: StorageAdapterShape;
  readonly close: () => Effect.Effect<void, StorageError>;
}

const DEFAULT_WAL_FILE_NAME = "miki-db.wal";

export const checkpointFileNameForSlot = (
  fileName: string,
  slot: CheckpointSlot,
): string => `${fileName}.ckpt-${slot.toLowerCase()}`;

const toStorageError = (
  operation: StorageOperation,
  cause: unknown,
): StorageError =>
  new StorageError({
    operation,
    message:
      cause instanceof Error ? cause.message : `OPFS ${operation} failed`,
    cause,
  });

const readAllFromSyncHandle = (handle: SyncAccessHandleLike): Uint8Array => {
  const totalSize = handle.getSize();
  if (totalSize === 0) {
    return new Uint8Array(0);
  }
  const buffer = new Uint8Array(totalSize);
  let totalRead = 0;
  while (totalRead < totalSize) {
    const bytesRead = handle.read(buffer.subarray(totalRead), {
      at: totalRead,
    });
    if (bytesRead <= 0) {
      break;
    }
    totalRead += bytesRead;
  }
  return totalRead === totalSize ? buffer : buffer.slice(0, totalRead);
};

const writeFullToSyncHandle = (
  handle: SyncAccessHandleLike,
  data: Uint8Array,
): void => {
  handle.truncate(0);
  let totalWritten = 0;
  while (totalWritten < data.byteLength) {
    const written = handle.write(data.subarray(totalWritten), {
      at: totalWritten,
    });
    if (written <= 0) {
      throw new Error("OPFS sync access handle wrote 0 bytes");
    }
    totalWritten += written;
  }
  handle.flush();
};

export const makeOpfsStorageFromHandle = (
  handle: SyncAccessHandleLike,
  fileName: string = DEFAULT_WAL_FILE_NAME,
  checkpointHandles?: OpfsCheckpointHandles,
): OpfsStorageHandle => {
  let closed = false;
  const fallbackCheckpoints: Record<CheckpointSlot, Uint8Array> = {
    A: new Uint8Array(0),
    B: new Uint8Array(0),
  };

  const ensureOpen = (
    operation: StorageOperation,
  ): Effect.Effect<void, StorageError> =>
    closed
      ? Effect.fail(
          new StorageError({
            operation,
            message: `OPFS storage handle for '${fileName}' is already closed`,
          }),
        )
      : Effect.void;

  const adapter: StorageAdapterShape = {
    read: (offset, length) =>
      Effect.gen(function* () {
        yield* ensureOpen("read");
        if (!Number.isInteger(offset) || offset < 0) {
          return yield* Effect.fail(
            new StorageError({
              operation: "read",
              message: `Invalid read offset: ${offset}`,
            }),
          );
        }
        if (!Number.isInteger(length) || length < 0) {
          return yield* Effect.fail(
            new StorageError({
              operation: "read",
              message: `Invalid read length: ${length}`,
            }),
          );
        }

        return yield* Effect.try({
          try: () => {
            const currentSize = handle.getSize();
            if (offset > currentSize) {
              throw new RangeError(
                `Read offset ${offset} exceeds storage size ${currentSize}`,
              );
            }
            const readableLength = Math.min(length, currentSize - offset);
            const buffer = new Uint8Array(readableLength);
            let totalRead = 0;
            while (totalRead < readableLength) {
              const bytesRead = handle.read(buffer.subarray(totalRead), {
                at: offset + totalRead,
              });
              if (bytesRead <= 0) {
                break;
              }
              totalRead += bytesRead;
            }
            return totalRead === readableLength
              ? buffer
              : buffer.slice(0, totalRead);
          },
          catch: (cause) => toStorageError("read", cause),
        });
      }),

    append: (data) =>
      Effect.gen(function* () {
        yield* ensureOpen("append");
        return yield* Effect.try({
          try: () => {
            const startOffset = handle.getSize();
            let totalWritten = 0;
            while (totalWritten < data.byteLength) {
              const written = handle.write(data.subarray(totalWritten), {
                at: startOffset + totalWritten,
              });
              if (written <= 0) {
                throw new Error("OPFS sync access handle wrote 0 bytes");
              }
              totalWritten += written;
            }
            return handle.getSize();
          },
          catch: (cause) => toStorageError("append", cause),
        });
      }),

    flush: () =>
      Effect.gen(function* () {
        yield* ensureOpen("flush");
        yield* Effect.try({
          try: () => {
            handle.flush();
          },
          catch: (cause) => toStorageError("flush", cause),
        });
      }),

    truncate: (length) =>
      Effect.gen(function* () {
        yield* ensureOpen("truncate");
        if (!Number.isInteger(length) || length < 0) {
          return yield* Effect.fail(
            new StorageError({
              operation: "truncate",
              message: `Invalid truncate length: ${length}`,
            }),
          );
        }
        yield* Effect.try({
          try: () => {
            const currentSize = handle.getSize();
            if (length > currentSize) {
              throw new RangeError(
                `Truncate length ${length} exceeds storage size ${currentSize}`,
              );
            }
            handle.truncate(length);
            handle.flush();
          },
          catch: (cause) => toStorageError("truncate", cause),
        });
      }),

    size: () =>
      Effect.gen(function* () {
        yield* ensureOpen("size");
        return yield* Effect.try({
          try: () => handle.getSize(),
          catch: (cause) => toStorageError("size", cause),
        });
      }),

    readCheckpoint: (slot) =>
      Effect.gen(function* () {
        yield* ensureOpen("readCheckpoint");
        if (checkpointHandles === undefined) {
          return fallbackCheckpoints[slot].slice();
        }
        return yield* Effect.try({
          try: () => readAllFromSyncHandle(checkpointHandles[slot]),
          catch: (cause) => toStorageError("readCheckpoint", cause),
        });
      }),

    writeCheckpoint: (slot, data) =>
      Effect.gen(function* () {
        yield* ensureOpen("writeCheckpoint");
        if (checkpointHandles === undefined) {
          fallbackCheckpoints[slot] = data.slice();
          return;
        }
        yield* Effect.try({
          try: () => {
            writeFullToSyncHandle(checkpointHandles[slot], data);
          },
          catch: (cause) => toStorageError("writeCheckpoint", cause),
        });
      }),
  };

  const close = (): Effect.Effect<void, StorageError> =>
    Effect.suspend(() => {
      if (closed) {
        return Effect.void;
      }
      closed = true;
      return Effect.try({
        try: () => {
          handle.close();
          checkpointHandles?.A.close();
          checkpointHandles?.B.close();
        },
        catch: (cause) => toStorageError("flush", cause),
      });
    });

  return {
    fileName,
    adapter,
    close,
  };
};

const defaultGetRootDirectory = (): Promise<OpfsDirectoryLike> => {
  if (
    typeof navigator === "undefined" ||
    navigator.storage === undefined ||
    typeof navigator.storage.getDirectory !== "function"
  ) {
    return Promise.reject(
      new Error("OPFS navigator.storage.getDirectory() is unavailable"),
    );
  }
  return navigator.storage.getDirectory() as Promise<OpfsDirectoryLike>;
};

export const openOpfsStorage = (
  options: OpfsStorageOptions = {},
): Effect.Effect<OpfsStorageHandle, StorageError> => {
  const fileName = options.fileName ?? DEFAULT_WAL_FILE_NAME;
  const directoryPath = options.directoryPath ?? [];
  const getRootDirectory = options.getRootDirectory ?? defaultGetRootDirectory;

  return Effect.tryPromise({
    try: async () => {
      let directory = await getRootDirectory();
      for (const segment of directoryPath) {
        if (typeof directory.getDirectoryHandle !== "function") {
          throw new Error(
            "OPFS directory handle does not support getDirectoryHandle()",
          );
        }
        directory = await directory.getDirectoryHandle(segment, {
          create: true,
        });
      }

      const openSync = async (name: string): Promise<SyncAccessHandleLike> => {
        const fileHandle = await directory.getFileHandle(name, {
          create: true,
        });
        if (typeof fileHandle.createSyncAccessHandle !== "function") {
          throw new Error(
            "OPFS createSyncAccessHandle() is only available inside a Dedicated Web Worker",
          );
        }
        return fileHandle.createSyncAccessHandle();
      };

      const walHandle = await openSync(fileName);
      let ckptA: SyncAccessHandleLike | undefined;
      let ckptB: SyncAccessHandleLike | undefined;
      try {
        ckptA = await openSync(checkpointFileNameForSlot(fileName, "A"));
        ckptB = await openSync(checkpointFileNameForSlot(fileName, "B"));
      } catch (cause) {
        ckptA?.close();
        ckptB?.close();
        walHandle.close();
        throw cause;
      }

      return makeOpfsStorageFromHandle(walHandle, fileName, {
        A: ckptA,
        B: ckptB,
      });
    },
    catch: (cause) => toStorageError("read", cause),
  });
};

export const makeOpfsStorageLayer = (
  options: OpfsStorageOptions = {},
): Layer.Layer<StorageAdapter, StorageError> =>
  Layer.effect(
    StorageAdapter,
    Effect.acquireRelease(openOpfsStorage(options), (handle) =>
      Effect.ignore(handle.close()),
    ).pipe(Effect.map((handle) => handle.adapter)),
  );
