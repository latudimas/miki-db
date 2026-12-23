import { Deferred, Effect, Exit, Fiber } from "effect";
import { describe, expect, it } from "vitest";
import {
  makeInMemoryWriteLock,
  makeNavigatorWriteLock,
  type LockMode,
  type WebLockManagerLike,
} from "../../src/storage/locks";
import {
  makeOpfsStorageFromHandle,
  openOpfsStorage,
  type OpfsDirectoryLike,
  type SyncAccessHandleLike,
} from "../../src/storage/opfs";
import { attachWorkerHandler, type WorkerPortLike } from "../../src/storage/worker";
import { makeWorkerClient, type WorkerLike } from "../../src/storage/worker-client";
import type {
  WorkerOutboundMessage,
  WorkerRequest,
} from "../../src/storage/worker-protocol";
import type { SelectResult } from "../../src/query/executor";

const createFakeSyncHandle = (): {
  readonly handle: SyncAccessHandleLike;
  readonly getFlushedCount: () => number;
  readonly isClosed: () => boolean;
} => {
  let bytes = new Uint8Array(0);
  let flushedCount = 0;
  let closed = false;

  const handle: SyncAccessHandleLike = {
    getSize: () => bytes.byteLength,
    read: (buffer, options) => {
      const target = new Uint8Array(
        buffer.buffer,
        buffer.byteOffset,
        buffer.byteLength,
      );
      const at = options?.at ?? 0;
      const available = Math.max(0, bytes.byteLength - at);
      const count = Math.min(target.byteLength, available);
      target.set(bytes.subarray(at, at + count), 0);
      return count;
    },
    write: (buffer, options) => {
      const source = new Uint8Array(
        buffer.buffer,
        buffer.byteOffset,
        buffer.byteLength,
      );
      const at = options?.at ?? bytes.byteLength;
      const needed = at + source.byteLength;
      if (needed > bytes.byteLength) {
        const grown = new Uint8Array(needed);
        grown.set(bytes, 0);
        bytes = grown;
      }
      bytes.set(source, at);
      return source.byteLength;
    },
    flush: () => {
      flushedCount += 1;
    },
    truncate: (newSize) => {
      bytes = bytes.slice(0, newSize);
    },
    close: () => {
      closed = true;
    },
  };

  return {
    handle,
    getFlushedCount: () => flushedCount,
    isClosed: () => closed,
  };
};

const createFakeLockManager = (): WebLockManagerLike => {
  const queues = new Map<string, Promise<void>>();
  return {
    request: async <T>(
      name: string,
      options: { readonly mode: LockMode },
      callback: (lock: { readonly name: string; readonly mode: string } | null) => Promise<T>,
    ): Promise<T> => {
      const previous = queues.get(name) ?? Promise.resolve();
      let releaseCurrent = (): void => {};
      const current = new Promise<void>((resolve) => {
        releaseCurrent = resolve;
      });
      queues.set(
        name,
        previous.then(() => current),
      );
      await previous;
      try {
        return await callback({ name, mode: options.mode });
      } finally {
        releaseCurrent();
      }
    },
  };
};

describe("OPFSStorageAdapter and WriteLock", () => {
  it("reads, appends, flushes, truncates, and closes SyncAccessHandle cleanly", async () => {
    const fake = createFakeSyncHandle();
    const opfs = makeOpfsStorageFromHandle(fake.handle, "test.wal");

    await Effect.runPromise(
      Effect.gen(function* () {
        expect(yield* opfs.adapter.size()).toBe(0);
        const size1 = yield* opfs.adapter.append(new Uint8Array([1, 2, 3, 4]));
        expect(size1).toBe(4);
        yield* opfs.adapter.flush();
        expect(fake.getFlushedCount()).toBe(1);

        const readAll = yield* opfs.adapter.read(0, 4);
        expect(readAll).toEqual(new Uint8Array([1, 2, 3, 4]));

        yield* opfs.adapter.truncate(2);
        expect(yield* opfs.adapter.size()).toBe(2);
        expect(yield* opfs.adapter.read(0, 2)).toEqual(new Uint8Array([1, 2]));

        yield* opfs.close();
        expect(fake.isClosed()).toBe(true);
      }),
    );

    const readAfterCloseExit = await Effect.runPromiseExit(
      opfs.adapter.read(0, 1),
    );
    expect(Exit.isFailure(readAfterCloseExit)).toBe(true);
  });

  it("serializes exclusive locks via navigator.locks bridge and in-memory fallback", async () => {
    const navLock = makeNavigatorWriteLock(createFakeLockManager());
    const events: Array<string> = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        const enteredFirst = yield* Deferred.make<void>();
        const releaseFirst = yield* Deferred.make<void>();

        const firstFiber = yield* Effect.forkChild(
          navLock.withExclusiveLock(
            "miki-db:pos.wal",
            Effect.gen(function* () {
              events.push("first:start");
              yield* Deferred.succeed(enteredFirst, undefined);
              yield* Deferred.await(releaseFirst);
              events.push("first:end");
            }),
          ),
        );

        yield* Deferred.await(enteredFirst);

        const secondFiber = yield* Effect.forkChild(
          navLock.withExclusiveLock(
            "miki-db:pos.wal",
            Effect.sync(() => {
              events.push("second:run");
            }),
          ),
        );

        yield* Effect.yieldNow;
        expect(events).toEqual(["first:start"]);

        yield* Deferred.succeed(releaseFirst, undefined);
        yield* Fiber.join(firstFiber);
        yield* Fiber.join(secondFiber);
        expect(events).toEqual(["first:start", "first:end", "second:run"]);
      }),
    );

    const memLock = makeInMemoryWriteLock();
    const counter = { value: 0 };
    await Effect.runPromise(
      Effect.all(
        Array.from({ length: 5 }, () =>
          memLock.withExclusiveLock(
            "shared",
            Effect.sync(() => {
              counter.value += 1;
            }),
          ),
        ),
        { concurrency: "unbounded" },
      ),
    );
    expect(counter.value).toBe(5);
  });

  it("fails with StorageError when createSyncAccessHandle is unavailable", async () => {
    const dirWithoutSync: OpfsDirectoryLike = {
      getFileHandle: async () => ({}),
    };
    const exit = await Effect.runPromiseExit(
      openOpfsStorage({
        fileName: "main-thread.wal",
        getRootDirectory: async () => dirWithoutSync,
      }),
    );
    expect(Exit.isFailure(exit)).toBe(true);
  });

  it("bridges WorkerClient and attachWorkerHandler over message ports", async () => {
    const handles = new Map<string, ReturnType<typeof createFakeSyncHandle>>();
    const getOrCreateFake = (name: string) => {
      let entry = handles.get(name);
      if (entry === undefined) {
        entry = createFakeSyncHandle();
        handles.set(name, entry);
      }
      return entry;
    };
    const fakeRoot: OpfsDirectoryLike = {
      getFileHandle: async (name) => ({
        createSyncAccessHandle: async () => getOrCreateFake(name).handle,
      }),
    };

    const workerListeners: Array<(event: { readonly data: WorkerRequest }) => void> = [];
    const clientListeners: Array<(event: { readonly data: WorkerOutboundMessage }) => void> = [];

    const hostPort: WorkerPortLike = {
      postMessage: (message) => {
        for (const listener of clientListeners) {
          listener({ data: message });
        }
      },
      addEventListener: (_type, listener) => {
        workerListeners.push(listener);
      },
    };

    const clientWorker: WorkerLike = {
      postMessage: (message) => {
        for (const listener of workerListeners) {
          listener({ data: message });
        }
      },
      addEventListener: (type, listener) => {
        if (type === "message") {
          clientListeners.push(
            listener as (event: { readonly data: WorkerOutboundMessage }) => void,
          );
        }
      },
      terminate: () => {},
    };

    attachWorkerHandler(hostPort, {
      writeLock: makeNavigatorWriteLock(createFakeLockManager()),
      getRootDirectory: async () => fakeRoot,
    });

    const client = makeWorkerClient(clientWorker);

    await Effect.runPromise(
      Effect.gen(function* () {
        const opened = yield* client.open({ fileName: "worker-unit.wal" });
        expect(opened.recoveryReport.committedTransactions).toBe(0);

        yield* client.executeSql(
          "CREATE TABLE items (id TEXT PRIMARY KEY, price_cents INTEGER NOT NULL)",
        );
        yield* client.executeSql(
          "INSERT INTO items (id, price_cents) VALUES ('i1', 15000)",
        );
        const selected = (yield* client.executeSql(
          "SELECT * FROM items WHERE id = 'i1'",
        )) as SelectResult;
        expect(selected.rows).toEqual([{ id: "i1", price_cents: 15000n }]);

        yield* client.close();
        expect(handles.get("worker-unit.wal")?.isClosed()).toBe(true);
      }),
    );
  });
});
