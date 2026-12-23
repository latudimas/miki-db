import { Deferred, Effect, Exit, Fiber, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { encodeFrame } from "../../src/codec/frame";
import { encodeWalRecordFrame } from "../../src/codec/payload";
import { Engine, EngineLive } from "../../src/engine/engine";
import { StorageAdapter } from "../../src/storage/adapter";
import {
  makeInMemoryStorage,
  type InMemoryStorageHandle,
} from "../../src/storage/memory";
import type { TableSchema } from "../../src/schema/types";

const productsSchema: TableSchema = {
  name: "products",
  primaryKey: "id",
  columns: [
    { name: "id", type: "TEXT", nullable: false },
    { name: "sku", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "stock", type: "INTEGER", nullable: false },
  ],
  indexes: ["sku"],
};

const ordersSchema: TableSchema = {
  name: "orders",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "product_id", type: "TEXT", nullable: false },
    { name: "total_cents", type: "INTEGER", nullable: false },
    { name: "paid", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["product_id", "paid"],
};

const buildEngineLayer = (storage: InMemoryStorageHandle) =>
  Layer.provide(EngineLive, storage.layer);

describe("Engine transactions, isolation, and WAL crash recovery", () => {
  it("guarantees atomic visibility: live readers never observe uncommitted writes", async () => {
    const storage = makeInMemoryStorage();
    const layer = buildEngineLayer(storage);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(productsSchema);
        yield* engine.insert("products", {
          id: "p1",
          sku: "LATTE",
          price_cents: 45000n,
          stock: 10n,
        });

        const wroteFirst = yield* Deferred.make<void>();
        const releaseCommit = yield* Deferred.make<void>();

        const writerFiber = yield* Effect.forkChild(
          engine.transaction((tx) =>
            Effect.gen(function* () {
              yield* tx.update("products", {
                id: "p1",
                sku: "LATTE",
                price_cents: 45000n,
                stock: 9n,
              });
              yield* tx.insert("products", {
                id: "p2",
                sku: "MOCHA",
                price_cents: 50000n,
                stock: 5n,
              });

              const stagedP1 = yield* tx.getByPrimaryKey("products", "p1");
              expect(stagedP1?.stock).toBe(9n);

              yield* Deferred.succeed(wroteFirst, undefined);
              yield* Deferred.await(releaseCommit);
            }),
          ),
        );

        yield* Deferred.await(wroteFirst);

        const liveP1BeforeCommit = yield* engine.getByPrimaryKey(
          "products",
          "p1",
        );
        const liveP2BeforeCommit = yield* engine.getByPrimaryKey(
          "products",
          "p2",
        );
        const liveMochaIndexBeforeCommit = yield* engine.findByIndex(
          "products",
          "sku",
          "MOCHA",
        );

        expect(liveP1BeforeCommit?.stock).toBe(10n);
        expect(liveP2BeforeCommit).toBeUndefined();
        expect(liveMochaIndexBeforeCommit).toHaveLength(0);

        yield* Deferred.succeed(releaseCommit, undefined);
        yield* Fiber.join(writerFiber);

        const liveP1AfterCommit = yield* engine.getByPrimaryKey(
          "products",
          "p1",
        );
        const liveP2AfterCommit = yield* engine.getByPrimaryKey(
          "products",
          "p2",
        );
        const liveMochaIndexAfterCommit = yield* engine.findByIndex(
          "products",
          "sku",
          "MOCHA",
        );

        expect(liveP1AfterCommit?.stock).toBe(9n);
        expect(liveP2AfterCommit?.sku).toBe("MOCHA");
        expect(liveMochaIndexAfterCommit).toHaveLength(1);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("serializes concurrent writers with zero lost updates", async () => {
    const storage = makeInMemoryStorage();
    const layer = buildEngineLayer(storage);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(productsSchema);
        yield* engine.insert("products", {
          id: "p1",
          sku: "ESPRESSO",
          price_cents: 30000n,
          stock: 20n,
        });

        const workers = Array.from({ length: 12 }, () =>
          engine.transaction((tx) =>
            Effect.gen(function* () {
              const current = yield* tx.getByPrimaryKey("products", "p1");
              const nextStock = (current!.stock as bigint) - 1n;
              yield* tx.update("products", {
                id: "p1",
                sku: "ESPRESSO",
                price_cents: 30000n,
                stock: nextStock,
              });
            }),
          ),
        );

        yield* Effect.all(workers, { concurrency: "unbounded" });

        const finalRow = yield* engine.getByPrimaryKey("products", "p1");
        expect(finalRow?.stock).toBe(8n);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("discards buffered writes on explicit rollback, inner error, and WAL flush failure", async () => {
    const storage = makeInMemoryStorage();
    const layer = buildEngineLayer(storage);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(productsSchema);
        yield* engine.insert("products", {
          id: "p1",
          sku: "MATCHA",
          price_cents: 48000n,
          stock: 15n,
        });

        const walSizeAfterSeed = storage.getDurableBytes().byteLength;

        const rollbackExit = yield* Effect.exit(
          engine.transaction((tx) =>
            Effect.gen(function* () {
              yield* tx.update("products", {
                id: "p1",
                sku: "MATCHA",
                price_cents: 48000n,
                stock: 0n,
              });
              return yield* tx.rollback("cashier cancelled");
            }),
          ),
        );
        expect(Exit.isFailure(rollbackExit)).toBe(true);
        expect((yield* engine.getByPrimaryKey("products", "p1"))?.stock).toBe(
          15n,
        );
        expect(storage.getDurableBytes().byteLength).toBe(walSizeAfterSeed);

        const innerFailureExit = yield* Effect.exit(
          engine.transaction((tx) =>
            Effect.gen(function* () {
              yield* tx.update("products", {
                id: "p1",
                sku: "MATCHA",
                price_cents: 48000n,
                stock: 1n,
              });
              yield* tx.insert("products", {
                id: "p1",
                sku: "DUPLICATE",
                price_cents: 100n,
                stock: 1n,
              });
            }),
          ),
        );
        expect(Exit.isFailure(innerFailureExit)).toBe(true);
        expect((yield* engine.getByPrimaryKey("products", "p1"))?.stock).toBe(
          15n,
        );
        expect(storage.getDurableBytes().byteLength).toBe(walSizeAfterSeed);

        storage.setFailNextFlush("QuotaExceededError");
        const flushFailureExit = yield* Effect.exit(
          engine.update("products", {
            id: "p1",
            sku: "MATCHA",
            price_cents: 48000n,
            stock: 2n,
          }),
        );
        expect(Exit.isFailure(flushFailureExit)).toBe(true);
        expect((yield* engine.getByPrimaryKey("products", "p1"))?.stock).toBe(
          15n,
        );
        expect(storage.getDurableBytes().byteLength).toBe(walSizeAfterSeed);
        expect(storage.getPendingBytes().byteLength).toBe(0);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("replays committed transactions and rebuilds secondary indexes across restarts", async () => {
    const storage = makeInMemoryStorage();

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.transaction((tx) =>
          Effect.gen(function* () {
            yield* tx.createTable(productsSchema);
            yield* tx.createTable(ordersSchema);
            yield* tx.insert("products", {
              id: "p1",
              sku: "AMERICANO",
              price_cents: 32000n,
              stock: 10n,
            });
            yield* tx.insert("products", {
              id: "p2",
              sku: "CROISSANT",
              price_cents: 28000n,
              stock: 4n,
            });
          }),
        );

        yield* engine.transaction((tx) =>
          Effect.gen(function* () {
            yield* tx.update("products", {
              id: "p1",
              sku: "AMERICANO",
              price_cents: 32000n,
              stock: 8n,
            });
            yield* tx.insert("orders", {
              id: 1001n,
              product_id: "p1",
              total_cents: 64000n,
              paid: 1,
            });
            yield* tx.delete("products", "p2");
          }),
        );
      }).pipe(Effect.provide(buildEngineLayer(storage))),
    );

    const restartedStorage = makeInMemoryStorage(storage.getDurableBytes());
    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        expect(engine.recoveryReport.committedTransactions).toBe(2);
        expect(engine.recoveryReport.truncatedBytes).toBe(0);
        expect(engine.recoveryReport.uncommittedFramesIgnored).toBe(0);

        const p1 = yield* engine.getByPrimaryKey("products", "p1");
        expect(p1?.stock).toBe(8n);
        expect(yield* engine.getByPrimaryKey("products", "p2")).toBeUndefined();
        expect(
          yield* engine.findByIndex("products", "sku", "AMERICANO"),
        ).toHaveLength(1);
        expect(
          yield* engine.findByIndex("products", "sku", "CROISSANT"),
        ).toHaveLength(0);

        const paidOrders = yield* engine.findByIndex("orders", "paid", 1);
        expect(paidOrders).toHaveLength(1);
        expect(paidOrders[0]?.total_cents).toBe(64000n);
      }).pipe(Effect.provide(buildEngineLayer(restartedStorage))),
    );
  });

  it("truncates partial or CRC-corrupted WAL tails, ignores uncommitted frames, and resumes writing", async () => {
    const storage = makeInMemoryStorage();

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(productsSchema);
        yield* engine.insert("products", {
          id: "p1",
          sku: "OAT-LATTE",
          price_cents: 52000n,
          stock: 6n,
        });
      }).pipe(Effect.provide(buildEngineLayer(storage))),
    );

    const committedValidLength = storage.getDurableBytes().byteLength;

    const uncommittedFrameBytes = encodeFrame(
      encodeWalRecordFrame(
        {
          kind: "INSERT",
          txId: 99n,
          tableName: "products",
          row: {
            id: "p-uncommitted",
            sku: "GHOST",
            price_cents: 100n,
            stock: 1n,
          },
        },
        productsSchema,
      ),
    );

    const partialTailBytes = encodeFrame(
      encodeWalRecordFrame(
        {
          kind: "INSERT",
          txId: 100n,
          tableName: "products",
          row: {
            id: "p-partial",
            sku: "TORN",
            price_cents: 200n,
            stock: 1n,
          },
        },
        productsSchema,
      ),
    ).subarray(0, 19);

    storage.appendRawDurableBytes(uncommittedFrameBytes);
    storage.appendRawDurableBytes(partialTailBytes);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        const rawStorage = yield* StorageAdapter;

        expect(engine.recoveryReport.committedTransactions).toBe(2);
        expect(engine.recoveryReport.uncommittedFramesIgnored).toBe(1);
        expect(engine.recoveryReport.truncatedBytes).toBe(
          partialTailBytes.byteLength,
        );
        expect(yield* rawStorage.size()).toBe(
          committedValidLength + uncommittedFrameBytes.byteLength,
        );

        expect(
          yield* engine.getByPrimaryKey("products", "p-uncommitted"),
        ).toBeUndefined();
        expect(
          yield* engine.getByPrimaryKey("products", "p-partial"),
        ).toBeUndefined();
        expect((yield* engine.getByPrimaryKey("products", "p1"))?.sku).toBe(
          "OAT-LATTE",
        );

        const nextTxIdUsed = yield* engine.transaction((tx) =>
          Effect.gen(function* () {
            yield* tx.insert("products", {
              id: "p3",
              sku: "COLD-BREW",
              price_cents: 40000n,
              stock: 9n,
            });
            return tx.txId;
          }),
        );
        expect(nextTxIdUsed).toBeGreaterThan(99n);
      }).pipe(
        Effect.provide(
          Layer.merge(storage.layer, buildEngineLayer(storage)),
        ),
      ),
    );

    const flippedStorage = makeInMemoryStorage(storage.getDurableBytes());
    const extraCorruptFrame = encodeFrame(
      encodeWalRecordFrame(
        {
          kind: "INSERT",
          txId: 200n,
          tableName: "products",
          row: {
            id: "p-corrupt",
            sku: "BITFLIP",
            price_cents: 500n,
            stock: 1n,
          },
        },
        productsSchema,
      ),
    );
    const offsetBeforeCorrupt = flippedStorage.getDurableBytes().byteLength;
    flippedStorage.appendRawDurableBytes(extraCorruptFrame);
    flippedStorage.corruptDurableByteAt(offsetBeforeCorrupt + 15, 0xff);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        expect(engine.recoveryReport.truncatedBytes).toBe(
          extraCorruptFrame.byteLength,
        );
        expect(
          yield* engine.getByPrimaryKey("products", "p-uncommitted"),
        ).toBeUndefined();
        expect(
          yield* engine.getByPrimaryKey("products", "p-corrupt"),
        ).toBeUndefined();
        expect((yield* engine.getByPrimaryKey("products", "p1"))?.sku).toBe(
          "OAT-LATTE",
        );
        expect((yield* engine.getByPrimaryKey("products", "p3"))?.sku).toBe(
          "COLD-BREW",
        );
      }).pipe(Effect.provide(buildEngineLayer(flippedStorage))),
    );
  });
});
