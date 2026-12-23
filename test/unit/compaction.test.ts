import { Effect, Exit, Layer } from "effect";
import { describe, expect, it } from "vitest";
import {
  decodeSnapshotFrame,
  encodeSnapshotFrame,
  type DatabaseSnapshot,
} from "../../src/codec/snapshot";
import { Engine, EngineLive, makeEngineLayer } from "../../src/engine/engine";
import { Outbox, makeOutboxLayer } from "../../src/outbox/outbox";
import { executeSql, type SelectResult } from "../../src/query/executor";
import type { TableSchema } from "../../src/schema/types";
import { makeInMemoryStorage } from "../../src/storage/memory";

const productsSchema: TableSchema = {
  name: "products",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "sku", type: "TEXT", nullable: false },
    { name: "category", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "active", type: "BOOLEAN", nullable: false },
    { name: "thumb", type: "BLOB", nullable: true },
  ],
  indexes: ["category"],
};

describe("Phase 8 WAL compaction and ping-pong A/B checkpointing", () => {
  it("round-trips binary snapshot frames and rejects CRC corruption or partial snapshots", async () => {
    const snapshot: DatabaseSnapshot = {
      checkpointTxId: 42n,
      tables: [
        {
          schema: productsSchema,
          indexes: [
            { name: "category", columns: ["category"], unique: false },
            { name: "idx_sku", columns: ["sku"], unique: true },
          ],
          rows: [
            {
              id: 1n,
              sku: "LATTE",
              category: "coffee",
              price_cents: 45000n,
              active: 1,
              thumb: new Uint8Array([0xde, 0xad, 0xbe, 0xef]),
            },
          ],
        },
      ],
    };

    const bytes = encodeSnapshotFrame(snapshot);
    const decoded = await Effect.runPromise(decodeSnapshotFrame(bytes));
    expect(decoded).toEqual(snapshot);

    const truncatedExit = await Effect.runPromiseExit(
      decodeSnapshotFrame(bytes.subarray(0, bytes.byteLength - 5)),
    );
    expect(Exit.isFailure(truncatedExit)).toBe(true);

    const flipped = bytes.slice();
    flipped[bytes.byteLength - 2] = flipped[bytes.byteLength - 2]! ^ 0xff;
    const corruptExit = await Effect.runPromiseExit(
      decodeSnapshotFrame(flipped),
    );
    expect(Exit.isFailure(corruptExit)).toBe(true);
  });

  it("compacts bloated WAL, alternates A/B slots, and preserves indexes, _outbox, and _tombstones", async () => {
    const storage = makeInMemoryStorage();
    const engineLayer = Layer.provide(EngineLive, storage.layer);
    const outboxLayer = Layer.provide(
      makeOutboxLayer({ trackedTables: ["products"] }),
      engineLayer,
    );
    const stack = Layer.merge(engineLayer, outboxLayer);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        const outbox = yield* Outbox;

        yield* outbox.createTable(productsSchema, { tracked: true });
        yield* engine.createIndex("products", {
          name: "idx_sku",
          columns: ["sku"],
          unique: true,
        });
        yield* engine.createIndex("products", {
          name: "idx_cat_price",
          columns: ["category", "price_cents"],
          unique: false,
        });

        yield* outbox.insert("products", {
          id: 1n,
          sku: "LATTE",
          category: "coffee",
          price_cents: 40000n,
          active: 1,
          thumb: new Uint8Array([1, 2, 3]),
        });
        yield* outbox.insert("products", {
          id: 2n,
          sku: "MOCHA",
          category: "coffee",
          price_cents: 50000n,
          active: 1,
          thumb: null,
        });

        for (let step = 1; step <= 40; step += 1) {
          yield* engine.update("products", {
            id: 1n,
            sku: "LATTE",
            category: "coffee",
            price_cents: BigInt(40000 + step * 100),
            active: 1,
            thumb: new Uint8Array([1, 2, 3]),
          });
        }

        const firstCkpt = yield* engine.checkpoint();
        expect(firstCkpt.slot).toBe("A");
        expect(firstCkpt.walBytesBefore).toBeGreaterThan(
          firstCkpt.snapshotBytes,
        );
        expect(firstCkpt.walBytesAfter).toBe(0);
        expect(storage.getDurableBytes().byteLength).toBe(0);
        expect(storage.getCheckpointBytes("A").byteLength).toBe(
          firstCkpt.snapshotBytes,
        );

        yield* outbox.softDelete("products", 2n);
        yield* outbox.insert("products", {
          id: 3n,
          sku: "MATCHA",
          category: "tea",
          price_cents: 48000n,
          active: 1,
          thumb: null,
        });

        const secondCkpt = yield* engine.checkpoint();
        expect(secondCkpt.slot).toBe("B");
        expect(secondCkpt.walBytesAfter).toBe(0);
        expect(secondCkpt.checkpointTxId).toBeGreaterThan(
          firstCkpt.checkpointTxId,
        );
      }).pipe(Effect.provide(stack)),
    );

    const restartedStorage = makeInMemoryStorage(
      storage.getDurableBytes(),
      storage.getAllCheckpointBytes(),
    );
    const restartedEngine = Layer.provide(EngineLive, restartedStorage.layer);
    const restartedOutbox = Layer.provide(
      makeOutboxLayer({ trackedTables: ["products"] }),
      restartedEngine,
    );
    const restartedStack = Layer.merge(restartedEngine, restartedOutbox);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        const outbox = yield* Outbox;

        expect(engine.recoveryReport.recoveredFromSlot).toBe("B");
        expect(engine.recoveryReport.committedTransactions).toBe(0);

        const p1 = yield* engine.getByPrimaryKey("products", 1n);
        expect(p1?.price_cents).toBe(44000n);
        expect(p1?.thumb).toEqual(new Uint8Array([1, 2, 3]));
        expect(yield* engine.getByPrimaryKey("products", 2n)).toBeUndefined();

        const tombstone = yield* outbox.getTombstone("products", 2n);
        expect(tombstone?.deleted).toBe(1);
        expect(tombstone?.version).toBe(1n);

        const pendingOutbox = yield* outbox.listPending();
        expect(pendingOutbox.map((rec) => rec.op)).toEqual([
          "INSERT",
          "INSERT",
          "DELETE",
          "INSERT",
        ]);

        const indexedSelect = (yield* executeSql(
          "SELECT id FROM products WHERE category = 'tea' AND price_cents >= 45000",
        )) as SelectResult;
        expect(indexedSelect.usedIndex).toBe("idx_cat_price");
        expect(indexedSelect.rows).toEqual([{ id: 3n }]);

        const uniqueViolationExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO products (id, sku, category, price_cents, active, thumb) VALUES (9, 'LATTE', 'coffee', 10000, 1, NULL)",
          ),
        );
        expect(Exit.isFailure(uniqueViolationExit)).toBe(true);
      }).pipe(Effect.provide(restartedStack)),
    );
  });

  it("recovers with zero data loss from crashes mid-snapshot-write and post-snapshot pre-WAL-truncate", async () => {
    const storage = makeInMemoryStorage();

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* executeSql(
          "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        );
        yield* executeSql("INSERT INTO items (id, name) VALUES (1, 'one')");
        const ckptA = yield* engine.checkpoint();
        expect(ckptA.slot).toBe("A");

        yield* executeSql("INSERT INTO items (id, name) VALUES (2, 'two')");

        storage.setFailNextCheckpointWrite("PowerLossWritingSlotB");
        const failedCkptB = yield* Effect.exit(engine.checkpoint());
        expect(Exit.isFailure(failedCkptB)).toBe(true);
      }).pipe(Effect.provide(Layer.provide(EngineLive, storage.layer))),
    );

    expect(storage.getCheckpointBytes("B").byteLength).toBeGreaterThan(0);

    const afterMidWriteCrash = makeInMemoryStorage(
      storage.getDurableBytes(),
      storage.getAllCheckpointBytes(),
    );

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        expect(engine.recoveryReport.recoveredFromSlot).toBe("A");
        expect(engine.recoveryReport.committedTransactions).toBe(1);

        const rows = (yield* executeSql(
          "SELECT * FROM items ORDER BY id ASC",
        )) as SelectResult;
        expect(rows.rows).toEqual([
          { id: 1n, name: "one" },
          { id: 2n, name: "two" },
        ]);

        yield* executeSql("INSERT INTO items (id, name) VALUES (3, 'three')");

        afterMidWriteCrash.setFailNextTruncate("PowerLossBeforeWalTruncate");
        const failedTruncateExit = yield* Effect.exit(engine.checkpoint());
        expect(Exit.isFailure(failedTruncateExit)).toBe(true);
      }).pipe(
        Effect.provide(Layer.provide(EngineLive, afterMidWriteCrash.layer)),
      ),
    );

    expect(afterMidWriteCrash.getDurableBytes().byteLength).toBeGreaterThan(0);

    const afterPreTruncateCrash = makeInMemoryStorage(
      afterMidWriteCrash.getDurableBytes(),
      afterMidWriteCrash.getAllCheckpointBytes(),
    );

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        expect(engine.recoveryReport.recoveredFromSlot).toBe("B");
        expect(engine.recoveryReport.committedTransactions).toBe(0);

        const rows = (yield* executeSql(
          "SELECT * FROM items ORDER BY id ASC",
        )) as SelectResult;
        expect(rows.rows).toEqual([
          { id: 1n, name: "one" },
          { id: 2n, name: "two" },
          { id: 3n, name: "three" },
        ]);
      }).pipe(
        Effect.provide(Layer.provide(EngineLive, afterPreTruncateCrash.layer)),
      ),
    );
  });

  it("auto-compacts when transactionsThreshold or walSizeThresholdBytes is reached", async () => {
    const storage = makeInMemoryStorage();
    const autoLayer = Layer.provide(
      makeEngineLayer({
        autoCompaction: {
          transactionsThreshold: 4,
        },
      }),
      storage.layer,
    );

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT NOT NULL)",
        );
        yield* executeSql("INSERT INTO logs (id, msg) VALUES (1, 'a')");
        yield* executeSql("INSERT INTO logs (id, msg) VALUES (2, 'b')");
        expect(storage.getCheckpointBytes("A").byteLength).toBe(0);

        yield* executeSql("INSERT INTO logs (id, msg) VALUES (3, 'c')");
        expect(storage.getCheckpointBytes("A").byteLength).toBeGreaterThan(0);
        expect(storage.getDurableBytes().byteLength).toBe(0);
      }).pipe(Effect.provide(autoLayer)),
    );

    const restarted = makeInMemoryStorage(
      storage.getDurableBytes(),
      storage.getAllCheckpointBytes(),
    );
    const recoveredRows = (await Effect.runPromise(
      executeSql("SELECT * FROM logs ORDER BY id ASC").pipe(
        Effect.provide(Layer.provide(EngineLive, restarted.layer)),
      ),
    )) as SelectResult;
    expect(recoveredRows.rows).toEqual([
      { id: 1n, msg: "a" },
      { id: 2n, msg: "b" },
      { id: 3n, msg: "c" },
    ]);
  });
});
