import { Effect, Exit, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { encodeFrame } from "../../src/codec/frame";
import { encodeWalRecordFrame } from "../../src/codec/payload";
import { Engine, EngineLive } from "../../src/engine/engine";
import { Outbox, makeOutboxLayer } from "../../src/outbox/outbox";
import type { TableSchema } from "../../src/schema/types";
import {
  makeInMemoryStorage,
  type InMemoryStorageHandle,
} from "../../src/storage/memory";

const ordersSchema: TableSchema = {
  name: "orders",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "sku", type: "TEXT", nullable: false },
    { name: "total_cents", type: "INTEGER", nullable: false },
    { name: "paid", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["sku"],
};

const scratchSchema: TableSchema = {
  name: "local_scratch",
  primaryKey: "id",
  columns: [
    { name: "id", type: "TEXT", nullable: false },
    { name: "note", type: "TEXT", nullable: false },
  ],
  indexes: [],
};

const buildOutboxStack = (
  storage: InMemoryStorageHandle,
  trackedTables: ReadonlyArray<string> = [],
) => {
  const engineLayer = Layer.provide(EngineLive, storage.layer);
  const outboxLayer = Layer.provide(
    makeOutboxLayer({ trackedTables }),
    engineLayer,
  );
  return Layer.merge(engineLayer, outboxLayer);
};

describe("Phase 5 transactional outbox and tombstone soft-deletes", () => {
  it("atomically captures tracked table mutations into _outbox and tracks tombstones", async () => {
    const storage = makeInMemoryStorage();
    const layer = buildOutboxStack(storage);

    await Effect.runPromise(
      Effect.gen(function* () {
        const outbox = yield* Outbox;
        const engine = yield* Engine;

        yield* outbox.createTable(ordersSchema, { tracked: true });
        yield* outbox.createTable(scratchSchema, { tracked: false });

        expect(outbox.isTracked("orders")).toBe(true);
        expect(outbox.isTracked("local_scratch")).toBe(false);

        yield* outbox.transaction((tx) =>
          Effect.gen(function* () {
            yield* tx.insert("orders", {
              id: 1n,
              sku: "LATTE",
              total_cents: 45000n,
              paid: 0,
            });
            yield* tx.update("orders", {
              id: 1n,
              sku: "LATTE",
              total_cents: 45000n,
              paid: 1,
            });
            yield* tx.insert("local_scratch", {
              id: "tmp-1",
              note: "untracked",
            });
          }),
        );

        yield* outbox.softDelete("orders", 1n);

        expect(yield* engine.getByPrimaryKey("orders", 1n)).toBeUndefined();

        const tombstoneAfterDelete = yield* outbox.getTombstone("orders", 1n);
        expect(tombstoneAfterDelete?.deleted).toBe(1);
        expect(tombstoneAfterDelete?.version).toBe(1n);

        yield* outbox.insert("orders", {
          id: 1n,
          sku: "LATTE-REBORN",
          total_cents: 50000n,
          paid: 1,
        });

        const tombstoneAfterReinsert = yield* outbox.getTombstone("orders", 1n);
        expect(tombstoneAfterReinsert?.deleted).toBe(0);
        expect(tombstoneAfterReinsert?.version).toBe(2n);

        const pending = yield* outbox.listPending();
        expect(pending).toHaveLength(4);
        expect(pending.map((rec) => rec.seq)).toEqual([1n, 2n, 3n, 4n]);
        expect(pending.map((rec) => rec.op)).toEqual([
          "INSERT",
          "UPDATE",
          "DELETE",
          "INSERT",
        ]);
        expect(pending.map((rec) => rec.tombstone)).toEqual([0, 0, 1, 0]);
        expect(pending[0]?.payload.total_cents).toBe(45000n);
        expect(pending[1]?.payload.paid).toBe(1);
        expect(pending[2]?.payload.sku).toBe("LATTE");
        expect(pending[3]?.payload.sku).toBe("LATTE-REBORN");

        const uniqueRecordIds = new Set(pending.map((rec) => rec.recordId));
        expect(uniqueRecordIds.size).toBe(4);

        const acked = yield* outbox.acknowledge(1n);
        expect(acked.acked).toBe(1);

        const remainingPending = yield* outbox.listPending();
        expect(remainingPending.map((rec) => rec.seq)).toEqual([2n, 3n, 4n]);
        expect(yield* outbox.listAll()).toHaveLength(4);

        const missingAckExit = yield* Effect.exit(outbox.acknowledge(999n));
        expect(Exit.isFailure(missingAckExit)).toBe(true);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("discards both user mutations and _outbox records atomically on rollback, error, or flush failure", async () => {
    const storage = makeInMemoryStorage();
    const layer = buildOutboxStack(storage);

    await Effect.runPromise(
      Effect.gen(function* () {
        const outbox = yield* Outbox;
        const engine = yield* Engine;

        yield* outbox.createTable(ordersSchema, { tracked: true });
        yield* outbox.insert("orders", {
          id: 10n,
          sku: "ESPRESSO",
          total_cents: 30000n,
          paid: 1,
        });

        const rollbackExit = yield* Effect.exit(
          outbox.transaction((tx) =>
            Effect.gen(function* () {
              yield* tx.insert("orders", {
                id: 11n,
                sku: "MOCHA",
                total_cents: 42000n,
                paid: 0,
              });
              yield* tx.softDelete("orders", 10n);
              return yield* tx.rollback("aborted by caller");
            }),
          ),
        );
        expect(Exit.isFailure(rollbackExit)).toBe(true);

        expect(yield* engine.getByPrimaryKey("orders", 10n)).toBeDefined();
        expect(yield* engine.getByPrimaryKey("orders", 11n)).toBeUndefined();
        expect(yield* outbox.getTombstone("orders", 10n)).toBeUndefined();
        expect((yield* outbox.listAll()).map((rec) => rec.seq)).toEqual([1n]);

        storage.setFailNextFlush("DiskFull");
        const flushFailureExit = yield* Effect.exit(
          outbox.insert("orders", {
            id: 12n,
            sku: "FAILED-FLUSH",
            total_cents: 10000n,
            paid: 0,
          }),
        );
        expect(Exit.isFailure(flushFailureExit)).toBe(true);
        expect(yield* engine.getByPrimaryKey("orders", 12n)).toBeUndefined();
        expect((yield* outbox.listAll()).map((rec) => rec.seq)).toEqual([1n]);

        yield* outbox.insert("orders", {
          id: 13n,
          sku: "AFTER-ABORT",
          total_cents: 25000n,
          paid: 1,
        });
        expect((yield* outbox.listAll()).map((rec) => rec.seq)).toEqual([
          1n,
          2n,
        ]);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("persists _outbox, _tombstones, and monotonic sequence across WAL crash recovery", async () => {
    const storage = makeInMemoryStorage();

    await Effect.runPromise(
      Effect.gen(function* () {
        const outbox = yield* Outbox;
        yield* outbox.createTable(ordersSchema, { tracked: true });
        yield* outbox.insert("orders", {
          id: 100n,
          sku: "MATCHA",
          total_cents: 48000n,
          paid: 1,
        });
        yield* outbox.softDelete("orders", 100n);
        yield* outbox.acknowledge(1n);
      }).pipe(Effect.provide(buildOutboxStack(storage))),
    );

    const tornTail = encodeFrame(
      encodeWalRecordFrame(
        {
          kind: "INSERT",
          txId: 777n,
          tableName: "orders",
          row: {
            id: 999n,
            sku: "TORN",
            total_cents: 1n,
            paid: 0,
          },
        },
        ordersSchema,
      ),
    ).subarray(0, 17);
    storage.appendRawDurableBytes(tornTail);

    const recoveredStorage = makeInMemoryStorage(storage.getDurableBytes());
    await Effect.runPromise(
      Effect.gen(function* () {
        const outbox = yield* Outbox;
        const engine = yield* Engine;

        expect(engine.recoveryReport.truncatedBytes).toBe(tornTail.byteLength);
        expect(yield* engine.getByPrimaryKey("orders", 100n)).toBeUndefined();

        const tombstone = yield* outbox.getTombstone("orders", 100n);
        expect(tombstone?.deleted).toBe(1);
        expect(tombstone?.version).toBe(1n);

        const allBefore = yield* outbox.listAll();
        expect(allBefore.map((rec) => rec.seq)).toEqual([1n, 2n]);
        expect(allBefore[0]?.acked).toBe(1);
        expect(allBefore[1]?.acked).toBe(0);
        expect(allBefore[1]?.tombstone).toBe(1);

        const pendingBefore = yield* outbox.listPending();
        expect(pendingBefore.map((rec) => rec.seq)).toEqual([2n]);

        yield* outbox.insert("orders", {
          id: 101n,
          sku: "POST-CRASH",
          total_cents: 33000n,
          paid: 1,
        });

        const allAfter = yield* outbox.listAll();
        expect(allAfter.map((rec) => rec.seq)).toEqual([1n, 2n, 3n]);
      }).pipe(Effect.provide(buildOutboxStack(recoveredStorage, ["orders"]))),
    );
  });
});
