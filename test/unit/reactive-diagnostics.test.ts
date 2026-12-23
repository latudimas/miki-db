import { Effect, Exit, Fiber, Layer, Stream } from "effect";
import { describe, expect, it } from "vitest";
import { Engine, EngineLive, type TableChangeEvent } from "../../src/engine/engine";
import { and, eq, gte, selectFrom } from "../../src/query/builder";
import {
  executeSql,
  explainSql,
  watchSql,
  type ExplainResult,
} from "../../src/query/executor";
import { makeInMemoryStorage } from "../../src/storage/memory";

describe("Phase 10 reactive change streams, EXPLAIN plans, and engine stats", () => {
  it("emits reactive change events atomically after commit and streams live watchSql results", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* executeSql(
          "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT NOT NULL, done BOOLEAN NOT NULL)",
        );

        const collectedEvents: Array<TableChangeEvent> = [];
        const eventFiber = yield* Effect.forkChild(
          engine.tableChanges("tasks").pipe(
            Stream.take(2),
            Stream.runForEach((event) =>
              Effect.sync(() => {
                collectedEvents.push(event);
              }),
            ),
          ),
        );

        const watchedSnapshots: Array<number> = [];
        const watchFiber = yield* Effect.forkChild(
          watchSql("SELECT * FROM tasks WHERE done = 0").pipe(
            Stream.take(3),
            Stream.runForEach((res) =>
              Effect.sync(() => {
                watchedSnapshots.push(res.rows.length);
              }),
            ),
          ),
        );

        yield* Effect.yieldNow;
        yield* Effect.yieldNow;

        const rollbackExit = yield* Effect.exit(
          engine.transaction((tx) =>
            Effect.gen(function* () {
              yield* tx.insert("tasks", {
                id: 999n,
                title: "rolled-back",
                done: 0,
              });
              return yield* tx.rollback("no notification");
            }),
          ),
        );
        expect(Exit.isFailure(rollbackExit)).toBe(true);

        yield* executeSql(
          "INSERT INTO tasks (id, title, done) VALUES (1, 'write spec', 0)",
        );
        yield* executeSql(
          "INSERT INTO tasks (id, title, done) VALUES (2, 'ship phase 10', 0)",
        );

        yield* Fiber.join(eventFiber);
        yield* Fiber.join(watchFiber);

        expect(collectedEvents).toHaveLength(2);
        expect(collectedEvents[0]?.tables).toEqual(["tasks"]);
        expect(collectedEvents[0]?.operations).toEqual([
          { table: "tasks", kind: "INSERT" },
        ]);
        expect(watchedSnapshots).toEqual([0, 1, 2]);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("produces detailed EXPLAIN plans across PK, B+Tree range, IN, intersection, union, and full scan", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE products (id TEXT PRIMARY KEY, category TEXT NOT NULL INDEX, active BOOLEAN NOT NULL INDEX, price_cents INTEGER NOT NULL)",
        );
        yield* executeSql(
          "CREATE INDEX idx_cat_price ON products (category, price_cents)",
        );

        const pkPlan = (yield* executeSql(
          "EXPLAIN SELECT * FROM products WHERE id = 'p1'",
        )) as ExplainResult;
        expect(pkPlan.plan.scanType).toBe("PRIMARY_KEY_LOOKUP");
        expect(pkPlan.plan.usedIndex).toBe("id");

        const rangePlan = yield* explainSql(
          "SELECT * FROM products WHERE category = ? AND price_cents >= ? AND price_cents <= ? ORDER BY price_cents DESC LIMIT 5",
          ["coffee", 30000n, 50000n],
        );
        expect(rangePlan.plan.scanType).toBe("INDEX_RANGE");
        expect(rangePlan.plan.usedIndex).toBe("idx_cat_price");
        expect(rangePlan.plan.prefixValues).toEqual(["coffee"]);
        expect(rangePlan.plan.rangeBounds).toEqual({
          column: "price_cents",
          lower: { value: 30000n, inclusive: true },
          upper: { value: 50000n, inclusive: true },
        });
        expect(rangePlan.plan.orderSatisfiedByIndex).toBe(true);
        expect(rangePlan.plan.reverse).toBe(true);
        expect(rangePlan.plan.limitPushdown).toBe(5);

        const builderPlan = yield* selectFrom("products")
          .where(and(eq("category", "coffee"), gte("price_cents", 30000n)))
          .orderBy("price_cents", "DESC")
          .limit(5)
          .explain();
        expect(builderPlan.plan.scanType).toBe("INDEX_RANGE");
        expect(builderPlan.plan.usedIndex).toBe("idx_cat_price");

        const intersectPlan = yield* explainSql(
          "SELECT * FROM products WHERE category = 'coffee' AND active = 1",
        );
        expect(intersectPlan.plan.scanType).toBe("INDEX_INTERSECTION");
        expect(intersectPlan.plan.usedIndex).toBe("category&active");

        const unionPlan = yield* explainSql(
          "SELECT * FROM products WHERE category = 'tea' OR id = 'p1'",
        );
        expect(unionPlan.plan.scanType).toBe("INDEX_UNION");
        expect(unionPlan.plan.usedIndex).toBe("category|id");

        const inPlan = yield* explainSql(
          "SELECT * FROM products WHERE category IN ('coffee', 'tea')",
        );
        expect(inPlan.plan.scanType).toBe("INDEX_IN");
        expect(inPlan.plan.usedIndex).toBe("category");

        const fullPlan = yield* explainSql(
          "SELECT * FROM products WHERE price_cents > 1000",
        );
        expect(fullPlan.plan.scanType).toBe("FULL_SCAN");
        expect(fullPlan.plan.usedIndex).toBeNull();
      }).pipe(Effect.provide(layer)),
    );
  });

  it("reports accurate engine storage, checkpoint, and table stats", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* executeSql(
          "CREATE TABLE items (id INTEGER PRIMARY KEY, sku TEXT NOT NULL INDEX)",
        );
        yield* executeSql("INSERT INTO items (id, sku) VALUES (1, 'A')");
        yield* executeSql("INSERT INTO items (id, sku) VALUES (2, 'B')");

        const before = yield* engine.stats();
        expect(before.tableCount).toBe(1);
        expect(before.totalRows).toBe(2);
        expect(before.walBytes).toBeGreaterThan(0);
        expect(before.checkpointABytes).toBe(0);
        expect(before.activeCheckpointSlot).toBeNull();
        expect(before.tables[0]?.rowCount).toBe(2);
        expect(before.tables[0]?.indexCount).toBe(1);

        yield* engine.checkpoint();

        const after = yield* engine.stats();
        expect(after.walBytes).toBe(0);
        expect(after.checkpointABytes).toBeGreaterThan(0);
        expect(after.activeCheckpointSlot).toBe("A");
        expect(after.totalRows).toBe(2);
      }).pipe(Effect.provide(layer)),
    );
  });
});
