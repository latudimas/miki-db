import { Effect, Exit, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { Engine, EngineLive } from "../../src/engine/engine";
import {
  and,
  avg,
  between,
  colItem,
  count,
  createTable,
  dropTable,
  eq,
  havingAgg,
  havingAnd,
  inList,
  insertInto,
  like,
  max,
  min,
  notBetween,
  notInList,
  notLike,
  or,
  param,
  selectFrom,
  sum,
  updateTable,
} from "../../src/query/builder";
import {
  executeSql,
  type DropTableResult,
  type SelectResult,
} from "../../src/query/executor";
import { parseSql } from "../../src/query/parser";
import { makeInMemoryStorage } from "../../src/storage/memory";

describe("Phase 9 SQL completeness, bindings, aggregates, and multi-index planner", () => {
  it("supports parameterized queries (?) with AST parity and strict type validation", async () => {
    const insertBuilderAst = insertInto("items")
      .values({
        id: param(0),
        name: param(1),
        price_cents: param(2),
        active: param(3),
      })
      .toAst();
    const insertSqlAst = await Effect.runPromise(
      parseSql(
        "INSERT INTO items (id, name, price_cents, active) VALUES (?, ?, ?, ?)",
      ),
    );
    expect(insertSqlAst).toEqual(insertBuilderAst);

    const selectBuilderAst = selectFrom("items")
      .columns("id", "name")
      .where(and(between("price_cents", param(0), param(1)), like("name", param(2))))
      .toAst();
    const selectSqlAst = await Effect.runPromise(
      parseSql(
        "SELECT id, name FROM items WHERE price_cents BETWEEN ? AND ? AND name LIKE ?",
      ),
    );
    expect(selectSqlAst).toEqual(selectBuilderAst);

    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, price_cents INTEGER NOT NULL INDEX, active BOOLEAN NOT NULL)",
        );

        yield* executeSql(
          "INSERT INTO items (id, name, price_cents, active) VALUES (?, ?, ?, ?)",
          [1n, "Iced Latte (Large)", 48000n, 1],
        );
        yield* executeSql(
          "INSERT INTO items (id, name, price_cents, active) VALUES (?, ?, ?, ?)",
          [2n, "Hot Espresso", 30000n, 1],
        );
        yield* executeSql(
          "INSERT INTO items (id, name, price_cents, active) VALUES (?, ?, ?, ?)",
          [3n, "Matcha Latte", 52000n, 0],
        );

        const foundSql = (yield* executeSql(
          "SELECT id, name FROM items WHERE price_cents BETWEEN ? AND ? AND name LIKE ? ORDER BY id ASC",
          [30000n, 52000n, "%latte%"],
        )) as SelectResult;
        expect(foundSql.usedIndex).toBe("price_cents");
        expect(foundSql.rows).toEqual([
          { id: 1n, name: "Iced Latte (Large)" },
          { id: 3n, name: "Matcha Latte" },
        ]);

        const foundBuilder = yield* selectFrom("items")
          .columns("id", "name")
          .where(
            and(
              between("price_cents", param(0), param(1)),
              like("name", param(2)),
            ),
          )
          .orderBy("id", "ASC")
          .execute([30000n, 52000n, "%latte%"]);
        expect(foundBuilder).toEqual(foundSql);

        yield* updateTable("items")
          .set({ price_cents: param(0) })
          .where(eq("id", param(1)))
          .execute([35000n, 2n]);

        const updatedRow = (yield* executeSql(
          "SELECT price_cents FROM items WHERE id = ?",
          [2n],
        )) as SelectResult;
        expect(updatedRow.rows).toEqual([{ price_cents: 35000n }]);

        const missingParamExit = yield* Effect.exit(
          executeSql("SELECT * FROM items WHERE id = ?", []),
        );
        expect(Exit.isFailure(missingParamExit)).toBe(true);

        const floatBoundExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO items (id, name, price_cents, active) VALUES (?, ?, ?, ?)",
            [4n, "Bad", 19.99, 1],
          ),
        );
        expect(Exit.isFailure(floatBoundExit)).toBe(true);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("supports CREATE TABLE IF NOT EXISTS, DROP TABLE [IF EXISTS] with WAL persistence, and BETWEEN/IN/LIKE", async () => {
    const createIfNotExistsBuilder = createTable("notes")
      .ifNotExists()
      .column("id", "INTEGER", { primaryKey: true })
      .column("tag", "TEXT", { nullable: false, indexed: true })
      .toAst();
    const createIfNotExistsSql = await Effect.runPromise(
      parseSql(
        "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, tag TEXT NOT NULL INDEX)",
      ),
    );
    expect(createIfNotExistsSql).toEqual(createIfNotExistsBuilder);

    const dropIfExistsBuilder = dropTable("notes").ifExists().toAst();
    const dropIfExistsSql = await Effect.runPromise(
      parseSql("DROP TABLE IF EXISTS notes"),
    );
    expect(dropIfExistsSql).toEqual(dropIfExistsBuilder);

    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, tag TEXT NOT NULL INDEX, score INTEGER NOT NULL)",
        );
        yield* executeSql(
          "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, tag TEXT NOT NULL INDEX, score INTEGER NOT NULL)",
        );

        yield* executeSql(
          "INSERT INTO notes (id, tag, score) VALUES (1, 'alpha', 10)",
        );
        yield* executeSql(
          "INSERT INTO notes (id, tag, score) VALUES (2, 'beta', 20)",
        );
        yield* executeSql(
          "INSERT INTO notes (id, tag, score) VALUES (3, 'gamma', 30)",
        );
        yield* executeSql(
          "INSERT INTO notes (id, tag, score) VALUES (4, 'alpine', 40)",
        );

        const inRes = (yield* executeSql(
          "SELECT id FROM notes WHERE tag IN ('alpha', 'gamma') ORDER BY id ASC",
        )) as SelectResult;
        expect(inRes.usedIndex).toBe("tag");
        expect(inRes.rows).toEqual([{ id: 1n }, { id: 3n }]);

        const notInRes = yield* selectFrom("notes")
          .columns("id")
          .where(notInList("tag", ["alpha", "gamma"]))
          .orderBy("id", "ASC")
          .execute();
        expect(notInRes.rows).toEqual([{ id: 2n }, { id: 4n }]);

        const notBetweenRes = yield* selectFrom("notes")
          .columns("id")
          .where(notBetween("score", 15n, 35n))
          .orderBy("id", "ASC")
          .execute();
        expect(notBetweenRes.rows).toEqual([{ id: 1n }, { id: 4n }]);

        const likeSingleChar = (yield* executeSql(
          "SELECT id FROM notes WHERE tag LIKE 'b_ta'",
        )) as SelectResult;
        expect(likeSingleChar.rows).toEqual([{ id: 2n }]);

        const notLikeRes = yield* selectFrom("notes")
          .columns("id")
          .where(notLike("tag", "alp%"))
          .orderBy("id", "ASC")
          .execute();
        expect(notLikeRes.rows).toEqual([{ id: 2n }, { id: 3n }]);

        const dropMissingExit = yield* Effect.exit(
          executeSql("DROP TABLE nonexistent"),
        );
        expect(Exit.isFailure(dropMissingExit)).toBe(true);

        const dropMissingSafe = (yield* executeSql(
          "DROP TABLE IF EXISTS nonexistent",
        )) as DropTableResult;
        expect(dropMissingSafe.dropped).toBe(false);

        const dropped = (yield* executeSql("DROP TABLE notes")) as DropTableResult;
        expect(dropped.dropped).toBe(true);
      }).pipe(Effect.provide(layer)),
    );

    const restarted = makeInMemoryStorage(storage.getDurableBytes());
    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        expect(yield* engine.listTables()).toEqual([]);
      }).pipe(Effect.provide(Layer.provide(EngineLive, restarted.layer))),
    );
  });

  it("computes bigint-safe aggregates, GROUP BY, and HAVING with SQL/builder parity", async () => {
    const aggBuilderAst = selectFrom("sales")
      .select(
        colItem("category"),
        count("*", "cnt"),
        sum("amount_cents", "total_cents"),
        min("amount_cents", "min_cents"),
        max("amount_cents", "max_cents"),
        avg("amount_cents", "avg_cents"),
      )
      .groupBy("category")
      .having(
        havingAnd(
          havingAgg("COUNT", "*", ">=", 2n),
          havingAgg("SUM", "amount_cents", ">", 50000n),
        ),
      )
      .orderBy("total_cents", "DESC")
      .toAst();

    const aggSqlAst = await Effect.runPromise(
      parseSql(
        "SELECT category, COUNT(*) AS cnt, SUM(amount_cents) AS total_cents, MIN(amount_cents) AS min_cents, MAX(amount_cents) AS max_cents, AVG(amount_cents) AS avg_cents FROM sales GROUP BY category HAVING COUNT(*) >= 2 AND SUM(amount_cents) > 50000 ORDER BY total_cents DESC",
      ),
    );
    expect(aggSqlAst).toEqual(aggBuilderAst);

    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE sales (id INTEGER PRIMARY KEY, category TEXT NOT NULL, amount_cents INTEGER)",
        );

        const emptyCount = (yield* executeSql(
          "SELECT COUNT(*) AS cnt, SUM(amount_cents) AS total FROM sales",
        )) as SelectResult;
        expect(emptyCount.rows).toEqual([{ cnt: 0n, total: null }]);

        const emptyGrouped = (yield* executeSql(
          "SELECT category, COUNT(*) AS cnt FROM sales GROUP BY category",
        )) as SelectResult;
        expect(emptyGrouped.rows).toEqual([]);

        const hugeA = 9007199254740993n;
        const hugeB = 9007199254740995n;
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (1, 'coffee', 40000)",
        );
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (2, 'coffee', 60000)",
        );
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (3, 'coffee', NULL)",
        );
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (4, 'tea', 25000)",
        );
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (?, 'whale', ?)",
          [5n, hugeA],
        );
        yield* executeSql(
          "INSERT INTO sales (id, category, amount_cents) VALUES (?, 'whale', ?)",
          [6n, hugeB],
        );

        const groupedSql = (yield* executeSql(
          "SELECT category, COUNT(*) AS cnt, COUNT(amount_cents) AS non_null_cnt, SUM(amount_cents) AS total_cents, MIN(amount_cents) AS min_cents, MAX(amount_cents) AS max_cents, AVG(amount_cents) AS avg_cents FROM sales GROUP BY category HAVING COUNT(*) >= 2 AND SUM(amount_cents) > 50000 ORDER BY total_cents DESC",
        )) as SelectResult;

        expect(groupedSql.rows).toEqual([
          {
            category: "whale",
            cnt: 2n,
            non_null_cnt: 2n,
            total_cents: hugeA + hugeB,
            min_cents: hugeA,
            max_cents: hugeB,
            avg_cents: Number(hugeA + hugeB) / 2,
          },
          {
            category: "coffee",
            cnt: 3n,
            non_null_cnt: 2n,
            total_cents: 100000n,
            min_cents: 40000n,
            max_cents: 60000n,
            avg_cents: 50000,
          },
        ]);

        const groupedBuilder = yield* selectFrom("sales")
          .select(
            colItem("category"),
            count("*", "cnt"),
            count("amount_cents", "non_null_cnt"),
            sum("amount_cents", "total_cents"),
            min("amount_cents", "min_cents"),
            max("amount_cents", "max_cents"),
            avg("amount_cents", "avg_cents"),
          )
          .groupBy("category")
          .having(
            havingAnd(
              havingAgg("COUNT", "*", ">=", 2n),
              havingAgg("SUM", "amount_cents", ">", 50000n),
            ),
          )
          .orderBy("total_cents", "DESC")
          .execute();
        expect(groupedBuilder).toEqual(groupedSql);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("uses multi-index OR union and AND intersection in the query planner", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE products (id TEXT PRIMARY KEY, category TEXT NOT NULL INDEX, active BOOLEAN NOT NULL INDEX, price_cents INTEGER NOT NULL INDEX)",
        );

        yield* executeSql(
          "INSERT INTO products (id, category, active, price_cents) VALUES ('p1', 'coffee', 1, 45000)",
        );
        yield* executeSql(
          "INSERT INTO products (id, category, active, price_cents) VALUES ('p2', 'coffee', 0, 52000)",
        );
        yield* executeSql(
          "INSERT INTO products (id, category, active, price_cents) VALUES ('p3', 'tea', 1, 32000)",
        );
        yield* executeSql(
          "INSERT INTO products (id, category, active, price_cents) VALUES ('p4', 'pastry', 0, 28000)",
        );

        const andIntersect = (yield* executeSql(
          "SELECT id FROM products WHERE category = 'coffee' AND active = 1",
        )) as SelectResult;
        expect(andIntersect.usedIndex).toBe("category&active");
        expect(andIntersect.rows).toEqual([{ id: "p1" }]);

        const orUnionSameIdx = (yield* executeSql(
          "SELECT id FROM products WHERE category = 'coffee' OR category = 'tea' ORDER BY id ASC",
        )) as SelectResult;
        expect(orUnionSameIdx.usedIndex).toBe("category");
        expect(orUnionSameIdx.rows).toEqual([
          { id: "p1" },
          { id: "p2" },
          { id: "p3" },
        ]);

        const orUnionMultiIdx = yield* selectFrom("products")
          .columns("id")
          .where(or(eq("category", "tea"), eq("id", "p1"), eq("price_cents", 28000n)))
          .orderBy("id", "ASC")
          .execute();
        expect(orUnionMultiIdx.usedIndex).toBe("category|id|price_cents");
        expect(orUnionMultiIdx.rows).toEqual([
          { id: "p1" },
          { id: "p3" },
          { id: "p4" },
        ]);
      }).pipe(Effect.provide(layer)),
    );
  });
});
