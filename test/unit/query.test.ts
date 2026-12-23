import { Effect, Exit, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { Engine, EngineLive } from "../../src/engine/engine";
import {
  and,
  blobLit,
  boolLit,
  createTable,
  deleteFrom,
  eq,
  gt,
  gte,
  insertInto,
  isNotNull,
  isNull,
  lt,
  lte,
  neq,
  or,
  selectFrom,
  updateTable,
} from "../../src/query/builder";
import {
  executeSql,
  executeSqlInTx,
  executeStatement,
  type SelectResult,
} from "../../src/query/executor";
import { parseSql } from "../../src/query/parser";
import { makeInMemoryStorage } from "../../src/storage/memory";

const buildLayer = () => {
  const storage = makeInMemoryStorage();
  return {
    storage,
    layer: Layer.provide(EngineLive, storage.layer),
  };
};

describe("Phase 4 dual query API and shared AST parity", () => {
  it("produces identical ASTs from the query builder and SQL parser across all statement kinds", async () => {
    const createBuilderAst = createTable("products")
      .column("id", "TEXT", { primaryKey: true })
      .column("sku", "TEXT", { nullable: false, indexed: true })
      .column("price_cents", "INTEGER", { nullable: false })
      .column("tax_rate", "REAL", { nullable: true })
      .column("active", "BOOLEAN", { nullable: false, indexed: true })
      .column("payload", "BLOB", { nullable: true })
      .toAst();

    const createSqlAst = await Effect.runPromise(
      parseSql(
        "CREATE TABLE products (id TEXT PRIMARY KEY, sku TEXT NOT NULL INDEX, price_cents INTEGER NOT NULL, tax_rate REAL, active BOOLEAN NOT NULL INDEX, payload BLOB);",
      ),
    );
    expect(createSqlAst).toEqual(createBuilderAst);

    const insertBuilderAst = insertInto("products")
      .values({
        id: "p1",
        sku: "LATTE",
        price_cents: 45000n,
        tax_rate: 0.11,
        active: boolLit(1),
        payload: blobLit(new Uint8Array([0xca, 0xfe])),
      })
      .toAst();

    const insertSqlAst = await Effect.runPromise(
      parseSql(
        "INSERT INTO products (id, sku, price_cents, tax_rate, active, payload) VALUES ('p1', 'LATTE', 45000, 0.11, TRUE, X'cafe')",
      ),
    );
    expect(insertSqlAst).toEqual(insertBuilderAst);

    const updateBuilderAst = updateTable("products")
      .set({ price_cents: 48000n, tax_rate: null })
      .where(and(eq("sku", "LATTE"), neq("active", 0n)))
      .toAst();

    const updateSqlAst = await Effect.runPromise(
      parseSql(
        "UPDATE products SET price_cents = 48000, tax_rate = NULL WHERE sku = 'LATTE' AND active != 0",
      ),
    );
    expect(updateSqlAst).toEqual(updateBuilderAst);

    const deleteBuilderAst = deleteFrom("products")
      .where(or(lt("price_cents", 1000n), isNull("tax_rate")))
      .toAst();

    const deleteSqlAst = await Effect.runPromise(
      parseSql(
        "DELETE FROM products WHERE price_cents < 1000 OR tax_rate IS NULL",
      ),
    );
    expect(deleteSqlAst).toEqual(deleteBuilderAst);

    const selectBuilderAst = selectFrom("products")
      .columns("id", "sku", "price_cents")
      .where(
        and(
          or(eq("sku", "LATTE"), eq("sku", "MOCHA")),
          and(gte("price_cents", 20000n), lte("price_cents", 60000n)),
          isNotNull("sku"),
        ),
      )
      .orderBy("price_cents", "DESC")
      .orderBy("id", "ASC")
      .limit(2)
      .offset(1)
      .toAst();

    const selectSqlAst = await Effect.runPromise(
      parseSql(
        "SELECT id, sku, price_cents FROM products WHERE (sku = 'LATTE' OR sku = 'MOCHA') AND (price_cents >= 20000 AND price_cents <= 60000) AND sku IS NOT NULL ORDER BY price_cents DESC, id ASC LIMIT 2 OFFSET 1",
      ),
    );
    expect(selectSqlAst).toEqual(selectBuilderAst);
  });

  it("executes builder queries and SQL strings with identical results and uses indexes", async () => {
    const builderEnv = buildLayer();
    const sqlEnv = buildLayer();

    const runBuilder = Effect.gen(function* () {
      yield* createTable("products")
        .column("id", "TEXT", { primaryKey: true })
        .column("category", "TEXT", { nullable: false, indexed: true })
        .column("price_cents", "INTEGER", { nullable: false })
        .column("active", "BOOLEAN", { nullable: false })
        .execute();

      yield* insertInto("products")
        .values({
          id: "p1",
          category: "coffee",
          price_cents: 35000n,
          active: 1n,
        })
        .execute();
      yield* insertInto("products")
        .values({
          id: "p2",
          category: "coffee",
          price_cents: 48000n,
          active: 1n,
        })
        .execute();
      yield* insertInto("products")
        .values({
          id: "p3",
          category: "tea",
          price_cents: 29000n,
          active: 1n,
        })
        .execute();
      yield* insertInto("products")
        .values({
          id: "p4",
          category: "coffee",
          price_cents: 15000n,
          active: 0n,
        })
        .execute();

      const byPk = yield* selectFrom("products")
        .where(eq("id", "p2"))
        .execute();

      const bySecondary = yield* selectFrom("products")
        .columns("id", "price_cents")
        .where(and(eq("category", "coffee"), gt("price_cents", 20000n)))
        .orderBy("price_cents", "DESC")
        .execute();

      const byOrScan = yield* selectFrom("products")
        .columns("id")
        .where(or(eq("category", "tea"), eq("id", "p1")))
        .orderBy("id", "ASC")
        .limit(1)
        .offset(1)
        .execute();

      const updated = yield* updateTable("products")
        .set({ price_cents: 50000n })
        .where(and(eq("category", "coffee"), gt("price_cents", 40000n)))
        .execute();

      const deleted = yield* deleteFrom("products")
        .where(eq("active", 0n))
        .execute();

      const finalAll = yield* selectFrom("products")
        .orderBy("id", "ASC")
        .execute();

      return { byPk, bySecondary, byOrScan, updated, deleted, finalAll };
    });

    const runSql = Effect.gen(function* () {
      yield* executeSql(
        "CREATE TABLE products (id TEXT PRIMARY KEY, category TEXT NOT NULL INDEX, price_cents INTEGER NOT NULL, active BOOLEAN NOT NULL)",
      );
      yield* executeSql(
        "INSERT INTO products (id, category, price_cents, active) VALUES ('p1', 'coffee', 35000, 1)",
      );
      yield* executeSql(
        "INSERT INTO products (id, category, price_cents, active) VALUES ('p2', 'coffee', 48000, 1)",
      );
      yield* executeSql(
        "INSERT INTO products (id, category, price_cents, active) VALUES ('p3', 'tea', 29000, 1)",
      );
      yield* executeSql(
        "INSERT INTO products (id, category, price_cents, active) VALUES ('p4', 'coffee', 15000, 0)",
      );

      const byPk = (yield* executeSql(
        "SELECT * FROM products WHERE id = 'p2'",
      )) as SelectResult;

      const bySecondary = (yield* executeSql(
        "SELECT id, price_cents FROM products WHERE category = 'coffee' AND price_cents > 20000 ORDER BY price_cents DESC",
      )) as SelectResult;

      const byOrScan = (yield* executeSql(
        "SELECT id FROM products WHERE category = 'tea' OR id = 'p1' ORDER BY id ASC LIMIT 1 OFFSET 1",
      )) as SelectResult;

      const updated = yield* executeSql(
        "UPDATE products SET price_cents = 50000 WHERE category = 'coffee' AND price_cents > 40000",
      );

      const deleted = yield* executeSql(
        "DELETE FROM products WHERE active = 0",
      );

      const finalAll = (yield* executeSql(
        "SELECT * FROM products ORDER BY id ASC",
      )) as SelectResult;

      return { byPk, bySecondary, byOrScan, updated, deleted, finalAll };
    });

    const builderOut = await Effect.runPromise(
      Effect.provide(runBuilder, builderEnv.layer),
    );
    const sqlOut = await Effect.runPromise(
      Effect.provide(runSql, sqlEnv.layer),
    );

    expect(sqlOut).toEqual(builderOut);
    expect(builderOut.byPk.usedIndex).toBe("id");
    expect(builderOut.byPk.rows).toHaveLength(1);
    expect(builderOut.bySecondary.usedIndex).toBe("category");
    expect(builderOut.bySecondary.rows).toEqual([
      { id: "p2", price_cents: 48000n },
      { id: "p1", price_cents: 35000n },
    ]);
    expect(builderOut.byOrScan.usedIndex).toBe("category|id");
    expect(builderOut.byOrScan.rows).toEqual([{ id: "p3" }]);
    expect(builderOut.updated.affectedCount).toBe(1);
    expect(builderOut.deleted.affectedCount).toBe(1);
    expect(builderOut.finalAll.rows.map((row) => row.id)).toEqual([
      "p1",
      "p2",
      "p3",
    ]);
  });

  it("enforces strict typing, handles escaped quotes, and supports SQL inside transactions", async () => {
    const env = buildLayer();

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;

        yield* engine.transaction((tx) =>
          Effect.gen(function* () {
            yield* executeSqlInTx(
              tx,
              "CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT NOT NULL, amount_cents INTEGER NOT NULL, pinned BOOLEAN NOT NULL)",
            );
            yield* executeSqlInTx(
              tx,
              "INSERT INTO notes (id, label, amount_cents, pinned) VALUES (1, 'O''Brien''s Coffee', 25000, 1)",
            );
          }),
        );

        const floatIntoIntegerExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO notes (id, label, amount_cents, pinned) VALUES (2, 'Bad', 19.99, 1)",
          ),
        );
        expect(Exit.isFailure(floatIntoIntegerExit)).toBe(true);

        const badBoolExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO notes (id, label, amount_cents, pinned) VALUES (3, 'BadBool', 100, 2)",
          ),
        );
        expect(Exit.isFailure(badBoolExit)).toBe(true);

        const badLexExit = yield* Effect.exit(
          executeSql("SELECT * FROM notes WHERE label = 'unterminated"),
        );
        expect(Exit.isFailure(badLexExit)).toBe(true);

        const unknownColExit = yield* Effect.exit(
          executeStatement(
            selectFrom("notes").where(eq("nonexistent", "x")).toAst(),
          ),
        );
        expect(Exit.isFailure(unknownColExit)).toBe(true);

        const selected = (yield* executeSql(
          "SELECT label, amount_cents, pinned FROM notes WHERE id = 1",
        )) as SelectResult;
        expect(selected.rows).toEqual([
          { label: "O'Brien's Coffee", amount_cents: 25000n, pinned: 1 },
        ]);
      }).pipe(Effect.provide(env.layer)),
    );

    const restartedStorage = makeInMemoryStorage(
      env.storage.getDurableBytes(),
    );
    const recovered = (await Effect.runPromise(
      executeSql("SELECT * FROM notes WHERE id = 1").pipe(
        Effect.provide(Layer.provide(EngineLive, restartedStorage.layer)),
      ),
    )) as SelectResult;
    expect(recovered.rows).toHaveLength(1);
    expect(recovered.rows[0]?.label).toBe("O'Brien's Coffee");
  });
});
