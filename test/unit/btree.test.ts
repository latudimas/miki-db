import { Effect, Exit, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { BPlusTree } from "../../src/engine/btree";
import { Engine, EngineLive } from "../../src/engine/engine";
import {
  and,
  createIndex,
  dropIndex,
  eq,
  gte,
  lt,
  selectFrom,
} from "../../src/query/builder";
import { executeSql, type SelectResult } from "../../src/query/executor";
import { parseSql } from "../../src/query/parser";
import { makeInMemoryStorage } from "../../src/storage/memory";

const createSeededRng = (seed: number): (() => number) => {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  };
};

const compareNumbers = (left: number, right: number): number => left - right;

describe("BPlusTree data structure and randomized property equivalence", () => {
  it("preserves all B+Tree invariants and matches linear oracle under randomized ops (orders 3, 4, 16)", () => {
    for (const order of [3, 4, 16]) {
      const rng = createSeededRng(1000 + order);
      const tree = new BPlusTree<number, number>(compareNumbers, order);
      const oracle = new Map<number, number>();

      for (let step = 0; step < 500; step += 1) {
        const key = Math.floor(rng() * 120);
        const op = rng();

        if (op < 0.6) {
          const val = step;
          const inserted = tree.insert(key, val);
          expect(inserted).toBe(!oracle.has(key));
          oracle.set(key, val);
        } else if (op < 0.9) {
          const deleted = tree.delete(key);
          expect(deleted).toBe(oracle.delete(key));
        } else {
          expect(tree.get(key)).toBe(oracle.get(key));
        }

        expect(tree.verifyInvariants()).toBe(true);
        expect(tree.size()).toBe(oracle.size);

        if (step % 25 === 0) {
          const lo = Math.floor(rng() * 120);
          const hi = lo + Math.floor(rng() * 60);
          const loInc = rng() < 0.5;
          const hiInc = rng() < 0.5;
          const reverse = rng() < 0.5;
          const limit = rng() < 0.5 ? Math.floor(rng() * 15) + 1 : undefined;

          const actual = Array.from(
            tree.range({
              lower: { key: lo, inclusive: loInc },
              upper: { key: hi, inclusive: hiInc },
              reverse,
              ...(limit !== undefined ? { limit } : {}),
            }),
          );

          let expected = Array.from(oracle.entries())
            .filter(([k]) => {
              const aboveLower = loInc ? k >= lo : k > lo;
              const belowUpper = hiInc ? k <= hi : k < hi;
              return aboveLower && belowUpper;
            })
            .sort((a, b) => (reverse ? b[0] - a[0] : a[0] - b[0]))
            .map(([k, v]) => ({ key: k, value: v }));

          if (limit !== undefined) {
            expected = expected.slice(0, limit);
          }

          expect(actual).toEqual(expected);
        }
      }

      if (order === 3) {
        expect(tree.height()).toBeGreaterThanOrEqual(3);
      }
    }
  });

  it("clones tree and doubly-linked leaf chains with full mutation isolation", () => {
    const original = new BPlusTree<number, string>(compareNumbers, 4);
    for (let i = 1; i <= 25; i += 1) {
      original.insert(i, `v-${i}`);
    }

    const cloned = original.clone();
    expect(cloned.verifyInvariants()).toBe(true);

    for (let i = 1; i <= 15; i += 1) {
      cloned.delete(i);
    }
    cloned.insert(99, "v-99");

    expect(original.size()).toBe(25);
    expect(original.get(1)).toBe("v-1");
    expect(original.get(99)).toBeUndefined();
    expect(original.verifyInvariants()).toBe(true);

    expect(cloned.size()).toBe(11);
    expect(cloned.get(1)).toBeUndefined();
    expect(cloned.get(99)).toBe("v-99");
    expect(cloned.verifyInvariants()).toBe(true);
  });
});

describe("Phase 7 B+Tree index DDL, WAL persistence, and range query planner", () => {
  it("parses and matches AST parity for CREATE [UNIQUE] INDEX and DROP INDEX", async () => {
    const createAst = createIndex("idx_cat_price")
      .on("products", "category", "price_cents")
      .toAst();
    const createSql = await Effect.runPromise(
      parseSql(
        "CREATE INDEX idx_cat_price ON products (category, price_cents)",
      ),
    );
    expect(createSql).toEqual(createAst);

    const uniqueAst = createIndex("idx_sku_unique")
      .on("products", "sku")
      .unique()
      .toAst();
    const uniqueSql = await Effect.runPromise(
      parseSql("CREATE UNIQUE INDEX idx_sku_unique ON products (sku)"),
    );
    expect(uniqueSql).toEqual(uniqueAst);

    const dropAst = dropIndex("idx_cat_price").toAst();
    const dropSql = await Effect.runPromise(
      parseSql("DROP INDEX idx_cat_price"),
    );
    expect(dropSql).toEqual(dropAst);

    const dropOnAst = dropIndex("idx_cat_price", "products").toAst();
    const dropOnSql = await Effect.runPromise(
      parseSql("DROP INDEX idx_cat_price ON products"),
    );
    expect(dropOnSql).toEqual(dropOnAst);
  });

  it("accelerates range scans, composite prefix scans, and index-ordered ORDER BY LIMIT", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE products (id INTEGER PRIMARY KEY, sku TEXT NOT NULL, category TEXT NOT NULL, price_cents INTEGER NOT NULL, discount INTEGER)",
        );

        yield* executeSql(
          "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (1, 'LATTE', 'coffee', 45000, 10)",
        );
        yield* executeSql(
          "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (2, 'MOCHA', 'coffee', 52000, NULL)",
        );
        yield* executeSql(
          "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (3, 'ESPRESSO', 'coffee', 30000, 5)",
        );
        yield* executeSql(
          "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (4, 'MATCHA', 'tea', 48000, 15)",
        );
        yield* executeSql(
          "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (5, 'HOJICHA', 'tea', 42000, NULL)",
        );

        yield* executeSql(
          "CREATE INDEX idx_cat_price ON products (category, price_cents)",
        );
        yield* executeSql("CREATE INDEX idx_price ON products (price_cents)");
        yield* executeSql("CREATE INDEX idx_discount ON products (discount)");
        yield* executeSql("CREATE UNIQUE INDEX idx_sku ON products (sku)");

        const compositeRange = (yield* executeSql(
          "SELECT id, sku, price_cents FROM products WHERE category = 'coffee' AND price_cents >= 40000 ORDER BY price_cents DESC LIMIT 2",
        )) as SelectResult;
        expect(compositeRange.usedIndex).toBe("idx_cat_price");
        expect(compositeRange.rows).toEqual([
          { id: 2n, sku: "MOCHA", price_cents: 52000n },
          { id: 1n, sku: "LATTE", price_cents: 45000n },
        ]);

        const builderComposite = yield* selectFrom("products")
          .columns("id", "sku", "price_cents")
          .where(and(eq("category", "coffee"), gte("price_cents", 40000n)))
          .orderBy("price_cents", "DESC")
          .limit(2)
          .execute();
        expect(builderComposite).toEqual(compositeRange);

        const orderOnlyTop2 = (yield* executeSql(
          "SELECT id, price_cents FROM products ORDER BY price_cents DESC LIMIT 2",
        )) as SelectResult;
        expect(orderOnlyTop2.usedIndex).toBe("idx_price");
        expect(orderOnlyTop2.rows).toEqual([
          { id: 2n, price_cents: 52000n },
          { id: 4n, price_cents: 48000n },
        ]);

        const pkRange = (yield* executeSql(
          "SELECT id, sku FROM products WHERE id > 1 AND id <= 4 ORDER BY id DESC",
        )) as SelectResult;
        expect(pkRange.usedIndex).toBe("id");
        expect(pkRange.rows).toEqual([
          { id: 4n, sku: "MATCHA" },
          { id: 3n, sku: "ESPRESSO" },
          { id: 2n, sku: "MOCHA" },
        ]);

        const nullableUpper = yield* selectFrom("products")
          .columns("id", "discount")
          .where(lt("discount", 12n))
          .orderBy("discount", "ASC")
          .execute();
        expect(nullableUpper.usedIndex).toBe("idx_discount");
        expect(nullableUpper.rows).toEqual([
          { id: 3n, discount: 5n },
          { id: 1n, discount: 10n },
        ]);

        const dupUniqueExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (6, 'LATTE', 'coffee', 40000, 0)",
          ),
        );
        expect(Exit.isFailure(dupUniqueExit)).toBe(true);

        const dupExistingExit = yield* Effect.exit(
          executeSql("CREATE UNIQUE INDEX idx_bad_cat ON products (category)"),
        );
        expect(Exit.isFailure(dupExistingExit)).toBe(true);

        yield* executeSql("DROP INDEX idx_price");
        const afterDrop = (yield* executeSql(
          "SELECT id, price_cents FROM products ORDER BY price_cents DESC LIMIT 2",
        )) as SelectResult;
        expect(afterDrop.usedIndex).toBeNull();
        expect(afterDrop.rows).toEqual([
          { id: 2n, price_cents: 52000n },
          { id: 4n, price_cents: 48000n },
        ]);
      }).pipe(Effect.provide(layer)),
    );

    const restartedStorage = makeInMemoryStorage(storage.getDurableBytes());
    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        const indexes = yield* engine.listIndexes("products");
        expect(indexes.map((i) => i.name).sort()).toEqual([
          "idx_cat_price",
          "idx_discount",
          "idx_sku",
        ]);

        const dupAfterRestartExit = yield* Effect.exit(
          executeSql(
            "INSERT INTO products (id, sku, category, price_cents, discount) VALUES (9, 'MOCHA', 'coffee', 1000, NULL)",
          ),
        );
        expect(Exit.isFailure(dupAfterRestartExit)).toBe(true);

        const replayedRange = (yield* executeSql(
          "SELECT id FROM products WHERE category = 'tea' AND price_cents >= 42000 ORDER BY price_cents ASC",
        )) as SelectResult;
        expect(replayedRange.usedIndex).toBe("idx_cat_price");
        expect(replayedRange.rows).toEqual([{ id: 5n }, { id: 4n }]);
      }).pipe(Effect.provide(Layer.provide(EngineLive, restartedStorage.layer))),
    );
  });

  it("matches linear scan results across randomized composite range and ORDER BY queries", async () => {
    const rng = createSeededRng(4242);
    const categories = ["coffee", "tea", "pastry", "juice"] as const;
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);

    interface SeedRow {
      readonly id: bigint;
      readonly category: string;
      readonly price_cents: bigint;
      readonly score: bigint;
    }

    const dataset: Array<SeedRow> = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* executeSql(
          "CREATE TABLE catalog (id INTEGER PRIMARY KEY, category TEXT NOT NULL, price_cents INTEGER NOT NULL, score INTEGER NOT NULL)",
        );
        yield* executeSql(
          "CREATE INDEX idx_cat_price ON catalog (category, price_cents)",
        );
        yield* executeSql("CREATE INDEX idx_score ON catalog (score)");

        for (let i = 1; i <= 150; i += 1) {
          const row: SeedRow = {
            id: BigInt(i),
            category: categories[Math.floor(rng() * categories.length)]!,
            price_cents: BigInt(Math.floor(rng() * 80) * 1000 + 10000),
            score: BigInt(Math.floor(rng() * 50)),
          };
          dataset.push(row);
          yield* executeSql(
            `INSERT INTO catalog (id, category, price_cents, score) VALUES (${row.id}, '${row.category}', ${row.price_cents}, ${row.score})`,
          );
        }

        for (let q = 0; q < 40; q += 1) {
          const cat = categories[Math.floor(rng() * categories.length)]!;
          const minPrice = BigInt(Math.floor(rng() * 50) * 1000 + 10000);
          const maxPrice = minPrice + BigInt(Math.floor(rng() * 40) * 1000);
          const desc = rng() < 0.5;
          const limit = Math.floor(rng() * 10) + 1;
          const offset = Math.floor(rng() * 4);

          const res = (yield* executeSql(
            `SELECT id, price_cents FROM catalog WHERE category = '${cat}' AND price_cents >= ${minPrice} AND price_cents <= ${maxPrice} ORDER BY price_cents ${desc ? "DESC" : "ASC"}, id ${desc ? "DESC" : "ASC"} LIMIT ${limit} OFFSET ${offset}`,
          )) as SelectResult;

          expect(res.usedIndex).toBe("idx_cat_price");

          const expected = dataset
            .filter(
              (r) =>
                r.category === cat &&
                r.price_cents >= minPrice &&
                r.price_cents <= maxPrice,
            )
            .sort((a, b) => {
              const pDiff =
                a.price_cents < b.price_cents
                  ? -1
                  : a.price_cents > b.price_cents
                    ? 1
                    : 0;
              if (pDiff !== 0) {
                return desc ? -pDiff : pDiff;
              }
              const idDiff = a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
              return desc ? -idDiff : idDiff;
            })
            .slice(offset, offset + limit)
            .map((r) => ({ id: r.id, price_cents: r.price_cents }));

          expect(res.rows).toEqual(expected);
        }
      }).pipe(Effect.provide(layer)),
    );
  });
});
