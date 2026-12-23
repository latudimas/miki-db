import { Effect, Exit } from "effect";
import { describe, expect, it } from "vitest";
import { TableStore } from "../../src/engine/table-store";
import type { TableSchema } from "../../src/schema/types";

const itemsSchema: TableSchema = {
  name: "items",
  primaryKey: "id",
  columns: [
    { name: "id", type: "TEXT", nullable: false },
    { name: "category", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "in_stock", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["category", "in_stock"],
};

describe("TableStore and secondary hash indexes", () => {
  it("maintains primary map and secondary hash indexes across insert, update, and delete", async () => {
    const store = new TableStore(itemsSchema);

    await Effect.runPromise(
      Effect.gen(function* () {
        yield* store.insert({
          id: "item-1",
          category: "coffee",
          price_cents: 35000n,
          in_stock: 1,
        });
        yield* store.insert({
          id: "item-2",
          category: "coffee",
          price_cents: 42000n,
          in_stock: 1,
        });
        yield* store.insert({
          id: "item-3",
          category: "pastry",
          price_cents: 25000n,
          in_stock: 0,
        });

        expect(store.count()).toBe(3);

        const coffees = yield* store.findByIndex("category", "coffee");
        expect(coffees.map((row) => row.id).sort()).toEqual([
          "item-1",
          "item-2",
        ]);

        const outOfStock = yield* store.findByIndex("in_stock", 0);
        expect(outOfStock.map((row) => row.id)).toEqual(["item-3"]);

        yield* store.update({
          id: "item-2",
          category: "tea",
          price_cents: 30000n,
          in_stock: 0,
        });

        const updatedCoffees = yield* store.findByIndex("category", "coffee");
        expect(updatedCoffees.map((row) => row.id)).toEqual(["item-1"]);

        const teas = yield* store.findByIndex("category", "tea");
        expect(teas.map((row) => row.id)).toEqual(["item-2"]);

        const updatedOutOfStock = yield* store.findByIndex("in_stock", 0);
        expect(updatedOutOfStock.map((row) => row.id).sort()).toEqual([
          "item-2",
          "item-3",
        ]);

        yield* store.delete("item-2");
        expect(yield* store.getByPrimaryKey("item-2")).toBeUndefined();
        expect(yield* store.findByIndex("category", "tea")).toEqual([]);
        expect(
          (yield* store.findByIndex("in_stock", 0)).map((row) => row.id),
        ).toEqual(["item-3"]);
        expect(store.count()).toBe(2);
      }),
    );
  });

  it("rejects duplicate primary keys, missing rows, and unindexed lookups", async () => {
    const store = new TableStore(itemsSchema);
    await Effect.runPromise(
      store.insert({
        id: "dup-1",
        category: "coffee",
        price_cents: 1000n,
        in_stock: 1,
      }),
    );

    const dupExit = await Effect.runPromiseExit(
      store.insert({
        id: "dup-1",
        category: "coffee",
        price_cents: 2000n,
        in_stock: 1,
      }),
    );
    expect(Exit.isFailure(dupExit)).toBe(true);

    const missingUpdateExit = await Effect.runPromiseExit(
      store.update({
        id: "missing",
        category: "coffee",
        price_cents: 2000n,
        in_stock: 1,
      }),
    );
    expect(Exit.isFailure(missingUpdateExit)).toBe(true);

    const missingDeleteExit = await Effect.runPromiseExit(
      store.delete("missing"),
    );
    expect(Exit.isFailure(missingDeleteExit)).toBe(true);

    const unindexedExit = await Effect.runPromiseExit(
      store.findByIndex("price_cents", 1000n),
    );
    expect(Exit.isFailure(unindexedExit)).toBe(true);
  });

  it("isolates cloned table stores from mutations", async () => {
    const original = new TableStore(itemsSchema);
    await Effect.runPromise(
      original.insert({
        id: "item-1",
        category: "coffee",
        price_cents: 15000n,
        in_stock: 1,
      }),
    );

    const cloned = original.clone();
    await Effect.runPromise(
      cloned.update({
        id: "item-1",
        category: "tea",
        price_cents: 20000n,
        in_stock: 0,
      }),
    );

    const originalRow = await Effect.runPromise(
      original.getByPrimaryKey("item-1"),
    );
    expect(originalRow?.category).toBe("coffee");
    expect(originalRow?.price_cents).toBe(15000n);
    expect(
      await Effect.runPromise(original.findByIndex("category", "coffee")),
    ).toHaveLength(1);
    expect(
      await Effect.runPromise(original.findByIndex("category", "tea")),
    ).toHaveLength(0);
  });
});
