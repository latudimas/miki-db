import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { BTreeTableStore } from "../../src/engine/btree-table-store";
import { TableStore } from "../../src/engine/table-store";
import type { RowRecord, TableSchema } from "../../src/schema/types";

const ROW_COUNT = 10_000;
const BULK_INSERT_COUNT = 1_000;
const CATEGORIES = ["coffee", "tea", "pastry", "juice", "merch"] as const;

const benchSchema: TableSchema = {
  name: "products",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "sku", type: "TEXT", nullable: false },
    { name: "category", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "active", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["sku", "category", "price_cents"],
};

const createSeededRng = (seed: number): (() => number) => {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  };
};

const generateRows = (count: number, seed: number): ReadonlyArray<RowRecord> => {
  const rng = createSeededRng(seed);
  const rows: Array<RowRecord> = [];
  for (let i = 1; i <= count; i += 1) {
    rows.push({
      id: BigInt(i),
      sku: `SKU-${String(i).padStart(5, "0")}`,
      category: CATEGORIES[Math.floor(rng() * CATEGORIES.length)]!,
      price_cents: BigInt(10_000 + Math.floor(rng() * 90_000)),
      active: rng() < 0.85 ? 1 : 0,
    });
  }
  return rows;
};

interface TimingMetrics {
  readonly iterations: number;
  readonly totalMs: number;
  readonly avgUs: number;
  readonly opsPerSec: number;
}

const measure = (
  fn: () => unknown,
  warmupCount: number,
  minDurationMs: number,
): TimingMetrics => {
  for (let i = 0; i < warmupCount; i += 1) {
    fn();
  }
  let iterations = 0;
  const start = performance.now();
  let elapsed = 0;
  while (elapsed < minDurationMs || iterations < 5) {
    fn();
    iterations += 1;
    elapsed = performance.now() - start;
  }
  const avgUs = (elapsed * 1000) / iterations;
  const opsPerSec = (iterations / elapsed) * 1000;
  return { iterations, totalMs: elapsed, avgUs, opsPerSec };
};

interface ComparisonRow {
  readonly workload: string;
  readonly hashAvgUs: number;
  readonly btreeAvgUs: number;
  readonly speedup: number;
}

const formatTable = (rows: ReadonlyArray<ComparisonRow>): string => {
  const lines = [
    "",
    `HashMap TableStore (deprecated) vs B+Tree BTreeTableStore (${ROW_COUNT.toLocaleString()} rows)`,
    "---------------------------------------------------------------------------------------------",
    `${"Workload".padEnd(46)} | ${"HashMap (µs)".padStart(12)} | ${"B+Tree (µs)".padStart(11)} | ${"Speedup".padStart(12)}`,
    "---------------------------------------------------------------------------------------------",
  ];
  for (const row of rows) {
    const ratio =
      row.speedup >= 1
        ? `${row.speedup.toFixed(2)}x faster`
        : `${(1 / row.speedup).toFixed(2)}x slower`;
    lines.push(
      `${row.workload.padEnd(46)} | ${row.hashAvgUs.toFixed(1).padStart(12)} | ${row.btreeAvgUs.toFixed(1).padStart(11)} | ${ratio.padStart(12)}`,
    );
  }
  lines.push(
    "---------------------------------------------------------------------------------------------",
    "",
  );
  return lines.join("\n");
};

describe("Performance comparison: HashMap TableStore vs B+Tree BTreeTableStore", () => {
  it("benchmarks inserts, point lookups, range scans, sorted pagination, and composite queries", () => {
    const dataset = generateRows(ROW_COUNT, 2026);
    const bulkRows = generateRows(BULK_INSERT_COUNT, 9999);

    const hashStore = new TableStore(benchSchema);
    const btreeStore = new BTreeTableStore(benchSchema);

    for (const row of dataset) {
      Effect.runSync(hashStore.insert(row));
      Effect.runSync(btreeStore.insert(row));
    }

    Effect.runSync(
      btreeStore.createIndex({
        name: "idx_cat_price",
        columns: ["category", "price_cents"],
        unique: false,
      }),
    );

    const hashRangeFn = () => {
      const all = hashStore.scanAll();
      const out: Array<RowRecord> = [];
      for (const row of all) {
        const price = row.price_cents as bigint;
        if (price >= 45_000n && price <= 46_000n) {
          out.push(row);
        }
      }
      return out;
    };

    const btreeRangeFn = () =>
      Effect.runSync(
        btreeStore.scanIndexRange("price_cents", {
          lower: { value: 45_000n, inclusive: true },
          upper: { value: 46_000n, inclusive: true },
        }),
      );

    expect(btreeRangeFn().length).toBe(hashRangeFn().length);

    const hashTop20Fn = () =>
      [...hashStore.scanAll()]
        .sort((a, b) => {
          const pa = a.price_cents as bigint;
          const pb = b.price_cents as bigint;
          if (pb !== pa) {
            return pb < pa ? -1 : 1;
          }
          const ida = a.id as bigint;
          const idb = b.id as bigint;
          return idb < ida ? -1 : idb > ida ? 1 : 0;
        })
        .slice(0, 20);

    const btreeTop20Fn = () =>
      Effect.runSync(
        btreeStore.scanIndexRange("price_cents", {
          reverse: true,
          limit: 20,
        }),
      );

    expect(btreeTop20Fn().map((r) => r.id)).toEqual(
      hashTop20Fn().map((r) => r.id),
    );

    const hashCompositeTop20Fn = () =>
      Effect.runSync(hashStore.findByIndex("category", "coffee"))
        .filter((row) => (row.price_cents as bigint) >= 40_000n)
        .sort((a, b) => {
          const pa = a.price_cents as bigint;
          const pb = b.price_cents as bigint;
          if (pb !== pa) {
            return pb < pa ? -1 : 1;
          }
          const ida = a.id as bigint;
          const idb = b.id as bigint;
          return idb < ida ? -1 : idb > ida ? 1 : 0;
        })
        .slice(0, 20);

    const btreeCompositeTop20Fn = () =>
      Effect.runSync(
        btreeStore.scanIndexRange("idx_cat_price", {
          prefixValues: ["coffee"],
          lower: { value: 40_000n, inclusive: true },
          reverse: true,
          limit: 20,
        }),
      );

    expect(btreeCompositeTop20Fn().map((r) => r.id)).toEqual(
      hashCompositeTop20Fn().map((r) => r.id),
    );

    let toggleHash = 0;
    let toggleBtree = 0;

    const results: Array<ComparisonRow> = [];

    const runPair = (
      workload: string,
      hashFn: () => unknown,
      btreeFn: () => unknown,
      warmup: number,
      durationMs: number,
    ): void => {
      const h = measure(hashFn, warmup, durationMs);
      const b = measure(btreeFn, warmup, durationMs);
      results.push({
        workload,
        hashAvgUs: h.avgUs,
        btreeAvgUs: b.avgUs,
        speedup: h.avgUs / b.avgUs,
      });
    };

    runPair(
      "Bulk INSERT (1,000 rows, 3 indexes)",
      () => {
        const s = new TableStore(benchSchema);
        for (const row of bulkRows) {
          Effect.runSync(s.insert(row));
        }
      },
      () => {
        const s = new BTreeTableStore(benchSchema);
        for (const row of bulkRows) {
          Effect.runSync(s.insert(row));
        }
      },
      2,
      200,
    );

    runPair(
      "Exact PK lookup (getByPrimaryKey)",
      () => Effect.runSync(hashStore.getByPrimaryKey(5000n)),
      () => Effect.runSync(btreeStore.getByPrimaryKey(5000n)),
      50,
      150,
    );

    runPair(
      "Exact Secondary lookup (findByIndex sku)",
      () => Effect.runSync(hashStore.findByIndex("sku", "SKU-05000")),
      () => Effect.runSync(btreeStore.findByIndex("sku", "SKU-05000")),
      50,
      150,
    );

    runPair(
      "Range scan (price BETWEEN 45000 AND 46000)",
      hashRangeFn,
      btreeRangeFn,
      5,
      250,
    );

    runPair(
      "Sorted Top-20 (ORDER BY price DESC LIMIT 20)",
      hashTop20Fn,
      btreeTop20Fn,
      5,
      250,
    );

    runPair(
      "Composite (cat='coffee' & price>=40k TOP 20)",
      hashCompositeTop20Fn,
      btreeCompositeTop20Fn,
      5,
      250,
    );

    runPair(
      "Single-row UPDATE (indexed price_cents)",
      () => {
        toggleHash += 1;
        Effect.runSync(
          hashStore.update({
            id: 1n,
            sku: "SKU-00001",
            category: "coffee",
            price_cents: BigInt(20_000 + (toggleHash % 50_000)),
            active: 1,
          }),
        );
      },
      () => {
        toggleBtree += 1;
        Effect.runSync(
          btreeStore.update({
            id: 1n,
            sku: "SKU-00001",
            category: "coffee",
            price_cents: BigInt(20_000 + (toggleBtree % 50_000)),
            active: 1,
          }),
        );
      },
      50,
      150,
    );

    console.log(formatTable(results));

    const rangeRow = results.find((r) => r.workload.startsWith("Range scan"))!;
    const top20Row = results.find((r) =>
      r.workload.startsWith("Sorted Top-20"),
    )!;
    const compositeRow = results.find((r) =>
      r.workload.startsWith("Composite"),
    )!;

    expect(rangeRow.speedup).toBeGreaterThan(2);
    expect(top20Row.speedup).toBeGreaterThan(5);
    expect(compositeRow.speedup).toBeGreaterThan(5);
  });
});
