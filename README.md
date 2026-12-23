# Miki DB

A pure-TypeScript, zero-Wasm, browser-native relational database engine built with **Effect-TS**, powered by an in-memory **B+Tree** engine and backed by a CRC32-checksummed binary **WAL** + ping-pong **checkpoints** on **OPFS** (Origin Private File System).

[![CI](https://github.com/latudimas/miki-db/actions/workflows/ci.yml/badge.svg)](https://github.com/latudimas/miki-db/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

---

## Why Miki DB?

- **Zero Wasm boundary tax:** Data stays in native JS typed arrays and objects from storage to UI.
- **No `COOP`/`COEP` headers required:** Uses OPFS `createSyncAccessHandle()` inside a Dedicated Web Worker with multi-tab coordination via `navigator.locks`.
- **Formally verified core:** WAL crash recovery, transaction isolation, outbox atomicity, B+Tree invariants, and ping-pong checkpointing are modeled and model-checked in **Quint** (`specs/*.qnt`).
- **Dual API, one AST:** Write parameterized SQL strings or use the fluent Effect-TS query builder—both compile to the same AST and planner.
- **Currency & SQLite/D1 parity:** `INTEGER` columns use `bigint` (exact int64 cents, never floats), and `BOOLEAN` columns use `0 | 1`.
- **Local-first primitives built in:** Atomic `_outbox` mutation capture, `_tombstones` soft-deletes, reactive `PubSub`/`Stream` change events, `EXPLAIN`, and `stats()`.
- **Cross-browser verified:** Tested in real Chromium and WebKit (Safari) OPFS environments.

---

## Installation

```bash
pnpm add @latudimas/miki-db effect
```

*(Or install the alpha preview: `pnpm add @latudimas/miki-db@alpha effect`.)*

---

## Quickstart

### 1. Browser (OPFS + Web Worker + Multi-Tab Locks)

Create a tiny worker entry file in your app (e.g. `src/db.worker.ts`) or import `@latudimas/miki-db/worker` directly:

```ts
import "@latudimas/miki-db/worker";
```

Then connect from your main thread:

```ts
import { Effect } from "effect";
import { makeWorkerClient, type SelectResult } from "@latudimas/miki-db";

const worker = new Worker(new URL("./db.worker.ts", import.meta.url), {
  type: "module",
});

const db = makeWorkerClient(worker);

await Effect.runPromise(
  Effect.gen(function* () {
    yield* db.open({
      fileName: "app.wal",
      trackedTables: ["products"],
      autoCompaction: { walSizeThresholdBytes: 512 * 1024 },
    });

    yield* db.executeSql(`
      CREATE TABLE IF NOT EXISTS products (
        id TEXT PRIMARY KEY,
        sku TEXT NOT NULL INDEX,
        price_cents INTEGER NOT NULL INDEX,
        active BOOLEAN NOT NULL
      )
    `);

    yield* db.executeSql(
      "INSERT INTO products (id, sku, price_cents, active) VALUES (?, ?, ?, ?)",
      ["p1", "LATTE", 45000n, 1],
    );

    const result = (yield* db.executeSql(
      "SELECT id, sku, price_cents FROM products WHERE price_cents >= ? ORDER BY price_cents DESC LIMIT 10",
      [20000n],
    )) as SelectResult;

    console.log(result.rows);
    yield* db.close();
  }),
);
```

Subscribe to committed table changes from the Worker:

```ts
const unsubscribe = db.onChange((event) => {
  console.log("Committed tables:", event.tables, "tx:", event.txId);
});
```

---

### 2. In-Memory / Node / Testing (Direct Effect Engine)

```ts
import { Effect, Layer } from "effect";
import {
  Engine,
  EngineLive,
  executeSql,
  makeInMemoryStorage,
  selectFrom,
  gte,
  type SelectResult,
} from "@latudimas/miki-db";

const storage = makeInMemoryStorage();
const appLayer = Layer.provide(EngineLive, storage.layer);

await Effect.runPromise(
  Effect.gen(function* () {
    yield* executeSql(
      "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER NOT NULL INDEX)",
    );
    yield* executeSql(
      "INSERT INTO orders (id, total_cents) VALUES (?, ?)",
      [1n, 45000n],
    );
    yield* executeSql(
      "INSERT INTO orders (id, total_cents) VALUES (?, ?)",
      [2n, 82000n],
    );

    const sqlRows = (yield* executeSql(
      "SELECT id, total_cents FROM orders WHERE total_cents >= ? ORDER BY total_cents DESC",
      [50000n],
    )) as SelectResult;

    const builderRows = yield* selectFrom("orders")
      .columns("id", "total_cents")
      .where(gte("total_cents", 50000n))
      .orderBy("total_cents", "DESC")
      .execute();

    console.log(sqlRows.rows, builderRows.rows);
  }).pipe(Effect.provide(appLayer)),
);
```

---

### 3. Transactional Outbox & Tombstones

Track tables so every committed insert, update, or soft-delete atomically appends to `_outbox` (and `_tombstones` on soft-delete) inside the same transaction:

```ts
yield* db.trackTable("orders");
yield* db.outboxInsert("orders", { id: 1n, total_cents: 45000n });
yield* db.outboxSoftDelete("orders", 1n);

const pending = yield* db.listPendingOutbox();
for (const record of pending) {
  yield* db.acknowledgeOutbox(record.seq);
}
```

---

### 4. Compaction, `EXPLAIN`, and Storage Stats

```ts
const plan = yield* db.explainSql(
  "SELECT * FROM products WHERE price_cents BETWEEN ? AND ?",
  [30000n, 60000n],
);
console.log(plan.plan);

const stats = yield* db.stats();
console.log(stats.walBytes, stats.tableCount);

const report = yield* db.checkpoint();
console.log(report.slot, report.walBytesBefore, report.walBytesAfter);
```

---

## Supported SQL & Data Types

- **Data types:** `INTEGER` (`bigint`), `TEXT` (`string`), `REAL` (`number`), `BLOB` (`Uint8Array`), `BOOLEAN` (`0 | 1`)
- **DDL:** `CREATE TABLE [IF NOT EXISTS]`, `DROP TABLE [IF EXISTS]`, `CREATE [UNIQUE] INDEX`, `DROP INDEX`
- **DML:** `INSERT`, `UPDATE`, `DELETE` with `?` positional parameter bindings
- **Queries:** `SELECT`, `WHERE` (`=`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `BETWEEN`, `IN`, `LIKE`, `IS [NOT] NULL`), `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, `EXPLAIN`
- **Aggregates:** `COUNT`, `SUM` (`bigint`-safe for `INTEGER`), `MIN`, `MAX`, `AVG`
- **Planner:** B+Tree range scans, composite prefix scans, index-ordered `ORDER BY ... LIMIT`, multi-index `OR` union and `AND` intersection

---

## Benchmark Highlights (10,000 Rows)

See full methodology and numbers in [`test/bench/BENCHMARK.md`](./test/bench/BENCHMARK.md):

| Workload | Legacy HashMap Store | B+Tree Store | Speedup |
| --- | ---: | ---: | ---: |
| Range scan (`BETWEEN`) | `2,427.2 µs` | `29.5 µs` | **82.3× faster** |
| Sorted Top-20 (`ORDER BY ... LIMIT 20`) | `4,253.9 µs` | `7.4 µs` | **578.6× faster** |
| Composite Top-20 | `774.0 µs` | `8.0 µs` | **96.7× faster** |
| Indexed single-row `UPDATE` | `16.4 µs` | `5.7 µs` | **2.9× faster** |

---

## Formal Verification (Quint)

All stateful storage and concurrency invariants are verified in Quint (`specs/`):

| Spec | Core Invariant |
| --- | --- |
| [`specs/wal.qnt`](./specs/wal.qnt) | `validPrefixPreserved` — torn/corrupt WAL tails never lose committed frames |
| [`specs/tx.qnt`](./specs/tx.qnt) | `atomicVisibility` — readers never observe uncommitted partial writes |
| [`specs/outbox.qnt`](./specs/outbox.qnt) | `outboxMatchesCommitted` — committed tracked mutations match `_outbox` 1:1 |
| [`specs/btree.qnt`](./specs/btree.qnt) | `btreeInvariants` — sorted keys, balanced height, linear-scan equivalence |
| [`specs/compaction.qnt`](./specs/compaction.qnt) | `compactionPreservesCommitted` — crash-safe A/B ping-pong checkpointing |

---

## Development

Requires [Nix](https://nixos.org/) with flakes enabled (pins Node.js 26, pnpm 12, TypeScript 7, Quint 0.33):

```bash
nix develop
pnpm install
```

### Scripts

```bash
pnpm quint:check          # Typecheck all 5 Quint specs
pnpm typecheck            # TypeScript 7 strict check
pnpm build                # Build ESM bundles + .d.ts into dist/
pnpm test                 # Node unit/fuzz + Chromium OPFS browser tests
pnpm test:browser:webkit  # WebKit (Safari) OPFS browser tests
pnpm test:browser:all     # Chromium + WebKit OPFS browser tests
pnpm bench                # HashMap vs B+Tree benchmark suite
pnpm playground           # Launch interactive browser OPFS SQL playground
```

---

## Documentation

- AI / Coding Agent Guide: [`LLMS.md`](./LLMS.md) *(shipped inside the npm package at `node_modules/@latudimas/miki-db/LLMS.md`)*
- Architecture Decision Records: [`docs/adr/`](./docs/adr/)
- Implementation Roadmap: [`docs/ROADMAP.md`](./docs/ROADMAP.md)
- Benchmark Report: [`test/bench/BENCHMARK.md`](./test/bench/BENCHMARK.md)

## License

[MIT](./LICENSE) © 2026 latudimas
