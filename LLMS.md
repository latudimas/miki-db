# @latudimas/miki-db — LLM & Coding Agent Guide

Concise reference for AI coding agents consuming `@latudimas/miki-db` in an application (e.g., browser local-first apps, POS, offline sync clients, or Node/Vitest tests).

## 1. Critical Rules & Pitfalls (Read First)

- **Effect v4 required:** Built on `effect` v4 (`4.2.1`). Services use `Context.Service`, layers use `Layer.provide` / `Layer.succeed`, and methods return `Effect.Effect<A, E, R>`. Do not use Effect v3 APIs.
- **`INTEGER` is `bigint` (never `number`):** All `INTEGER` column values, primary keys, `?` params for integer columns, and `SUM`/`COUNT` outputs use `bigint` (e.g., `45000n`). Use `integerFromSafeNumber(n)` only when converting validated JS safe integers.
- **`BOOLEAN` is `0 | 1` (never `true` / `false`):** Matches SQLite/D1. Use `booleanToSql(bool)` and `sqlToBoolean(val)` if converting to JS booleans.
- **`BLOB` is `Uint8Array`. `TEXT` is `string`. `REAL` is `number`.**
- **Browser persistence requires a Dedicated Web Worker:** OPFS `createSyncAccessHandle()` is unavailable on the main thread. Always run `@latudimas/miki-db/worker` in a Worker and talk to it via `makeWorkerClient(worker)`.
- **Node / unit tests use `makeInMemoryStorage()`:** Never call OPFS APIs in Node tests. Provide `Layer.provide(EngineLive, storage.layer)`.
- **No `JOIN`, no `ALTER TABLE`, no `UPSERT`, no multi-row `INSERT VALUES (...), (...)`:** Issue one `INSERT` per row (wrap multiple mutations in a transaction when using `Engine` directly).
- **Primary keys:** Single-column `PRIMARY KEY` (`INTEGER` or `TEXT`) is required on every table.
- **Keep `effect` deduplicated:** In consuming apps that also import `effect`, match the installed `effect` major/minor version so `Context.Service` tags remain identical.

## 2. Package Entry Points

- `@latudimas/miki-db` — Main ESM export (client, engine, SQL parser/executor, fluent query builder, outbox, schema, codec, in-memory & OPFS adapters).
- `@latudimas/miki-db/worker` — Side-effecting Web Worker entry point that attaches the Miki DB OPFS + `navigator.locks` RPC handler to `globalThis`.

## 3. Browser Setup (OPFS + Web Worker + Multi-Tab Locks)

Create a 1-line worker file in your app (e.g. `src/db/miki.worker.ts`):

```ts
import "@latudimas/miki-db/worker";
```

Connect from the main thread:

```ts
import { Effect } from "effect";
import { makeWorkerClient, type SelectResult } from "@latudimas/miki-db";

const worker = new Worker(new URL("./miki.worker.ts", import.meta.url), {
  type: "module",
});

export const db = makeWorkerClient(worker);

await Effect.runPromise(
  Effect.gen(function* () {
    const opened = yield* db.open({
      fileName: "app.wal",
      directoryPath: ["my-app"],
      lockName: "my-app:main",
      trackedTables: ["orders"],
      autoCompaction: {
        walSizeThresholdBytes: 512 * 1024,
        transactionsThreshold: 200,
      },
    });
    console.log("Recovered txs:", opened.recoveryReport.committedTransactions);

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

    const res = (yield* db.executeSql(
      "SELECT id, sku, price_cents FROM products WHERE price_cents >= ? ORDER BY price_cents DESC LIMIT 20",
      [20000n],
    )) as SelectResult;

    return res.rows;
  }),
);
```

### `WorkerDatabaseClient` Complete Method Surface

| Method | Signature / Purpose |
| --- | --- |
| `open(options)` | Acquires exclusive `navigator.locks` lease, opens OPFS WAL + A/B checkpoints, replays WAL |
| `close()` | Closes OPFS sync handles and releases Web Lock |
| `terminate()` | Terminates Worker and rejects pending RPC calls |
| `executeSql(sql, params?)` | Executes parameterized SQL string; returns `QueryResult` |
| `executeStatement(ast, params?)` | Executes AST statement (e.g. `builder.toAst()`) |
| `explainSql(sql, params?)` | Returns `{ plan: { scanType, usedIndex, rangeBounds, ... } }` |
| `listTables()` | Returns `ReadonlyArray<TableSchema>` |
| `stats()` | Returns `EngineStats` (`walBytes`, `tableCount`, per-table row/index stats) |
| `storageSize()` | Current WAL byte size |
| `checkpoint()` | Runs crash-safe A/B ping-pong checkpoint + WAL truncation (`CheckpointReport`) |
| `trackTable(name)` / `untrackTable(name)` | Enables/disables automatic `_outbox` capture for a table |
| `outboxInsert(table, row, capture?)` | Inserts row + atomically writes `_outbox` record |
| `outboxUpdate(table, row, capture?)` | Updates row + atomically writes `_outbox` record |
| `outboxSoftDelete(table, pk, capture?)` | Deletes live row + writes `_tombstones` + `_outbox` (`tombstone: 1`) |
| `listPendingOutbox()` | Lists unacknowledged `_outbox` records (`acked === 0`) ordered by `seq` |
| `listAllOutbox()` | Lists all `_outbox` records |
| `acknowledgeOutbox(seq)` | Marks `_outbox` record `seq: bigint` as `acked: 1` |
| `getTombstone(table, pk)` / `listTombstones(table?)` | Reads `_tombstones` records |
| `onChange(listener)` | Subscribes to committed `TableChangeEvent`; returns `() => void` unsubscribe |
| `changes` | Effect `Stream.Stream<TableChangeEvent>` |

Note: Safari/WebKit requires a non-private (persistent) browsing context for OPFS `navigator.storage.getDirectory()`.

## 4. Direct Effect Engine (Node, Vitest, or In-Worker Usage)

```ts
import { Effect, Layer } from "effect";
import {
  Engine,
  EngineLive,
  Outbox,
  makeInMemoryStorage,
  makeOutboxLayer,
  executeSql,
  selectFrom,
  and,
  eq,
  gte,
  type SelectResult,
} from "@latudimas/miki-db";

const storage = makeInMemoryStorage();
const engineLayer = Layer.provide(EngineLive, storage.layer);
const outboxLayer = Layer.provide(
  makeOutboxLayer({ trackedTables: ["orders"] }),
  engineLayer,
);
const appLayer = Layer.merge(engineLayer, outboxLayer);

await Effect.runPromise(
  Effect.gen(function* () {
    const engine = yield* Engine;
    const outbox = yield* Outbox;

    yield* executeSql(
      "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT NOT NULL INDEX, total_cents INTEGER NOT NULL INDEX)",
    );

    yield* outbox.insert("orders", {
      id: 1n,
      status: "paid",
      total_cents: 55000n,
    });

    const rows = yield* selectFrom("orders")
      .columns("id", "total_cents")
      .where(and(eq("status", "paid"), gte("total_cents", 50000n)))
      .orderBy("total_cents", "DESC")
      .limit(10)
      .execute();

    yield* engine.transaction((tx) =>
      Effect.gen(function* () {
        yield* tx.update("orders", {
          id: 1n,
          status: "refunded",
          total_cents: 55000n,
        });
      }),
    );

    return rows.rows;
  }).pipe(Effect.provide(appLayer)),
);
```

## 5. Transactional Outbox & Sync Loop Pattern

Miki DB owns durable local mutation capture (`_outbox`, `_tombstones`). Your app owns network transport (e.g., Cloudflare D1, REST, GraphQL):

1. Open DB with `trackedTables: ["products", "orders"]` (or call `db.trackTable("orders")`).
2. Perform syncable writes via `db.outboxInsert`, `db.outboxUpdate`, and `db.outboxSoftDelete` (not raw `executeSql` INSERT/UPDATE/DELETE, which bypasses outbox capture).
3. In your sync loop:
   - Read `const pending = yield* db.listPendingOutbox()`.
   - Each `OutboxRecord` has `{ seq, recordId, txId, tableName, rowKey, op, payload, tombstone, acked }`. Use `recordId` as an idempotency key on the server.
   - After the server confirms receipt, call `yield* db.acknowledgeOutbox(record.seq)`.
4. For live UI updates, subscribe via `db.onChange((ev) => { if (ev.tables.includes("orders")) refetch(); })` or `watchSql(sql, params)` when using `Engine` directly.

## 6. Supported SQL Subset

**Supported:**
- **DDL:** `CREATE TABLE [IF NOT EXISTS] name (col TYPE [PRIMARY KEY] [NOT NULL | NULL] [INDEX], ...)`, `DROP TABLE [IF EXISTS] name`, `CREATE [UNIQUE] INDEX idx ON table (col1, col2)`, `DROP INDEX idx [ON table]`
- **DML:** `INSERT INTO t (c1, c2) VALUES (?, ?)`, `UPDATE t SET c1 = ? WHERE ...`, `DELETE FROM t WHERE ...`
- **Queries:** `SELECT * | col [AS alias] | COUNT(*|col) | SUM(col) | MIN(col) | MAX(col) | AVG(col)` with `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY col [ASC|DESC], ...`, `LIMIT n`, `OFFSET n`, `EXPLAIN SELECT ...`
- **Predicates:** `=`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `[NOT] BETWEEN`, `[NOT] IN (...)`, `[NOT] LIKE`, `IS [NOT] NULL`
- **Parameters:** Positional `?` placeholders passed as `params: ReadonlyArray<SqlValue>`

**Not Yet Supported (Do Not Generate):**
- `JOIN` (`INNER JOIN`, `LEFT JOIN`, etc.), subqueries, CTEs (`WITH`)
- `ALTER TABLE`, `INSERT ... ON CONFLICT` (`UPSERT`), multi-row `INSERT ... VALUES (...), (...)`
- Arithmetic expressions in SQL (`price * qty`), `CASE WHEN`, `DISTINCT`, `COALESCE`
- Named parameters (`:name`, `$1`) — use positional `?` only

## 7. Query Builder Helpers

Import from `@latudimas/miki-db`:
- **Statements:** `createTable`, `dropTable`, `createIndex`, `dropIndex`, `insertInto`, `updateTable`, `deleteFrom`, `selectFrom`, `explainSelect`
- **Predicates:** `eq`, `neq`, `lt`, `lte`, `gt`, `gte`, `and`, `or`, `between`, `notBetween`, `inList`, `notInList`, `like`, `notLike`, `isNull`, `isNotNull`
- **Projections / Aggregates / Having:** `colItem`, `count`, `sum`, `min`, `max`, `avg`, `havingAgg`, `havingCol`, `havingAnd`, `havingOr`
- **Literals / Params:** `param`, `lit`, `intLit`, `textLit`, `realLit`, `blobLit`, `boolLit`, `nullLit`

Calling `.toAst()` on any builder produces a `QueryStatement` that can be sent to `db.executeStatement(ast, params)` over the Worker boundary.

## 8. Typed Errors

All failures use `Data.TaggedError` (handle with `Effect.catchTag`):
- **Worker RPC:** `WorkerClientError` (`errorTag`, `message`) — wraps underlying engine/query/schema/storage tag names across the Worker boundary
- **Schema:** `SchemaError`
- **Engine:** `TableAlreadyExistsError`, `TableNotFoundError`, `DuplicatePrimaryKeyError`, `RowNotFoundError`, `IndexNotFoundError`, `IndexAlreadyExistsError`, `UniqueConstraintError`, `TransactionRolledBackError`
- **Query:** `SqlLexError`, `SqlParseError`, `QueryExecutionError`
- **Outbox:** `OutboxRecordNotFoundError`
- **Storage / Locks:** `StorageError`, `LockError`
