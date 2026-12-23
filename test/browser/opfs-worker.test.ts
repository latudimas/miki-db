import { Effect } from "effect";
import { describe, expect, it } from "vitest";
import { encodeFrame } from "../../src/codec/frame";
import { encodeWalRecordFrame } from "../../src/codec/payload";
import type { SelectResult } from "../../src/query/executor";
import {
  makeWorkerClient,
  type WorkerDatabaseClient,
} from "../../src/storage/worker-client";

const spawnDbWorker = (): WorkerDatabaseClient => {
  const worker = new Worker(
    new URL("../../src/storage/worker-entry.ts", import.meta.url),
    { type: "module" },
  );
  return makeWorkerClient(worker);
};

const appendCorruptBytesViaOpfsWorker = (
  fileName: string,
  bytes: Uint8Array,
): Promise<{ readonly startSize: number; readonly endSize: number }> =>
  new Promise((resolve, reject) => {
    const worker = new Worker(
      new URL("./corrupt-tail-worker.ts", import.meta.url),
      { type: "module" },
    );
    worker.addEventListener("message", (event) => {
      const data = event.data as
        | { readonly ok: true; readonly startSize: number; readonly endSize: number }
        | { readonly ok: false; readonly message: string };
      worker.terminate();
      if (data.ok) {
        resolve({ startSize: data.startSize, endSize: data.endSize });
      } else {
        reject(new Error(data.message));
      }
    });
    worker.addEventListener("error", (event) => {
      worker.terminate();
      reject(new Error(event.message || "Corrupt tail helper worker failed"));
    });
    worker.postMessage({ fileName, bytes });
  });

const uniqueWalName = (prefix: string): string =>
  `${prefix}-${crypto.randomUUID()}.wal`;

describe("OPFS Web Worker and navigator.locks browser integration", () => {
  it("persists WAL data in real OPFS across worker restarts", async () => {
    const fileName = uniqueWalName("persist");

    const firstWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          const opened = yield* firstWorker.open({ fileName });
          expect(opened.recoveryReport.committedTransactions).toBe(0);

          yield* firstWorker.executeSql(
            "CREATE TABLE products (id TEXT PRIMARY KEY, sku TEXT NOT NULL INDEX, price_cents INTEGER NOT NULL, active BOOLEAN NOT NULL)",
          );
          yield* firstWorker.executeSql(
            "INSERT INTO products (id, sku, price_cents, active) VALUES ('p1', 'LATTE', 45000, 1)",
          );
          yield* firstWorker.executeSql(
            "INSERT INTO products (id, sku, price_cents, active) VALUES ('p2', 'MOCHA', 52000, 1)",
          );
          yield* firstWorker.executeSql(
            "UPDATE products SET price_cents = 47000 WHERE id = 'p1'",
          );
          yield* firstWorker.close();
        }),
      );
    } finally {
      firstWorker.terminate();
    }

    const secondWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          const opened = yield* secondWorker.open({ fileName });
          expect(opened.recoveryReport.committedTransactions).toBeGreaterThanOrEqual(4);
          expect(opened.recoveryReport.truncatedBytes).toBe(0);

          const selected = (yield* secondWorker.executeSql(
            "SELECT id, sku, price_cents, active FROM products WHERE sku = 'LATTE'",
          )) as SelectResult;
          expect(selected.usedIndex).toBe("sku");
          expect(selected.rows).toEqual([
            { id: "p1", sku: "LATTE", price_cents: 47000n, active: 1 },
          ]);

          const allRows = (yield* secondWorker.executeSql(
            "SELECT id FROM products ORDER BY id ASC",
          )) as SelectResult;
          expect(allRows.rows).toEqual([{ id: "p1" }, { id: "p2" }]);

          yield* secondWorker.close();
        }),
      );
    } finally {
      secondWorker.terminate();
    }
  });

  it("truncates partial WAL tail in real OPFS after simulated power loss and resumes writing", async () => {
    const fileName = uniqueWalName("crash");
    let validSizeBeforeCrash = 0;

    const firstWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          yield* firstWorker.open({ fileName });
          yield* firstWorker.executeSql(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER NOT NULL, paid BOOLEAN NOT NULL)",
          );
          yield* firstWorker.executeSql(
            "INSERT INTO orders (id, total_cents, paid) VALUES (1, 95000, 1)",
          );
          validSizeBeforeCrash = yield* firstWorker.storageSize();
          yield* firstWorker.close();
        }),
      );
    } finally {
      firstWorker.terminate();
    }

    const partialFrame = encodeFrame(
      encodeWalRecordFrame({
        kind: "INSERT",
        txId: 999n,
        tableName: "orders",
        row: { id: 2n, total_cents: 12345n, paid: 0 },
      }),
    ).subarray(0, 18);

    const corruptInfo = await appendCorruptBytesViaOpfsWorker(
      fileName,
      partialFrame,
    );
    expect(corruptInfo.startSize).toBe(validSizeBeforeCrash);
    expect(corruptInfo.endSize).toBe(
      validSizeBeforeCrash + partialFrame.byteLength,
    );

    const recoveredWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          const opened = yield* recoveredWorker.open({ fileName });
          expect(opened.recoveryReport.truncatedBytes).toBe(
            partialFrame.byteLength,
          );
          expect(opened.storageSize).toBe(validSizeBeforeCrash);

          const rowsBefore = (yield* recoveredWorker.executeSql(
            "SELECT * FROM orders ORDER BY id ASC",
          )) as SelectResult;
          expect(rowsBefore.rows).toEqual([
            { id: 1n, total_cents: 95000n, paid: 1 },
          ]);

          yield* recoveredWorker.executeSql(
            "INSERT INTO orders (id, total_cents, paid) VALUES (2, 35000, 1)",
          );
          const rowsAfter = (yield* recoveredWorker.executeSql(
            "SELECT * FROM orders ORDER BY id ASC",
          )) as SelectResult;
          expect(rowsAfter.rows).toEqual([
            { id: 1n, total_cents: 95000n, paid: 1 },
            { id: 2n, total_cents: 35000n, paid: 1 },
          ]);

          yield* recoveredWorker.close();
        }),
      );
    } finally {
      recoveredWorker.terminate();
    }
  });

  it("coordinates concurrent multi-worker access to the same OPFS file using navigator.locks", async () => {
    const fileName = uniqueWalName("multitab");
    const lockName = `miki-db:${fileName}`;

    const workerA = spawnDbWorker();
    const workerB = spawnDbWorker();

    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          yield* workerA.open({ fileName, lockName });
          yield* workerA.executeSql(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount_cents INTEGER NOT NULL)",
          );
          yield* workerA.executeSql(
            "INSERT INTO ledger (id, amount_cents) VALUES (1, 10000)",
          );
        }),
      );

      let workerBOpened = false;
      const workerBOpenPromise = Effect.runPromise(
        workerB.open({ fileName, lockName }).pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              workerBOpened = true;
            }),
          ),
        ),
      );

      await new Promise((resolve) => setTimeout(resolve, 60));
      expect(workerBOpened).toBe(false);

      await Effect.runPromise(
        Effect.gen(function* () {
          yield* workerA.executeSql(
            "INSERT INTO ledger (id, amount_cents) VALUES (2, 20000)",
          );
          yield* workerA.close();
        }),
      );

      const workerBOpenResult = await workerBOpenPromise;
      expect(workerBOpened).toBe(true);
      expect(
        workerBOpenResult.recoveryReport.committedTransactions,
      ).toBeGreaterThanOrEqual(3);

      await Effect.runPromise(
        Effect.gen(function* () {
          yield* workerB.executeSql(
            "INSERT INTO ledger (id, amount_cents) VALUES (3, 30000)",
          );
          const allRows = (yield* workerB.executeSql(
            "SELECT * FROM ledger ORDER BY id ASC",
          )) as SelectResult;
          expect(allRows.rows).toEqual([
            { id: 1n, amount_cents: 10000n },
            { id: 2n, amount_cents: 20000n },
            { id: 3n, amount_cents: 30000n },
          ]);
          yield* workerB.close();
        }),
      );
    } finally {
      workerA.terminate();
      workerB.terminate();
    }
  });

  it("checkpoints WAL in real OPFS and survives corrupted inactive checkpoint slot", async () => {
    const fileName = uniqueWalName("ckpt");

    const firstWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          yield* firstWorker.open({ fileName });
          yield* firstWorker.executeSql(
            "CREATE TABLE counters (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)",
          );
          yield* firstWorker.executeSql(
            "INSERT INTO counters (id, total) VALUES (1, 0)",
          );
          for (let i = 1; i <= 15; i += 1) {
            yield* firstWorker.executeSql(
              `UPDATE counters SET total = ${i} WHERE id = 1`,
            );
          }

          const report = yield* firstWorker.checkpoint();
          expect(report.slot).toBe("A");
          expect(report.walBytesBefore).toBeGreaterThan(report.snapshotBytes);
          expect(report.walBytesAfter).toBe(0);
          expect(yield* firstWorker.storageSize()).toBe(0);

          yield* firstWorker.executeSql(
            "INSERT INTO counters (id, total) VALUES (2, 99)",
          );
          yield* firstWorker.close();
        }),
      );
    } finally {
      firstWorker.terminate();
    }

    await appendCorruptBytesViaOpfsWorker(
      `${fileName}.ckpt-b`,
      new Uint8Array([0x4d, 0x4b, 0x00, 0x01, 0x00, 0x00, 0x00, 0xff, 0xde]),
    );

    const recoveredWorker = spawnDbWorker();
    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          const opened = yield* recoveredWorker.open({ fileName });
          expect(opened.recoveryReport.recoveredFromSlot).toBe("A");
          expect(opened.recoveryReport.committedTransactions).toBe(1);

          const rows = (yield* recoveredWorker.executeSql(
            "SELECT * FROM counters ORDER BY id ASC",
          )) as SelectResult;
          expect(rows.rows).toEqual([
            { id: 1n, total: 15n },
            { id: 2n, total: 99n },
          ]);

          const secondReport = yield* recoveredWorker.checkpoint();
          expect(secondReport.slot).toBe("B");
          expect(secondReport.walBytesAfter).toBe(0);
          yield* recoveredWorker.close();
        }),
      );
    } finally {
      recoveredWorker.terminate();
    }
  });

  it("supports Worker Outbox capture, tombstones, EXPLAIN, stats, and reactive change events in OPFS", async () => {
    const fileName = uniqueWalName("phase10");
    const worker = spawnDbWorker();
    const receivedTables: Array<ReadonlyArray<string>> = [];
    const unsubscribe = worker.onChange((event) => {
      receivedTables.push(event.tables);
    });

    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          yield* worker.open({ fileName, trackedTables: ["orders"] });
          yield* worker.executeSql(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, sku TEXT NOT NULL INDEX, total_cents INTEGER NOT NULL)",
          );

          yield* worker.outboxInsert("orders", {
            id: 1n,
            sku: "LATTE",
            total_cents: 45000n,
          });
          yield* worker.outboxUpdate("orders", {
            id: 1n,
            sku: "LATTE",
            total_cents: 48000n,
          });
          yield* worker.outboxSoftDelete("orders", 1n);

          const pending = yield* worker.listPendingOutbox();
          expect(pending.map((r) => r.op)).toEqual([
            "INSERT",
            "UPDATE",
            "DELETE",
          ]);
          expect(pending[2]?.tombstone).toBe(1);

          const tombstone = yield* worker.getTombstone("orders", 1n);
          expect(tombstone?.deleted).toBe(1);
          expect(tombstone?.version).toBe(1n);

          yield* worker.acknowledgeOutbox(1n);
          expect((yield* worker.listPendingOutbox()).map((r) => r.seq)).toEqual([
            2n,
            3n,
          ]);
          expect((yield* worker.listAllOutbox())).toHaveLength(3);

          const explained = yield* worker.explainSql(
            "SELECT * FROM orders WHERE sku = ?",
            ["LATTE"],
          );
          expect(explained.plan.scanType).toBe("INDEX_SCAN");
          expect(explained.plan.usedIndex).toBe("sku");

          const stats = yield* worker.stats();
          expect(stats.walBytes).toBeGreaterThan(0);
          expect(stats.tableCount).toBeGreaterThanOrEqual(3);

          yield* Effect.sleep("30 millis");
          expect(receivedTables.some((tables) => tables.includes("orders"))).toBe(
            true,
          );
          expect(
            receivedTables.some((tables) => tables.includes("_outbox")),
          ).toBe(true);

          yield* worker.close();
        }),
      );
    } finally {
      unsubscribe();
      worker.terminate();
    }
  });
});
