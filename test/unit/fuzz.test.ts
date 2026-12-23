import { Effect, Exit, Fiber, Layer } from "effect";
import { describe, expect, it } from "vitest";
import { encodeFrame } from "../../src/codec/frame";
import { encodeWalRecordFrame } from "../../src/codec/payload";
import { Engine, EngineLive } from "../../src/engine/engine";
import { Outbox, makeOutboxLayer } from "../../src/outbox/outbox";
import { executeSql, type SelectResult } from "../../src/query/executor";
import type { RowRecord, TableSchema } from "../../src/schema/types";
import {
  makeInMemoryStorage,
  type InMemoryStorageHandle,
} from "../../src/storage/memory";

const createSeededRng = (seed: number): (() => number) => {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state / 0x100000000;
  };
};

const itemsSchema: TableSchema = {
  name: "items",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "category", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "active", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["category", "price_cents"],
};

const accountsSchema: TableSchema = {
  name: "accounts",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "balance_cents", type: "INTEGER", nullable: false },
  ],
  indexes: [],
};

describe("Phase 11 Quint-aligned crash-recovery, compaction, outbox, and concurrency fuzz tests", () => {
  it("preserves exact committed state across randomized commits, rollbacks, compactions, crashes, and B+Tree scans", async () => {
    const rng = createSeededRng(20261223);
    const categories = ["coffee", "tea", "pastry"] as const;
    const oracle = new Map<bigint, RowRecord>();

    let storage: InMemoryStorageHandle = makeInMemoryStorage();

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(itemsSchema);
        yield* engine.createIndex("items", {
          name: "idx_cat_price",
          columns: ["category", "price_cents"],
          unique: false,
        });
      }).pipe(Effect.provide(Layer.provide(EngineLive, storage.layer))),
    );

    const reopenAndAssertOracle = async (): Promise<void> => {
      storage = makeInMemoryStorage(
        storage.getDurableBytes(),
        storage.getAllCheckpointBytes(),
      );
      await Effect.runPromise(
        Effect.gen(function* () {
          const engine = yield* Engine;
          const actualRows = yield* engine.scanAll("items");
          expect(actualRows).toHaveLength(oracle.size);

          for (const row of actualRows) {
            const expected = oracle.get(row.id as bigint);
            expect(row).toEqual(expected);
          }

          const lo = 20_000n;
          const hi = 60_000n;
          const btreeRange = (yield* executeSql(
            "SELECT id, price_cents FROM items WHERE price_cents >= ? AND price_cents <= ? ORDER BY price_cents DESC, id DESC",
            [lo, hi],
          )) as SelectResult;
          expect(btreeRange.usedIndex).toBe("price_cents");

          const expectedRange = Array.from(oracle.values())
            .filter((r) => {
              const p = r.price_cents as bigint;
              return p >= lo && p <= hi;
            })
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
            .map((r) => ({ id: r.id, price_cents: r.price_cents }));

          expect(btreeRange.rows).toEqual(expectedRange);
        }).pipe(Effect.provide(Layer.provide(EngineLive, storage.layer))),
      );
    };

    for (let cycle = 0; cycle < 15; cycle += 1) {
      await Effect.runPromise(
        Effect.gen(function* () {
          const engine = yield* Engine;

          for (let step = 0; step < 12; step += 1) {
            const op = rng();
            const id = BigInt(Math.floor(rng() * 35) + 1);
            const category = categories[Math.floor(rng() * categories.length)]!;
            const price = BigInt(10_000 + Math.floor(rng() * 80_000));
            const active = rng() < 0.7 ? 1 : 0;

            if (op < 0.45) {
              const row: RowRecord = {
                id,
                category,
                price_cents: price,
                active,
              };
              if (oracle.has(id)) {
                yield* engine.update("items", row);
              } else {
                yield* engine.insert("items", row);
              }
              oracle.set(id, row);
            } else if (op < 0.65 && oracle.size > 0) {
              const keys = Array.from(oracle.keys());
              const victim = keys[Math.floor(rng() * keys.length)]!;
              yield* engine.delete("items", victim);
              oracle.delete(victim);
            } else if (op < 0.8) {
              const rolledBack = yield* Effect.exit(
                engine.transaction((tx) =>
                  Effect.gen(function* () {
                    const ghostRow: RowRecord = {
                      id: 9999n,
                      category: "coffee",
                      price_cents: 1n,
                      active: 0,
                    };
                    yield* tx.insert("items", ghostRow);
                    return yield* tx.rollback("fuzz rollback");
                  }),
                ),
              );
              expect(Exit.isFailure(rolledBack)).toBe(true);
            } else if (op < 0.9) {
              yield* engine.checkpoint();
            } else if (op < 0.95) {
              storage.setFailNextCheckpointWrite("fuzz mid-snapshot crash");
              const failCkpt = yield* Effect.exit(engine.checkpoint());
              expect(Exit.isFailure(failCkpt)).toBe(true);
            } else {
              storage.setFailNextTruncate("fuzz pre-truncate crash");
              const failTrunc = yield* Effect.exit(engine.checkpoint());
              expect(Exit.isFailure(failTrunc)).toBe(true);
            }
          }
        }).pipe(Effect.provide(Layer.provide(EngineLive, storage.layer))),
      );

      const crashRoll = rng();
      if (crashRoll < 0.4) {
        const tornTail = encodeFrame(
          encodeWalRecordFrame(
            {
              kind: "INSERT",
              txId: 999_999n,
              tableName: "items",
              row: {
                id: 8888n,
                category: "tea",
                price_cents: 100n,
                active: 1,
              },
            },
            itemsSchema,
          ),
        ).subarray(0, 17);
        storage.appendRawDurableBytes(tornTail);
      } else if (crashRoll < 0.7) {
        const corruptFrame = encodeFrame(
          encodeWalRecordFrame(
            {
              kind: "INSERT",
              txId: 999_998n,
              tableName: "items",
              row: {
                id: 8887n,
                category: "tea",
                price_cents: 200n,
                active: 1,
              },
            },
            itemsSchema,
          ),
        );
        const start = storage.getDurableBytes().byteLength;
        storage.appendRawDurableBytes(corruptFrame);
        storage.corruptDurableByteAt(start + 15, 0xaa);
      }

      await reopenAndAssertOracle();
    }
  });

  it("maintains atomicVisibility conservation invariant under concurrent writers and readers", async () => {
    const storage = makeInMemoryStorage();
    const layer = Layer.provide(EngineLive, storage.layer);
    const accountCount = 5;
    const initialEach = 100_000n;
    const expectedTotal = BigInt(accountCount) * initialEach;

    await Effect.runPromise(
      Effect.gen(function* () {
        const engine = yield* Engine;
        yield* engine.createTable(accountsSchema);
        for (let i = 1; i <= accountCount; i += 1) {
          yield* engine.insert("accounts", {
            id: BigInt(i),
            balance_cents: initialEach,
          });
        }

        const rng = createSeededRng(777);
        let doneWriting = false;

        const readerFiber = yield* Effect.forkChild(
          Effect.gen(function* () {
            let checks = 0;
            while (!doneWriting || checks < 20) {
              const rows = yield* engine.scanAll("accounts");
              let sum = 0n;
              for (const row of rows) {
                sum += row.balance_cents as bigint;
              }
              expect(sum).toBe(expectedTotal);
              checks += 1;
              yield* Effect.yieldNow;
            }
            return checks;
          }),
        );

        const transfers = Array.from({ length: 30 }, (_, idx) => {
          const fromId = BigInt((idx % accountCount) + 1);
          const toId = BigInt(((idx + 1) % accountCount) + 1);
          const amount = BigInt(1000 + Math.floor(rng() * 5000));
          const shouldRollback = idx % 5 === 0;

          return Effect.exit(
            engine.transaction((tx) =>
              Effect.gen(function* () {
                const fromRow = yield* tx.getByPrimaryKey("accounts", fromId);
                const toRow = yield* tx.getByPrimaryKey("accounts", toId);
                yield* tx.update("accounts", {
                  id: fromId,
                  balance_cents: (fromRow!.balance_cents as bigint) - amount,
                });
                yield* Effect.yieldNow;
                yield* tx.update("accounts", {
                  id: toId,
                  balance_cents: (toRow!.balance_cents as bigint) + amount,
                });
                if (shouldRollback) {
                  return yield* tx.rollback("planned abort");
                }
              }),
            ),
          );
        });

        yield* Effect.all(transfers, { concurrency: "unbounded" });
        doneWriting = true;
        const checks = yield* Fiber.join(readerFiber);
        expect(checks).toBeGreaterThanOrEqual(20);

        const finalRows = yield* engine.scanAll("accounts");
        const finalSum = finalRows.reduce(
          (acc, row) => acc + (row.balance_cents as bigint),
          0n,
        );
        expect(finalSum).toBe(expectedTotal);
      }).pipe(Effect.provide(layer)),
    );
  });

  it("maintains outboxMatchesCommitted across randomized tracked ops, tombstones, compactions, and crashes", async () => {
    const rng = createSeededRng(314159);
    let storage = makeInMemoryStorage();
    const expectedOutboxOps: Array<{ readonly op: string; readonly key: bigint; readonly tombstone: 0 | 1 }> = [];
    const liveIds = new Set<bigint>();

    const buildStack = (s: InMemoryStorageHandle) => {
      const engineLayer = Layer.provide(EngineLive, s.layer);
      const outboxLayer = Layer.provide(
        makeOutboxLayer({ trackedTables: ["items"] }),
        engineLayer,
      );
      return Layer.merge(engineLayer, outboxLayer);
    };

    await Effect.runPromise(
      Effect.gen(function* () {
        const outbox = yield* Outbox;
        yield* outbox.createTable(itemsSchema, { tracked: true });
      }).pipe(Effect.provide(buildStack(storage))),
    );

    for (let round = 0; round < 8; round += 1) {
      await Effect.runPromise(
        Effect.gen(function* () {
          const outbox = yield* Outbox;
          const engine = yield* Engine;

          for (let i = 0; i < 8; i += 1) {
            const roll = rng();
            const id = BigInt(Math.floor(rng() * 15) + 1);
            if (roll < 0.45) {
              const row: RowRecord = {
                id,
                category: "coffee",
                price_cents: BigInt(10000 + i * 500),
                active: 1,
              };
              if (liveIds.has(id)) {
                yield* outbox.update("items", row);
                expectedOutboxOps.push({ op: "UPDATE", key: id, tombstone: 0 });
              } else {
                yield* outbox.insert("items", row);
                liveIds.add(id);
                expectedOutboxOps.push({ op: "INSERT", key: id, tombstone: 0 });
              }
            } else if (roll < 0.7 && liveIds.size > 0) {
              const victim = Array.from(liveIds)[0]!;
              yield* outbox.softDelete("items", victim);
              liveIds.delete(victim);
              expectedOutboxOps.push({ op: "DELETE", key: victim, tombstone: 1 });
            } else if (roll < 0.85) {
              const aborted = yield* Effect.exit(
                outbox.transaction((tx) =>
                  Effect.gen(function* () {
                    yield* tx.insert("items", {
                      id: 999n,
                      category: "tea",
                      price_cents: 100n,
                      active: 1,
                    });
                    return yield* tx.rollback("fuzz outbox abort");
                  }),
                ),
              );
              expect(Exit.isFailure(aborted)).toBe(true);
            } else {
              yield* engine.checkpoint();
            }
          }
        }).pipe(Effect.provide(buildStack(storage))),
      );

      storage = makeInMemoryStorage(
        storage.getDurableBytes(),
        storage.getAllCheckpointBytes(),
      );

      await Effect.runPromise(
        Effect.gen(function* () {
          const outbox = yield* Outbox;
          const allRecords = yield* outbox.listAll();
          expect(allRecords).toHaveLength(expectedOutboxOps.length);
          for (let idx = 0; idx < allRecords.length; idx += 1) {
            const rec = allRecords[idx]!;
            const exp = expectedOutboxOps[idx]!;
            expect(rec.seq).toBe(BigInt(idx + 1));
            expect(rec.op).toBe(exp.op);
            expect(rec.tombstone).toBe(exp.tombstone);
            expect(rec.payload.id).toBe(exp.key);
          }
        }).pipe(Effect.provide(buildStack(storage))),
      );
    }
  });
});
