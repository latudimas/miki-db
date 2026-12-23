import { Context, Effect, Layer, Semaphore } from "effect";
import { encodeFrame } from "../codec/frame";
import { encodeWalRecordFrame, type WalRecord } from "../codec/payload";
import {
  cloneTableSchema,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import type { SchemaError } from "../schema/validator";
import { StorageAdapter, type StorageError } from "../storage/adapter";
import type { DatabaseState } from "./database-state";
import {
  TransactionRolledBackError,
  type DuplicatePrimaryKeyError,
  type EngineRecoveryError,
  type IndexNotFoundError,
  type RowNotFoundError,
  type TableAlreadyExistsError,
  type TableNotFoundError,
} from "./errors";
import { replayWalFromStorage, type RecoveryReport } from "./replay";

interface StagedWalEntry {
  readonly record: WalRecord;
  readonly schema?: TableSchema;
}

export interface TransactionContext {
  readonly txId: bigint;
  readonly createTable: (
    schema: TableSchema,
  ) => Effect.Effect<TableSchema, SchemaError | TableAlreadyExistsError>;
  readonly insert: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | DuplicatePrimaryKeyError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | RowNotFoundError
  >;
  readonly delete: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | RowNotFoundError
  >;
  readonly getByPrimaryKey: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<RowRecord | undefined, SchemaError | TableNotFoundError>;
  readonly findByIndex: (
    tableName: string,
    columnName: string,
    value: SqlValue,
  ) => Effect.Effect<
    ReadonlyArray<RowRecord>,
    SchemaError | TableNotFoundError | IndexNotFoundError
  >;
  readonly scanAll: (
    tableName: string,
  ) => Effect.Effect<ReadonlyArray<RowRecord>, TableNotFoundError>;
  readonly getTableSchema: (
    tableName: string,
  ) => Effect.Effect<TableSchema, TableNotFoundError>;
  readonly rollback: (
    reason?: string,
  ) => Effect.Effect<never, TransactionRolledBackError>;
}

export interface EngineShape {
  readonly recoveryReport: RecoveryReport;
  readonly transaction: <A, E, R>(
    body: (tx: TransactionContext) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | StorageError, R>;
  readonly createTable: (
    schema: TableSchema,
  ) => Effect.Effect<
    TableSchema,
    SchemaError | TableAlreadyExistsError | StorageError
  >;
  readonly insert: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | DuplicatePrimaryKeyError | StorageError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | RowNotFoundError | StorageError
  >;
  readonly delete: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | RowNotFoundError | StorageError
  >;
  readonly getByPrimaryKey: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<RowRecord | undefined, SchemaError | TableNotFoundError>;
  readonly findByIndex: (
    tableName: string,
    columnName: string,
    value: SqlValue,
  ) => Effect.Effect<
    ReadonlyArray<RowRecord>,
    SchemaError | TableNotFoundError | IndexNotFoundError
  >;
  readonly scanAll: (
    tableName: string,
  ) => Effect.Effect<ReadonlyArray<RowRecord>, TableNotFoundError>;
  readonly getTableSchema: (
    tableName: string,
  ) => Effect.Effect<TableSchema, TableNotFoundError>;
  readonly listTables: () => Effect.Effect<ReadonlyArray<TableSchema>>;
}

export class Engine extends Context.Service<Engine, EngineShape>()(
  "miki-db/Engine",
) {}

const encodeBatchBytes = (entries: ReadonlyArray<StagedWalEntry>): Uint8Array => {
  const encodedFrames = entries.map((entry) =>
    encodeFrame(encodeWalRecordFrame(entry.record, entry.schema)),
  );
  const totalBytes = encodedFrames.reduce(
    (sum, chunk) => sum + chunk.byteLength,
    0,
  );
  const output = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of encodedFrames) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
};

export const makeEngine: Effect.Effect<
  EngineShape,
  EngineRecoveryError,
  StorageAdapter
> = Effect.gen(function* () {
  const storage = yield* StorageAdapter;
  const writeSemaphore = yield* Semaphore.make(1);
  const replayOutcome = yield* replayWalFromStorage(storage);

  let liveState: DatabaseState = replayOutcome.state;
  let nextTxId = replayOutcome.report.nextTxId;

  const transaction = <A, E, R>(
    body: (tx: TransactionContext) => Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | StorageError, R> =>
    writeSemaphore.withPermit(
      Effect.gen(function* () {
        const txId = nextTxId;
        nextTxId += 1n;

        const stagedState = liveState.clone();
        const stagedWal: Array<StagedWalEntry> = [];

        const txContext: TransactionContext = {
          txId,
          createTable: (schema) =>
            Effect.gen(function* () {
              const store = yield* stagedState.createTable(schema);
              const validatedSchema = cloneTableSchema(store.schema);
              stagedWal.push({
                record: {
                  kind: "SCHEMA",
                  txId,
                  schema: validatedSchema,
                },
              });
              return validatedSchema;
            }),

          insert: (tableName, row) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              const inserted = yield* table.insert(row);
              stagedWal.push({
                record: {
                  kind: "INSERT",
                  txId,
                  tableName,
                  row: inserted,
                },
                schema: table.schema,
              });
              return inserted;
            }),

          update: (tableName, row) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              const updated = yield* table.update(row);
              stagedWal.push({
                record: {
                  kind: "UPDATE",
                  txId,
                  tableName,
                  row: updated,
                },
                schema: table.schema,
              });
              return updated;
            }),

          delete: (tableName, primaryKey) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              const deleted = yield* table.delete(primaryKey);
              stagedWal.push({
                record: {
                  kind: "DELETE",
                  txId,
                  tableName,
                  primaryKey,
                },
              });
              return deleted;
            }),

          getByPrimaryKey: (tableName, primaryKey) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              return yield* table.getByPrimaryKey(primaryKey);
            }),

          findByIndex: (tableName, columnName, value) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              return yield* table.findByIndex(columnName, value);
            }),

          scanAll: (tableName) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              return table.scanAll();
            }),

          getTableSchema: (tableName) =>
            Effect.gen(function* () {
              const table = yield* stagedState.getTable(tableName);
              return cloneTableSchema(table.schema);
            }),

          rollback: (reason) =>
            Effect.fail(
              new TransactionRolledBackError({
                txId,
                ...(reason !== undefined ? { reason } : {}),
              }),
            ),
        };

        const result = yield* body(txContext);

        if (stagedWal.length > 0) {
          const preTxSize = yield* storage.size();
          const walEntries: ReadonlyArray<StagedWalEntry> = [
            ...stagedWal,
            {
              record: {
                kind: "COMMIT",
                txId,
              },
            },
          ];
          const batchBytes = encodeBatchBytes(walEntries);

          yield* storage.append(batchBytes).pipe(
            Effect.andThen(storage.flush()),
            Effect.catch((storageError) =>
              Effect.ignore(storage.truncate(preTxSize)).pipe(
                Effect.andThen(Effect.fail(storageError)),
              ),
            ),
          );

          liveState = stagedState;
        }

        return result;
      }),
    );

  return {
    recoveryReport: replayOutcome.report,
    transaction,
    createTable: (schema) => transaction((tx) => tx.createTable(schema)),
    insert: (tableName, row) => transaction((tx) => tx.insert(tableName, row)),
    update: (tableName, row) => transaction((tx) => tx.update(tableName, row)),
    delete: (tableName, primaryKey) =>
      transaction((tx) => tx.delete(tableName, primaryKey)),
    getByPrimaryKey: (tableName, primaryKey) =>
      Effect.gen(function* () {
        const table = yield* liveState.getTable(tableName);
        return yield* table.getByPrimaryKey(primaryKey);
      }),
    findByIndex: (tableName, columnName, value) =>
      Effect.gen(function* () {
        const table = yield* liveState.getTable(tableName);
        return yield* table.findByIndex(columnName, value);
      }),
    scanAll: (tableName) =>
      Effect.gen(function* () {
        const table = yield* liveState.getTable(tableName);
        return table.scanAll();
      }),
    getTableSchema: (tableName) =>
      Effect.gen(function* () {
        const table = yield* liveState.getTable(tableName);
        return cloneTableSchema(table.schema);
      }),
    listTables: () => Effect.sync(() => liveState.listTables()),
  };
});

export const EngineLive: Layer.Layer<
  Engine,
  EngineRecoveryError,
  StorageAdapter
> = Layer.effect(Engine, makeEngine);
