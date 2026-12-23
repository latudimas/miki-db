import { Context, Effect, Layer, Semaphore } from "effect";
import { encodeFrame } from "../codec/frame";
import { encodeWalRecordFrame, type WalRecord } from "../codec/payload";
import {
  cloneIndexDefinition,
  cloneTableSchema,
  type IndexDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import type { SchemaError } from "../schema/validator";
import {
  StorageAdapter,
  type CheckpointSlot,
  type StorageError,
} from "../storage/adapter";
import type {
  IndexRangeQuery,
  PrimaryKeyRangeQuery,
} from "./btree-table-store";
import {
  executeCheckpoint,
  type AutoCompactionConfig,
  type CheckpointReport,
} from "./compaction";
import type { DatabaseState } from "./database-state";
import {
  TransactionRolledBackError,
  type DuplicatePrimaryKeyError,
  type EngineRecoveryError,
  type IndexAlreadyExistsError,
  type IndexNotFoundError,
  type RowNotFoundError,
  type TableAlreadyExistsError,
  type TableNotFoundError,
  type UniqueConstraintError,
} from "./errors";
import { replayWalFromStorage, type RecoveryReport } from "./replay";

interface StagedWalEntry {
  readonly record: WalRecord;
  readonly schema?: TableSchema;
}

export interface CreateTableOptions {
  readonly ifNotExists?: boolean;
}

export interface DropTableOptions {
  readonly ifExists?: boolean;
}

export interface TransactionContext {
  readonly txId: bigint;
  readonly createTable: (
    schema: TableSchema,
    options?: CreateTableOptions,
  ) => Effect.Effect<TableSchema, SchemaError | TableAlreadyExistsError>;
  readonly dropTable: (
    tableName: string,
    options?: DropTableOptions,
  ) => Effect.Effect<boolean, TableNotFoundError>;
  readonly createIndex: (
    tableName: string,
    definition: IndexDefinition,
  ) => Effect.Effect<
    IndexDefinition,
    | SchemaError
    | TableNotFoundError
    | IndexAlreadyExistsError
    | UniqueConstraintError
  >;
  readonly dropIndex: (
    indexName: string,
    tableName?: string,
  ) => Effect.Effect<void, TableNotFoundError | IndexNotFoundError>;
  readonly insert: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | UniqueConstraintError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    SchemaError | TableNotFoundError | RowNotFoundError | UniqueConstraintError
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
  readonly scanIndexRange: (
    tableName: string,
    indexName: string,
    query: IndexRangeQuery,
  ) => Effect.Effect<
    ReadonlyArray<RowRecord>,
    SchemaError | TableNotFoundError | IndexNotFoundError
  >;
  readonly scanPrimaryKeyRange: (
    tableName: string,
    query: PrimaryKeyRangeQuery,
  ) => Effect.Effect<ReadonlyArray<RowRecord>, SchemaError | TableNotFoundError>;
  readonly listIndexes: (
    tableName: string,
  ) => Effect.Effect<ReadonlyArray<IndexDefinition>, TableNotFoundError>;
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

export interface EngineOptions {
  readonly autoCompaction?: AutoCompactionConfig;
}

export interface EngineShape {
  readonly recoveryReport: RecoveryReport;
  readonly checkpoint: () => Effect.Effect<CheckpointReport, StorageError>;
  readonly transaction: <A, E, R>(
    body: (tx: TransactionContext) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | StorageError, R>;
  readonly createTable: (
    schema: TableSchema,
    options?: CreateTableOptions,
  ) => Effect.Effect<
    TableSchema,
    SchemaError | TableAlreadyExistsError | StorageError
  >;
  readonly dropTable: (
    tableName: string,
    options?: DropTableOptions,
  ) => Effect.Effect<boolean, TableNotFoundError | StorageError>;
  readonly createIndex: (
    tableName: string,
    definition: IndexDefinition,
  ) => Effect.Effect<
    IndexDefinition,
    | SchemaError
    | TableNotFoundError
    | IndexAlreadyExistsError
    | UniqueConstraintError
    | StorageError
  >;
  readonly dropIndex: (
    indexName: string,
    tableName?: string,
  ) => Effect.Effect<
    void,
    TableNotFoundError | IndexNotFoundError | StorageError
  >;
  readonly insert: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | UniqueConstraintError
    | StorageError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | RowNotFoundError
    | UniqueConstraintError
    | StorageError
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
  readonly scanIndexRange: (
    tableName: string,
    indexName: string,
    query: IndexRangeQuery,
  ) => Effect.Effect<
    ReadonlyArray<RowRecord>,
    SchemaError | TableNotFoundError | IndexNotFoundError
  >;
  readonly scanPrimaryKeyRange: (
    tableName: string,
    query: PrimaryKeyRangeQuery,
  ) => Effect.Effect<ReadonlyArray<RowRecord>, SchemaError | TableNotFoundError>;
  readonly listIndexes: (
    tableName: string,
  ) => Effect.Effect<ReadonlyArray<IndexDefinition>, TableNotFoundError>;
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

export const makeEngineWithOptions = (
  options: EngineOptions = {},
): Effect.Effect<EngineShape, EngineRecoveryError, StorageAdapter> =>
  Effect.gen(function* () {
    const storage = yield* StorageAdapter;
    const writeSemaphore = yield* Semaphore.make(1);
    const replayOutcome = yield* replayWalFromStorage(storage);

    let liveState: DatabaseState = replayOutcome.state;
    let activeSlot: CheckpointSlot | null = replayOutcome.activeSlot;
    let lastCommittedTxId = replayOutcome.lastCommittedTxId;
    let nextTxId = replayOutcome.report.nextTxId;
    let txsSinceCheckpoint = replayOutcome.report.committedTransactions;

    const runCheckpointLocked = (): Effect.Effect<
      CheckpointReport,
      StorageError
    > =>
      Effect.gen(function* () {
        const report = yield* executeCheckpoint(
          storage,
          liveState,
          activeSlot,
          lastCommittedTxId,
        );
        activeSlot = report.slot;
        txsSinceCheckpoint = 0;
        return report;
      });

    const maybeAutoCompactLocked = (): Effect.Effect<void, StorageError> =>
      Effect.gen(function* () {
        const config = options.autoCompaction;
        if (config === undefined) {
          return;
        }
        const txHit =
          config.transactionsThreshold !== undefined &&
          config.transactionsThreshold > 0 &&
          txsSinceCheckpoint >= config.transactionsThreshold;
        const walSize =
          config.walSizeThresholdBytes !== undefined &&
          config.walSizeThresholdBytes > 0
            ? yield* storage.size()
            : 0;
        const sizeHit =
          config.walSizeThresholdBytes !== undefined &&
          config.walSizeThresholdBytes > 0 &&
          walSize >= config.walSizeThresholdBytes;
        if (txHit || sizeHit) {
          yield* runCheckpointLocked();
        }
      });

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
            createTable: (schema, createOptions) =>
              Effect.gen(function* () {
                if (
                  createOptions?.ifNotExists === true &&
                  stagedState.hasTable(schema.name)
                ) {
                  const existing = yield* stagedState.getTable(schema.name).pipe(
                    Effect.orDie,
                  );
                  return cloneTableSchema(existing.schema);
                }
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

            dropTable: (tableName, dropOptions) =>
              Effect.gen(function* () {
                if (
                  dropOptions?.ifExists === true &&
                  !stagedState.hasTable(tableName)
                ) {
                  return false;
                }
                yield* stagedState.dropTable(tableName);
                stagedWal.push({
                  record: {
                    kind: "DROP_TABLE",
                    txId,
                    tableName,
                  },
                });
                return true;
              }),

            createIndex: (tableName, definition) =>
              Effect.gen(function* () {
                const table = yield* stagedState.getTable(tableName);
                const created = yield* table.createIndex(definition);
                const cloned = cloneIndexDefinition(created);
                stagedWal.push({
                  record: {
                    kind: "CREATE_INDEX",
                    txId,
                    tableName,
                    index: cloned,
                  },
                });
                return cloned;
              }),

            dropIndex: (indexName, tableName) =>
              Effect.gen(function* () {
                const table =
                  tableName !== undefined
                    ? yield* stagedState.getTable(tableName)
                    : yield* stagedState.findTableByIndexName(indexName);
                yield* table.dropIndex(indexName);
                stagedWal.push({
                  record: {
                    kind: "DROP_INDEX",
                    txId,
                    tableName: table.schema.name,
                    indexName,
                  },
                });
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

            scanIndexRange: (tableName, indexName, query) =>
              Effect.gen(function* () {
                const table = yield* stagedState.getTable(tableName);
                return yield* table.scanIndexRange(indexName, query);
              }),

            scanPrimaryKeyRange: (tableName, query) =>
              Effect.gen(function* () {
                const table = yield* stagedState.getTable(tableName);
                return yield* table.scanPrimaryKeyRange(query);
              }),

            listIndexes: (tableName) =>
              Effect.gen(function* () {
                const table = yield* stagedState.getTable(tableName);
                return table.listIndexes();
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
            lastCommittedTxId = txId;
            txsSinceCheckpoint += 1;
            yield* maybeAutoCompactLocked();
          }

          return result;
        }),
      );

    return {
      recoveryReport: replayOutcome.report,
      checkpoint: () => writeSemaphore.withPermit(runCheckpointLocked()),
      transaction,
      createTable: (schema, createOptions) =>
        transaction((tx) => tx.createTable(schema, createOptions)),
      dropTable: (tableName, dropOptions) =>
        transaction((tx) => tx.dropTable(tableName, dropOptions)),
      createIndex: (tableName, definition) =>
        transaction((tx) => tx.createIndex(tableName, definition)),
      dropIndex: (indexName, tableName) =>
        transaction((tx) => tx.dropIndex(indexName, tableName)),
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
      scanIndexRange: (tableName, indexName, query) =>
        Effect.gen(function* () {
          const table = yield* liveState.getTable(tableName);
          return yield* table.scanIndexRange(indexName, query);
        }),
      scanPrimaryKeyRange: (tableName, query) =>
        Effect.gen(function* () {
          const table = yield* liveState.getTable(tableName);
          return yield* table.scanPrimaryKeyRange(query);
        }),
      listIndexes: (tableName) =>
        Effect.gen(function* () {
          const table = yield* liveState.getTable(tableName);
          return table.listIndexes();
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

export const makeEngine: Effect.Effect<
  EngineShape,
  EngineRecoveryError,
  StorageAdapter
> = makeEngineWithOptions();

export const makeEngineLayer = (
  options?: EngineOptions,
): Layer.Layer<Engine, EngineRecoveryError, StorageAdapter> =>
  Layer.effect(Engine, makeEngineWithOptions(options));

export const EngineLive: Layer.Layer<
  Engine,
  EngineRecoveryError,
  StorageAdapter
> = makeEngineLayer();
