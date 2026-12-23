import { Context, Effect, Layer } from "effect";
import {
  decodeRowPayload,
  encodeRowPayload,
  type PayloadDecodeError,
} from "../codec/payload";
import { Engine, type TransactionContext } from "../engine/engine";
import type {
  DuplicatePrimaryKeyError,
  IndexNotFoundError,
  RowNotFoundError,
  TableAlreadyExistsError,
  TableNotFoundError,
  TransactionRolledBackError,
  UniqueConstraintError,
} from "../engine/errors";
import {
  encodeTypedIndexKey,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlBoolean,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import type { SchemaError } from "../schema/validator";
import type { StorageError } from "../storage/adapter";
import { OutboxRecordNotFoundError } from "./errors";
import {
  OUTBOX_TABLE_NAME,
  OUTBOX_TABLE_SCHEMA,
  TOMBSTONES_TABLE_NAME,
  TOMBSTONES_TABLE_SCHEMA,
  type OutboxOperation,
  type OutboxRecord,
  type TombstoneRecord,
} from "./types";

export interface OutboxOptions {
  readonly trackedTables?: ReadonlyArray<string>;
}

export interface CaptureOptions {
  readonly capture?: boolean;
}

export interface CreateTrackedTableOptions {
  readonly tracked?: boolean;
}

export interface OutboxTransactionContext {
  readonly txId: bigint;
  readonly createTable: (
    schema: TableSchema,
    options?: CreateTrackedTableOptions,
  ) => Effect.Effect<TableSchema, SchemaError | TableAlreadyExistsError>;
  readonly insert: (
    tableName: string,
    row: RowRecord,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
  >;
  readonly softDelete: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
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
  readonly rollback: (
    reason?: string,
  ) => Effect.Effect<never, TransactionRolledBackError>;
}

export type OutboxInitError =
  | SchemaError
  | TableAlreadyExistsError
  | TableNotFoundError
  | StorageError;

export type OutboxReadError =
  | SchemaError
  | TableNotFoundError
  | IndexNotFoundError
  | PayloadDecodeError;

export interface OutboxShape {
  readonly transaction: <A, E, R>(
    body: (tx: OutboxTransactionContext) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | StorageError, R>;
  readonly createTable: (
    schema: TableSchema,
    options?: CreateTrackedTableOptions,
  ) => Effect.Effect<
    TableSchema,
    SchemaError | TableAlreadyExistsError | StorageError
  >;
  readonly insert: (
    tableName: string,
    row: RowRecord,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
    | StorageError
  >;
  readonly update: (
    tableName: string,
    row: RowRecord,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
    | StorageError
  >;
  readonly softDelete: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
    options?: CaptureOptions,
  ) => Effect.Effect<
    RowRecord,
    | SchemaError
    | TableNotFoundError
    | DuplicatePrimaryKeyError
    | RowNotFoundError
    | UniqueConstraintError
    | StorageError
  >;
  readonly listPending: () => Effect.Effect<
    ReadonlyArray<OutboxRecord>,
    OutboxReadError
  >;
  readonly listAll: () => Effect.Effect<
    ReadonlyArray<OutboxRecord>,
    OutboxReadError
  >;
  readonly acknowledge: (
    seq: bigint,
  ) => Effect.Effect<
    OutboxRecord,
    | OutboxRecordNotFoundError
    | SchemaError
    | TableNotFoundError
    | RowNotFoundError
    | UniqueConstraintError
    | PayloadDecodeError
    | StorageError
  >;
  readonly getTombstone: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<
    TombstoneRecord | undefined,
    SchemaError | TableNotFoundError
  >;
  readonly listTombstones: (
    tableName?: string,
  ) => Effect.Effect<
    ReadonlyArray<TombstoneRecord>,
    SchemaError | TableNotFoundError | IndexNotFoundError
  >;
  readonly trackTable: (tableName: string) => void;
  readonly untrackTable: (tableName: string) => void;
  readonly isTracked: (tableName: string) => boolean;
}

export class Outbox extends Context.Service<Outbox, OutboxShape>()(
  "miki-db/Outbox",
) {}

const isSystemTable = (tableName: string): boolean =>
  tableName === OUTBOX_TABLE_NAME || tableName === TOMBSTONES_TABLE_NAME;

const buildRowKey = (schema: TableSchema, primaryKey: PrimaryKeyValue): string => {
  const pkColumn = schema.columns.find((col) => col.name === schema.primaryKey)!;
  return encodeTypedIndexKey(pkColumn.type, primaryKey);
};

const buildTombstoneKey = (tableName: string, rowKey: string): string =>
  `${tableName}::${rowKey}`;

const decodeOutboxRow = (
  row: RowRecord,
): Effect.Effect<OutboxRecord, PayloadDecodeError> =>
  Effect.map(decodeRowPayload(row.payload as Uint8Array), (payload) => ({
    seq: row.seq as bigint,
    recordId: row.record_id as string,
    txId: row.tx_id as bigint,
    tableName: row.table_name as string,
    rowKey: row.row_key as string,
    op: row.op as OutboxOperation,
    payload,
    tombstone: row.tombstone as SqlBoolean,
    acked: row.acked as SqlBoolean,
  }));

const mapTombstoneRow = (row: RowRecord): TombstoneRecord => ({
  tombstoneKey: row.tombstone_key as string,
  tableName: row.table_name as string,
  rowKey: row.row_key as string,
  deleted: row.deleted as SqlBoolean,
  version: row.version as bigint,
  lastTxId: row.last_tx_id as bigint,
});

const sortOutboxRecordsBySeq = (
  records: ReadonlyArray<OutboxRecord>,
): ReadonlyArray<OutboxRecord> =>
  [...records].sort((left, right) =>
    left.seq < right.seq ? -1 : left.seq > right.seq ? 1 : 0,
  );

const upsertTombstoneInTx = (
  tx: TransactionContext,
  tableName: string,
  rowKey: string,
  deleted: SqlBoolean,
): Effect.Effect<
  void,
  | SchemaError
  | TableNotFoundError
  | DuplicatePrimaryKeyError
  | RowNotFoundError
  | UniqueConstraintError
> =>
  Effect.gen(function* () {
    const tombstoneKey = buildTombstoneKey(tableName, rowKey);
    const existing = yield* tx.getByPrimaryKey(
      TOMBSTONES_TABLE_NAME,
      tombstoneKey,
    );
    const nextVersion =
      existing === undefined ? 1n : (existing.version as bigint) + 1n;
    const record: RowRecord = {
      tombstone_key: tombstoneKey,
      table_name: tableName,
      row_key: rowKey,
      deleted,
      version: nextVersion,
      last_tx_id: tx.txId,
    };
    if (existing === undefined) {
      yield* tx.insert(TOMBSTONES_TABLE_NAME, record);
    } else {
      yield* tx.update(TOMBSTONES_TABLE_NAME, record);
    }
  });

export const makeOutbox = (
  options: OutboxOptions = {},
): Effect.Effect<OutboxShape, OutboxInitError, Engine> =>
  Effect.gen(function* () {
    const engine = yield* Engine;
    const existingTables = new Set(
      (yield* engine.listTables()).map((table) => table.name),
    );

    if (
      !existingTables.has(OUTBOX_TABLE_NAME) ||
      !existingTables.has(TOMBSTONES_TABLE_NAME)
    ) {
      yield* engine.transaction((tx) =>
        Effect.gen(function* () {
          if (!existingTables.has(OUTBOX_TABLE_NAME)) {
            yield* tx.createTable(OUTBOX_TABLE_SCHEMA);
          }
          if (!existingTables.has(TOMBSTONES_TABLE_NAME)) {
            yield* tx.createTable(TOMBSTONES_TABLE_SCHEMA);
          }
        }),
      );
    }

    const existingOutboxRows = yield* engine.scanAll(OUTBOX_TABLE_NAME);
    let nextOutboxSeq = 1n;
    for (const row of existingOutboxRows) {
      const seq = row.seq as bigint;
      if (seq >= nextOutboxSeq) {
        nextOutboxSeq = seq + 1n;
      }
    }

    const trackedTables = new Set<string>(options.trackedTables ?? []);

    const shouldCapture = (
      tableName: string,
      stagedTracked: ReadonlySet<string>,
      override?: CaptureOptions,
    ): boolean => {
      if (isSystemTable(tableName)) {
        return false;
      }
      if (override?.capture !== undefined) {
        return override.capture;
      }
      return stagedTracked.has(tableName);
    };

    const transaction = <A, E, R>(
      body: (tx: OutboxTransactionContext) => Effect.Effect<A, E, R>,
    ): Effect.Effect<A, E | StorageError, R> =>
      Effect.gen(function* () {
        const outcome = yield* engine.transaction((tx) =>
          Effect.gen(function* () {
            let stagedSeq = nextOutboxSeq;
            const stagedTracked = new Set<string>(trackedTables);

            const appendOutboxEntry = (
              tableName: string,
              schema: TableSchema,
              rowKey: string,
              op: OutboxOperation,
              rowSnapshot: RowRecord,
              tombstone: SqlBoolean,
            ) =>
              Effect.gen(function* () {
                const seq = stagedSeq;
                stagedSeq += 1n;
                yield* tx.insert(OUTBOX_TABLE_NAME, {
                  seq,
                  record_id: `${tx.txId.toString()}:${seq.toString()}`,
                  tx_id: tx.txId,
                  table_name: tableName,
                  row_key: rowKey,
                  op,
                  payload: encodeRowPayload(rowSnapshot, schema),
                  tombstone,
                  acked: 0,
                });
              });

            const outboxTx: OutboxTransactionContext = {
              txId: tx.txId,
              createTable: (schema, createOptions) =>
                Effect.gen(function* () {
                  const created = yield* tx.createTable(schema);
                  if (
                    createOptions?.tracked === true &&
                    !isSystemTable(created.name)
                  ) {
                    stagedTracked.add(created.name);
                  }
                  return created;
                }),

              insert: (tableName, row, captureOptions) =>
                Effect.gen(function* () {
                  const schema = yield* tx.getTableSchema(tableName);
                  const inserted = yield* tx.insert(tableName, row);
                  const pk = inserted[schema.primaryKey] as PrimaryKeyValue;
                  const rowKey = buildRowKey(schema, pk);

                  if (!isSystemTable(tableName)) {
                    const tombstoneKey = buildTombstoneKey(tableName, rowKey);
                    const existingTombstone = yield* tx.getByPrimaryKey(
                      TOMBSTONES_TABLE_NAME,
                      tombstoneKey,
                    );
                    if (existingTombstone !== undefined) {
                      yield* upsertTombstoneInTx(tx, tableName, rowKey, 0);
                    }
                  }

                  if (shouldCapture(tableName, stagedTracked, captureOptions)) {
                    yield* appendOutboxEntry(
                      tableName,
                      schema,
                      rowKey,
                      "INSERT",
                      inserted,
                      0,
                    );
                  }
                  return inserted;
                }),

              update: (tableName, row, captureOptions) =>
                Effect.gen(function* () {
                  const schema = yield* tx.getTableSchema(tableName);
                  const updated = yield* tx.update(tableName, row);
                  const pk = updated[schema.primaryKey] as PrimaryKeyValue;
                  const rowKey = buildRowKey(schema, pk);

                  if (shouldCapture(tableName, stagedTracked, captureOptions)) {
                    yield* appendOutboxEntry(
                      tableName,
                      schema,
                      rowKey,
                      "UPDATE",
                      updated,
                      0,
                    );
                  }
                  return updated;
                }),

              softDelete: (tableName, primaryKey, captureOptions) =>
                Effect.gen(function* () {
                  const schema = yield* tx.getTableSchema(tableName);
                  const deleted = yield* tx.delete(tableName, primaryKey);
                  const rowKey = buildRowKey(schema, primaryKey);

                  if (!isSystemTable(tableName)) {
                    yield* upsertTombstoneInTx(tx, tableName, rowKey, 1);
                  }

                  if (shouldCapture(tableName, stagedTracked, captureOptions)) {
                    yield* appendOutboxEntry(
                      tableName,
                      schema,
                      rowKey,
                      "DELETE",
                      deleted,
                      1,
                    );
                  }
                  return deleted;
                }),

              getByPrimaryKey: (tableName, primaryKey) =>
                tx.getByPrimaryKey(tableName, primaryKey),
              findByIndex: (tableName, columnName, value) =>
                tx.findByIndex(tableName, columnName, value),
              scanAll: (tableName) => tx.scanAll(tableName),
              rollback: (reason) => tx.rollback(reason),
            };

            const value = yield* body(outboxTx);
            return { value, stagedSeq, stagedTracked };
          }),
        );

        nextOutboxSeq = outcome.stagedSeq;
        trackedTables.clear();
        for (const tableName of outcome.stagedTracked) {
          trackedTables.add(tableName);
        }
        return outcome.value;
      });

    return {
      transaction,
      createTable: (schema, createOptions) =>
        transaction((tx) => tx.createTable(schema, createOptions)),
      insert: (tableName, row, captureOptions) =>
        transaction((tx) => tx.insert(tableName, row, captureOptions)),
      update: (tableName, row, captureOptions) =>
        transaction((tx) => tx.update(tableName, row, captureOptions)),
      softDelete: (tableName, primaryKey, captureOptions) =>
        transaction((tx) => tx.softDelete(tableName, primaryKey, captureOptions)),
      listPending: () =>
        Effect.gen(function* () {
          const rows = yield* engine.findByIndex(OUTBOX_TABLE_NAME, "acked", 0);
          const decoded = yield* Effect.all(rows.map(decodeOutboxRow));
          return sortOutboxRecordsBySeq(decoded);
        }),
      listAll: () =>
        Effect.gen(function* () {
          const rows = yield* engine.scanAll(OUTBOX_TABLE_NAME);
          const decoded = yield* Effect.all(rows.map(decodeOutboxRow));
          return sortOutboxRecordsBySeq(decoded);
        }),
      acknowledge: (seq) =>
        engine.transaction((tx) =>
          Effect.gen(function* () {
            const existing = yield* tx.getByPrimaryKey(OUTBOX_TABLE_NAME, seq);
            if (existing === undefined) {
              return yield* Effect.fail(new OutboxRecordNotFoundError({ seq }));
            }
            const updated = yield* tx.update(OUTBOX_TABLE_NAME, {
              ...existing,
              acked: 1,
            });
            return yield* decodeOutboxRow(updated);
          }),
        ),
      getTombstone: (tableName, primaryKey) =>
        Effect.gen(function* () {
          const schema = yield* engine.getTableSchema(tableName);
          const rowKey = buildRowKey(schema, primaryKey);
          const tombstoneKey = buildTombstoneKey(tableName, rowKey);
          const row = yield* engine.getByPrimaryKey(
            TOMBSTONES_TABLE_NAME,
            tombstoneKey,
          );
          return row === undefined ? undefined : mapTombstoneRow(row);
        }),
      listTombstones: (tableName) =>
        Effect.gen(function* () {
          const rows =
            tableName === undefined
              ? yield* engine.scanAll(TOMBSTONES_TABLE_NAME)
              : yield* engine.findByIndex(
                  TOMBSTONES_TABLE_NAME,
                  "table_name",
                  tableName,
                );
          return rows.map(mapTombstoneRow);
        }),
      trackTable: (tableName) => {
        if (!isSystemTable(tableName)) {
          trackedTables.add(tableName);
        }
      },
      untrackTable: (tableName) => {
        trackedTables.delete(tableName);
      },
      isTracked: (tableName) => trackedTables.has(tableName),
    };
  });

export const makeOutboxLayer = (
  options?: OutboxOptions,
): Layer.Layer<Outbox, OutboxInitError, Engine> =>
  Layer.effect(Outbox, makeOutbox(options));

export const OutboxLive: Layer.Layer<Outbox, OutboxInitError, Engine> =
  makeOutboxLayer();
