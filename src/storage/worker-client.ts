import { Data, Effect, PubSub, Stream } from "effect";
import type {
  AutoCompactionConfig,
  CheckpointReport,
} from "../engine/compaction";
import type { EngineStats, TableChangeEvent } from "../engine/engine";
import type { OutboxRecord, TombstoneRecord } from "../outbox/types";
import type { QueryStatement } from "../query/ast";
import type { ExplainResult, QueryResult } from "../query/executor";
import type {
  PrimaryKeyValue,
  RowRecord,
  SqlValue,
  TableSchema,
} from "../schema/types";
import type {
  OpenDatabaseResponseData,
  WorkerOutboundMessage,
  WorkerRequest,
  WorkerResponseData,
} from "./worker-protocol";

export class WorkerClientError extends Data.TaggedError("WorkerClientError")<{
  readonly errorTag: string;
  readonly message: string;
}> {}

export interface WorkerLike {
  postMessage(message: WorkerRequest): void;
  addEventListener(
    type: "message",
    listener: (event: { readonly data: WorkerOutboundMessage }) => void,
  ): void;
  addEventListener(
    type: "error",
    listener: (event: { readonly message?: string }) => void,
  ): void;
  terminate(): void;
}

export interface OpenWorkerDatabaseOptions {
  readonly fileName: string;
  readonly directoryPath?: ReadonlyArray<string>;
  readonly lockName?: string;
  readonly trackedTables?: ReadonlyArray<string>;
  readonly autoCompaction?: AutoCompactionConfig;
}

export interface WorkerDatabaseClient {
  readonly changes: Stream.Stream<TableChangeEvent>;
  readonly onChange: (listener: (event: TableChangeEvent) => void) => () => void;
  readonly open: (
    options: OpenWorkerDatabaseOptions,
  ) => Effect.Effect<OpenDatabaseResponseData, WorkerClientError>;
  readonly executeSql: (
    sql: string,
    params?: ReadonlyArray<SqlValue>,
  ) => Effect.Effect<QueryResult, WorkerClientError>;
  readonly executeStatement: (
    statement: QueryStatement,
    params?: ReadonlyArray<SqlValue>,
  ) => Effect.Effect<QueryResult, WorkerClientError>;
  readonly explainSql: (
    sql: string,
    params?: ReadonlyArray<SqlValue>,
  ) => Effect.Effect<ExplainResult, WorkerClientError>;
  readonly listTables: () => Effect.Effect<
    ReadonlyArray<TableSchema>,
    WorkerClientError
  >;
  readonly stats: () => Effect.Effect<EngineStats, WorkerClientError>;
  readonly trackTable: (
    tableName: string,
  ) => Effect.Effect<boolean, WorkerClientError>;
  readonly untrackTable: (
    tableName: string,
  ) => Effect.Effect<boolean, WorkerClientError>;
  readonly outboxInsert: (
    tableName: string,
    row: RowRecord,
    capture?: boolean,
  ) => Effect.Effect<RowRecord, WorkerClientError>;
  readonly outboxUpdate: (
    tableName: string,
    row: RowRecord,
    capture?: boolean,
  ) => Effect.Effect<RowRecord, WorkerClientError>;
  readonly outboxSoftDelete: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
    capture?: boolean,
  ) => Effect.Effect<RowRecord, WorkerClientError>;
  readonly listPendingOutbox: () => Effect.Effect<
    ReadonlyArray<OutboxRecord>,
    WorkerClientError
  >;
  readonly listAllOutbox: () => Effect.Effect<
    ReadonlyArray<OutboxRecord>,
    WorkerClientError
  >;
  readonly acknowledgeOutbox: (
    seq: bigint,
  ) => Effect.Effect<OutboxRecord, WorkerClientError>;
  readonly getTombstone: (
    tableName: string,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<TombstoneRecord | undefined, WorkerClientError>;
  readonly listTombstones: (
    tableName?: string,
  ) => Effect.Effect<ReadonlyArray<TombstoneRecord>, WorkerClientError>;
  readonly storageSize: () => Effect.Effect<number, WorkerClientError>;
  readonly checkpoint: () => Effect.Effect<CheckpointReport, WorkerClientError>;
  readonly close: () => Effect.Effect<void, WorkerClientError>;
  readonly terminate: () => void;
}

interface PendingCall {
  readonly resolve: (data: WorkerResponseData) => void;
  readonly reject: (error: WorkerClientError) => void;
}

type RequestPayload =
  | {
      readonly kind: "OPEN";
      readonly fileName: string;
      readonly directoryPath?: ReadonlyArray<string>;
      readonly lockName?: string;
      readonly trackedTables?: ReadonlyArray<string>;
      readonly autoCompaction?: AutoCompactionConfig;
    }
  | {
      readonly kind: "EXEC_SQL";
      readonly sql: string;
      readonly params?: ReadonlyArray<SqlValue>;
    }
  | {
      readonly kind: "EXEC_STATEMENT";
      readonly statement: QueryStatement;
      readonly params?: ReadonlyArray<SqlValue>;
    }
  | {
      readonly kind: "EXPLAIN_SQL";
      readonly sql: string;
      readonly params?: ReadonlyArray<SqlValue>;
    }
  | { readonly kind: "LIST_TABLES" }
  | { readonly kind: "ENGINE_STATS" }
  | {
      readonly kind: "OUTBOX_TRACK_TABLE";
      readonly tableName: string;
      readonly tracked: boolean;
    }
  | {
      readonly kind: "OUTBOX_INSERT";
      readonly tableName: string;
      readonly row: RowRecord;
      readonly capture?: boolean;
    }
  | {
      readonly kind: "OUTBOX_UPDATE";
      readonly tableName: string;
      readonly row: RowRecord;
      readonly capture?: boolean;
    }
  | {
      readonly kind: "OUTBOX_SOFT_DELETE";
      readonly tableName: string;
      readonly primaryKey: PrimaryKeyValue;
      readonly capture?: boolean;
    }
  | { readonly kind: "OUTBOX_PENDING" }
  | { readonly kind: "OUTBOX_LIST_ALL" }
  | { readonly kind: "OUTBOX_ACK"; readonly seq: bigint }
  | {
      readonly kind: "OUTBOX_GET_TOMBSTONE";
      readonly tableName: string;
      readonly primaryKey: PrimaryKeyValue;
    }
  | {
      readonly kind: "OUTBOX_LIST_TOMBSTONES";
      readonly tableName?: string;
    }
  | { readonly kind: "STORAGE_SIZE" }
  | { readonly kind: "CHECKPOINT" }
  | { readonly kind: "CLOSE" };

const isEventMessage = (
  message: WorkerOutboundMessage,
): message is { readonly kind: "EVENT"; readonly event: TableChangeEvent } =>
  "kind" in message && message.kind === "EVENT";

export const makeWorkerClient = (worker: WorkerLike): WorkerDatabaseClient => {
  let nextRequestId = 1;
  const pending = new Map<number, PendingCall>();
  const listeners = new Set<(event: TableChangeEvent) => void>();
  const changePubSub = Effect.runSync(PubSub.unbounded<TableChangeEvent>());

  worker.addEventListener("message", (event) => {
    const message = event.data;
    if (isEventMessage(message)) {
      Effect.runSync(PubSub.publish(changePubSub, message.event));
      for (const listener of listeners) {
        listener(message.event);
      }
      return;
    }

    const call = pending.get(message.id);
    if (call === undefined) {
      return;
    }
    pending.delete(message.id);
    if (message.ok) {
      call.resolve(message.data);
    } else {
      call.reject(
        new WorkerClientError({
          errorTag: message.errorTag,
          message: message.message,
        }),
      );
    }
  });

  worker.addEventListener("error", (event) => {
    const error = new WorkerClientError({
      errorTag: "WorkerRuntimeError",
      message: event.message ?? "Unhandled error in Miki DB worker",
    });
    for (const call of pending.values()) {
      call.reject(error);
    }
    pending.clear();
  });

  const send = <T extends WorkerResponseData>(
    payload: RequestPayload,
  ): Effect.Effect<T, WorkerClientError> =>
    Effect.tryPromise({
      try: () =>
        new Promise<T>((resolve, reject) => {
          const id = nextRequestId;
          nextRequestId += 1;
          pending.set(id, {
            resolve: (data) => resolve(data as T),
            reject,
          });
          worker.postMessage({ ...payload, id } as WorkerRequest);
        }),
      catch: (cause) =>
        cause instanceof WorkerClientError
          ? cause
          : new WorkerClientError({
              errorTag: "WorkerTransportError",
              message:
                cause instanceof Error
                  ? cause.message
                  : "Worker communication failed",
            }),
    });

  return {
    changes: Stream.fromPubSub(changePubSub),
    onChange: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    open: (options) =>
      send<OpenDatabaseResponseData>({
        kind: "OPEN",
        fileName: options.fileName,
        ...(options.directoryPath !== undefined
          ? { directoryPath: options.directoryPath }
          : {}),
        ...(options.lockName !== undefined
          ? { lockName: options.lockName }
          : {}),
        ...(options.trackedTables !== undefined
          ? { trackedTables: options.trackedTables }
          : {}),
        ...(options.autoCompaction !== undefined
          ? { autoCompaction: options.autoCompaction }
          : {}),
      }),
    executeSql: (sql, params) =>
      send<QueryResult>({
        kind: "EXEC_SQL",
        sql,
        ...(params !== undefined ? { params } : {}),
      }),
    executeStatement: (statement, params) =>
      send<QueryResult>({
        kind: "EXEC_STATEMENT",
        statement,
        ...(params !== undefined ? { params } : {}),
      }),
    explainSql: (sql, params) =>
      send<ExplainResult>({
        kind: "EXPLAIN_SQL",
        sql,
        ...(params !== undefined ? { params } : {}),
      }),
    listTables: () =>
      send<ReadonlyArray<TableSchema>>({ kind: "LIST_TABLES" }),
    stats: () => send<EngineStats>({ kind: "ENGINE_STATS" }),
    trackTable: (tableName) =>
      Effect.map(
        send<{ readonly tracked: boolean }>({
          kind: "OUTBOX_TRACK_TABLE",
          tableName,
          tracked: true,
        }),
        (res) => res.tracked,
      ),
    untrackTable: (tableName) =>
      Effect.map(
        send<{ readonly tracked: boolean }>({
          kind: "OUTBOX_TRACK_TABLE",
          tableName,
          tracked: false,
        }),
        (res) => res.tracked,
      ),
    outboxInsert: (tableName, row, capture) =>
      send<RowRecord>({
        kind: "OUTBOX_INSERT",
        tableName,
        row,
        ...(capture !== undefined ? { capture } : {}),
      }),
    outboxUpdate: (tableName, row, capture) =>
      send<RowRecord>({
        kind: "OUTBOX_UPDATE",
        tableName,
        row,
        ...(capture !== undefined ? { capture } : {}),
      }),
    outboxSoftDelete: (tableName, primaryKey, capture) =>
      send<RowRecord>({
        kind: "OUTBOX_SOFT_DELETE",
        tableName,
        primaryKey,
        ...(capture !== undefined ? { capture } : {}),
      }),
    listPendingOutbox: () =>
      send<ReadonlyArray<OutboxRecord>>({ kind: "OUTBOX_PENDING" }),
    listAllOutbox: () =>
      send<ReadonlyArray<OutboxRecord>>({ kind: "OUTBOX_LIST_ALL" }),
    acknowledgeOutbox: (seq) =>
      send<OutboxRecord>({ kind: "OUTBOX_ACK", seq }),
    getTombstone: (tableName, primaryKey) =>
      Effect.map(
        send<TombstoneRecord | null>({
          kind: "OUTBOX_GET_TOMBSTONE",
          tableName,
          primaryKey,
        }),
        (res) => res ?? undefined,
      ),
    listTombstones: (tableName) =>
      send<ReadonlyArray<TombstoneRecord>>({
        kind: "OUTBOX_LIST_TOMBSTONES",
        ...(tableName !== undefined ? { tableName } : {}),
      }),
    storageSize: () => send<number>({ kind: "STORAGE_SIZE" }),
    checkpoint: () => send<CheckpointReport>({ kind: "CHECKPOINT" }),
    close: () =>
      Effect.asVoid(send<{ readonly closed: true }>({ kind: "CLOSE" })),
    terminate: () => {
      const error = new WorkerClientError({
        errorTag: "WorkerTerminatedError",
        message: "Worker was terminated",
      });
      for (const call of pending.values()) {
        call.reject(error);
      }
      pending.clear();
      listeners.clear();
      worker.terminate();
    },
  };
};
