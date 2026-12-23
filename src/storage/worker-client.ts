import { Data, Effect } from "effect";
import type {
  AutoCompactionConfig,
  CheckpointReport,
} from "../engine/compaction";
import type { OutboxRecord } from "../outbox/types";
import type { QueryStatement } from "../query/ast";
import type { QueryResult } from "../query/executor";
import type { SqlValue, TableSchema } from "../schema/types";
import type {
  OpenDatabaseResponseData,
  WorkerRequest,
  WorkerResponse,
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
    listener: (event: { readonly data: WorkerResponse }) => void,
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
  readonly listTables: () => Effect.Effect<
    ReadonlyArray<TableSchema>,
    WorkerClientError
  >;
  readonly listPendingOutbox: () => Effect.Effect<
    ReadonlyArray<OutboxRecord>,
    WorkerClientError
  >;
  readonly acknowledgeOutbox: (
    seq: bigint,
  ) => Effect.Effect<OutboxRecord, WorkerClientError>;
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
  | { readonly kind: "LIST_TABLES" }
  | { readonly kind: "OUTBOX_PENDING" }
  | { readonly kind: "OUTBOX_ACK"; readonly seq: bigint }
  | { readonly kind: "STORAGE_SIZE" }
  | { readonly kind: "CHECKPOINT" }
  | { readonly kind: "CLOSE" };

export const makeWorkerClient = (worker: WorkerLike): WorkerDatabaseClient => {
  let nextRequestId = 1;
  const pending = new Map<number, PendingCall>();

  worker.addEventListener("message", (event) => {
    const response = event.data;
    const call = pending.get(response.id);
    if (call === undefined) {
      return;
    }
    pending.delete(response.id);
    if (response.ok) {
      call.resolve(response.data);
    } else {
      call.reject(
        new WorkerClientError({
          errorTag: response.errorTag,
          message: response.message,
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
    listTables: () =>
      send<ReadonlyArray<TableSchema>>({ kind: "LIST_TABLES" }),
    listPendingOutbox: () =>
      send<ReadonlyArray<OutboxRecord>>({ kind: "OUTBOX_PENDING" }),
    acknowledgeOutbox: (seq) =>
      send<OutboxRecord>({ kind: "OUTBOX_ACK", seq }),
    storageSize: () => send<number>({ kind: "STORAGE_SIZE" }),
    checkpoint: () => send<CheckpointReport>({ kind: "CHECKPOINT" }),
    close: () => Effect.asVoid(send<{ readonly closed: true }>({ kind: "CLOSE" })),
    terminate: () => {
      const error = new WorkerClientError({
        errorTag: "WorkerTerminatedError",
        message: "Worker was terminated",
      });
      for (const call of pending.values()) {
        call.reject(error);
      }
      pending.clear();
      worker.terminate();
    },
  };
};
