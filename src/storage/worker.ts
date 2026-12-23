import { Cause, Effect, Exit, Layer } from "effect";
import {
  Engine,
  makeEngineWithOptions,
  type EngineShape,
} from "../engine/engine";
import { makeOutbox, type OutboxShape } from "../outbox/outbox";
import { executeSql, executeStatement } from "../query/executor";
import { StorageAdapter } from "./adapter";
import {
  makeNavigatorWriteLock,
  type LockLease,
  type WriteLockShape,
} from "./locks";
import {
  openOpfsStorage,
  type OpfsDirectoryLike,
  type OpfsStorageHandle,
} from "./opfs";
import type {
  WorkerRequest,
  WorkerResponse,
  WorkerResponseData,
} from "./worker-protocol";

export interface WorkerPortLike {
  postMessage(message: WorkerResponse): void;
  addEventListener(
    type: "message",
    listener: (event: { readonly data: WorkerRequest }) => void,
  ): void;
}

export interface WorkerHostOptions {
  readonly writeLock?: WriteLockShape;
  readonly getRootDirectory?: () => Promise<OpfsDirectoryLike>;
}

interface ActiveWorkerSession {
  readonly storageHandle: OpfsStorageHandle;
  readonly lockLease: LockLease;
  readonly engine: EngineShape;
  readonly outbox: OutboxShape;
  readonly engineLayer: Layer.Layer<Engine>;
}

const extractTaggedError = (
  cause: Cause.Cause<unknown>,
): { readonly errorTag: string; readonly message: string } => {
  const firstReason = cause.reasons[0];
  if (firstReason !== undefined && firstReason._tag === "Fail") {
    const err = firstReason.error;
    if (typeof err === "object" && err !== null) {
      const record = err as Record<string, unknown>;
      const tag =
        typeof record._tag === "string" ? record._tag : "WorkerFailure";
      const message =
        typeof record.message === "string"
          ? record.message
          : JSON.stringify(record, (_key, value) =>
              typeof value === "bigint" ? value.toString() : value,
            );
      return { errorTag: tag, message };
    }
  }
  return {
    errorTag: "WorkerDefect",
    message: Cause.pretty(cause),
  };
};

export const createWorkerMessageProcessor = (
  options: WorkerHostOptions = {},
): ((request: WorkerRequest) => Promise<WorkerResponse>) => {
  const writeLock = options.writeLock ?? makeNavigatorWriteLock();
  let session: ActiveWorkerSession | null = null;

  const closeActiveSession = (): Effect.Effect<void> =>
    Effect.gen(function* () {
      if (session === null) {
        return;
      }
      const current = session;
      session = null;
      yield* Effect.ignore(current.storageHandle.close());
      yield* current.lockLease.release();
    });

  const handleRequest = (
    request: WorkerRequest,
  ): Effect.Effect<WorkerResponseData, unknown> => {
    switch (request.kind) {
      case "OPEN":
        return Effect.gen(function* () {
          if (session !== null) {
            yield* closeActiveSession();
          }

          const lockName = request.lockName ?? `miki-db:${request.fileName}`;
          const lockLease = yield* writeLock.acquire(lockName, "exclusive");

          const storageHandle = yield* openOpfsStorage({
            fileName: request.fileName,
            ...(request.directoryPath !== undefined
              ? { directoryPath: request.directoryPath }
              : {}),
            ...(options.getRootDirectory !== undefined
              ? { getRootDirectory: options.getRootDirectory }
              : {}),
          }).pipe(
            Effect.onError(() => lockLease.release()),
          );

          const storageLayer = Layer.succeed(
            StorageAdapter,
            storageHandle.adapter,
          );

          const initialized = yield* Effect.gen(function* () {
            const engine = yield* makeEngineWithOptions({
              ...(request.autoCompaction !== undefined
                ? { autoCompaction: request.autoCompaction }
                : {}),
            });
            const engineLayer = Layer.succeed(Engine, engine);
            const outbox = yield* makeOutbox({
              ...(request.trackedTables !== undefined
                ? { trackedTables: request.trackedTables }
                : {}),
            }).pipe(Effect.provide(engineLayer));
            const storageSize = yield* storageHandle.adapter.size();
            return { engine, outbox, engineLayer, storageSize };
          }).pipe(
            Effect.provide(storageLayer),
            Effect.onError(() =>
              Effect.ignore(storageHandle.close()).pipe(
                Effect.andThen(lockLease.release()),
              ),
            ),
          );

          session = {
            storageHandle,
            lockLease,
            engine: initialized.engine,
            outbox: initialized.outbox,
            engineLayer: initialized.engineLayer,
          };

          return {
            recoveryReport: initialized.engine.recoveryReport,
            storageSize: initialized.storageSize,
          };
        });

      case "CLOSE":
        return Effect.gen(function* () {
          yield* closeActiveSession();
          return { closed: true as const };
        });

      case "EXEC_SQL":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* executeSql(request.sql, request.params).pipe(
            Effect.provide(session.engineLayer),
          );
        });

      case "EXEC_STATEMENT":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* executeStatement(
            request.statement,
            request.params,
          ).pipe(Effect.provide(session.engineLayer));
        });

      case "LIST_TABLES":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* session.engine.listTables();
        });

      case "OUTBOX_PENDING":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* session.outbox.listPending();
        });

      case "OUTBOX_ACK":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* session.outbox.acknowledge(request.seq);
        });

      case "STORAGE_SIZE":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* session.storageHandle.adapter.size();
        });

      case "CHECKPOINT":
        return Effect.gen(function* () {
          if (session === null) {
            return yield* Effect.fail({
              _tag: "WorkerNotOpenError",
              message: "Database session is not open in worker",
            });
          }
          return yield* session.engine.checkpoint();
        });
    }
  };

  return async (request: WorkerRequest): Promise<WorkerResponse> => {
    const exit = await Effect.runPromiseExit(handleRequest(request));
    if (Exit.isSuccess(exit)) {
      return {
        id: request.id,
        ok: true,
        data: exit.value,
      };
    }
    const { errorTag, message } = extractTaggedError(exit.cause);
    return {
      id: request.id,
      ok: false,
      errorTag,
      message,
    };
  };
};

export const attachWorkerHandler = (
  port: WorkerPortLike,
  options: WorkerHostOptions = {},
): void => {
  const processRequest = createWorkerMessageProcessor(options);
  port.addEventListener("message", (event) => {
    void processRequest(event.data).then((response) => {
      port.postMessage(response);
    });
  });
};
