import type {
  AutoCompactionConfig,
  CheckpointReport,
} from "../engine/compaction";
import type { RecoveryReport } from "../engine/replay";
import type { OutboxRecord } from "../outbox/types";
import type { QueryStatement } from "../query/ast";
import type { QueryResult } from "../query/executor";
import type { SqlValue, TableSchema } from "../schema/types";

export interface OpenDatabaseRequest {
  readonly id: number;
  readonly kind: "OPEN";
  readonly fileName: string;
  readonly directoryPath?: ReadonlyArray<string>;
  readonly lockName?: string;
  readonly trackedTables?: ReadonlyArray<string>;
  readonly autoCompaction?: AutoCompactionConfig;
}

export interface ExecSqlRequest {
  readonly id: number;
  readonly kind: "EXEC_SQL";
  readonly sql: string;
  readonly params?: ReadonlyArray<SqlValue>;
}

export interface ExecStatementRequest {
  readonly id: number;
  readonly kind: "EXEC_STATEMENT";
  readonly statement: QueryStatement;
  readonly params?: ReadonlyArray<SqlValue>;
}

export interface ListTablesRequest {
  readonly id: number;
  readonly kind: "LIST_TABLES";
}

export interface OutboxPendingRequest {
  readonly id: number;
  readonly kind: "OUTBOX_PENDING";
}

export interface OutboxAckRequest {
  readonly id: number;
  readonly kind: "OUTBOX_ACK";
  readonly seq: bigint;
}

export interface StorageSizeRequest {
  readonly id: number;
  readonly kind: "STORAGE_SIZE";
}

export interface CheckpointRequest {
  readonly id: number;
  readonly kind: "CHECKPOINT";
}

export interface CloseDatabaseRequest {
  readonly id: number;
  readonly kind: "CLOSE";
}

export type WorkerRequest =
  | OpenDatabaseRequest
  | ExecSqlRequest
  | ExecStatementRequest
  | ListTablesRequest
  | OutboxPendingRequest
  | OutboxAckRequest
  | StorageSizeRequest
  | CheckpointRequest
  | CloseDatabaseRequest;

export interface OpenDatabaseResponseData {
  readonly recoveryReport: RecoveryReport;
  readonly storageSize: number;
}

export type WorkerResponseData =
  | OpenDatabaseResponseData
  | CheckpointReport
  | QueryResult
  | ReadonlyArray<TableSchema>
  | ReadonlyArray<OutboxRecord>
  | OutboxRecord
  | number
  | { readonly closed: true };

export type WorkerResponse =
  | {
      readonly id: number;
      readonly ok: true;
      readonly data: WorkerResponseData;
    }
  | {
      readonly id: number;
      readonly ok: false;
      readonly errorTag: string;
      readonly message: string;
    };
