import type {
  AutoCompactionConfig,
  CheckpointReport,
} from "../engine/compaction";
import type { EngineStats, TableChangeEvent } from "../engine/engine";
import type { RecoveryReport } from "../engine/replay";
import type { OutboxRecord, TombstoneRecord } from "../outbox/types";
import type { QueryStatement } from "../query/ast";
import type { ExplainResult, QueryResult } from "../query/executor";
import type {
  PrimaryKeyValue,
  RowRecord,
  SqlValue,
  TableSchema,
} from "../schema/types";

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

export interface ExplainSqlRequest {
  readonly id: number;
  readonly kind: "EXPLAIN_SQL";
  readonly sql: string;
  readonly params?: ReadonlyArray<SqlValue>;
}

export interface ListTablesRequest {
  readonly id: number;
  readonly kind: "LIST_TABLES";
}

export interface EngineStatsRequest {
  readonly id: number;
  readonly kind: "ENGINE_STATS";
}

export interface OutboxTrackTableRequest {
  readonly id: number;
  readonly kind: "OUTBOX_TRACK_TABLE";
  readonly tableName: string;
  readonly tracked: boolean;
}

export interface OutboxInsertRequest {
  readonly id: number;
  readonly kind: "OUTBOX_INSERT";
  readonly tableName: string;
  readonly row: RowRecord;
  readonly capture?: boolean;
}

export interface OutboxUpdateRequest {
  readonly id: number;
  readonly kind: "OUTBOX_UPDATE";
  readonly tableName: string;
  readonly row: RowRecord;
  readonly capture?: boolean;
}

export interface OutboxSoftDeleteRequest {
  readonly id: number;
  readonly kind: "OUTBOX_SOFT_DELETE";
  readonly tableName: string;
  readonly primaryKey: PrimaryKeyValue;
  readonly capture?: boolean;
}

export interface OutboxPendingRequest {
  readonly id: number;
  readonly kind: "OUTBOX_PENDING";
}

export interface OutboxListAllRequest {
  readonly id: number;
  readonly kind: "OUTBOX_LIST_ALL";
}

export interface OutboxAckRequest {
  readonly id: number;
  readonly kind: "OUTBOX_ACK";
  readonly seq: bigint;
}

export interface OutboxGetTombstoneRequest {
  readonly id: number;
  readonly kind: "OUTBOX_GET_TOMBSTONE";
  readonly tableName: string;
  readonly primaryKey: PrimaryKeyValue;
}

export interface OutboxListTombstonesRequest {
  readonly id: number;
  readonly kind: "OUTBOX_LIST_TOMBSTONES";
  readonly tableName?: string;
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
  | ExplainSqlRequest
  | ListTablesRequest
  | EngineStatsRequest
  | OutboxTrackTableRequest
  | OutboxInsertRequest
  | OutboxUpdateRequest
  | OutboxSoftDeleteRequest
  | OutboxPendingRequest
  | OutboxListAllRequest
  | OutboxAckRequest
  | OutboxGetTombstoneRequest
  | OutboxListTombstonesRequest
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
  | EngineStats
  | ExplainResult
  | QueryResult
  | RowRecord
  | ReadonlyArray<TableSchema>
  | ReadonlyArray<OutboxRecord>
  | OutboxRecord
  | TombstoneRecord
  | null
  | ReadonlyArray<TombstoneRecord>
  | number
  | { readonly tracked: boolean }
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

export interface WorkerEventMessage {
  readonly kind: "EVENT";
  readonly event: TableChangeEvent;
}

export type WorkerOutboundMessage = WorkerResponse | WorkerEventMessage;
