export { crc32 } from "./codec/crc32";
export {
  CrcMismatchError,
  InvalidMagicError,
  InvalidOpTypeError,
  PartialFrameError,
  WAL_HEADER_BYTE_LENGTH,
  WAL_MAGIC_VERSION,
  WalOpType,
  decodeFrameAt,
  encodeFrame,
  scanValidFrames,
  type DecodedWalFrame,
  type WalFrame,
  type WalFrameError,
  type WalOpTypeCode,
  type WalScanResult,
} from "./codec/frame";
export {
  PayloadDecodeError,
  decodeRowPayload,
  decodeWalRecordFrame,
  encodeRowPayload,
  encodeWalRecordFrame,
  type WalRecord,
} from "./codec/payload";
export {
  decodeSnapshotFrame,
  encodeSnapshotFrame,
  type DatabaseSnapshot,
  type SnapshotTableEntry,
} from "./codec/snapshot";
export {
  StorageAdapter,
  StorageError,
  type CheckpointSlot,
  type StorageAdapterShape,
  type StorageOperation,
} from "./storage/adapter";
export {
  makeInMemoryStorage,
  makeInMemoryStorageLayer,
  type InMemoryStorageHandle,
  type InitialCheckpointSlots,
} from "./storage/memory";
export {
  checkpointFileNameForSlot,
  makeOpfsStorageFromHandle,
  makeOpfsStorageLayer,
  openOpfsStorage,
  type OpfsCheckpointHandles,
  type OpfsDirectoryLike,
  type OpfsFileHandleLike,
  type OpfsStorageHandle,
  type OpfsStorageOptions,
  type SyncAccessHandleLike,
} from "./storage/opfs";
export {
  InMemoryWriteLockLive,
  LockError,
  NavigatorWriteLockLive,
  WriteLock,
  makeInMemoryWriteLock,
  makeNavigatorWriteLock,
  type LockLease,
  type LockMode,
  type WebLockLike,
  type WebLockManagerLike,
  type WriteLockShape,
} from "./storage/locks";
export {
  type CheckpointRequest,
  type CloseDatabaseRequest,
  type ExecSqlRequest,
  type ExecStatementRequest,
  type ListTablesRequest,
  type OpenDatabaseRequest,
  type OpenDatabaseResponseData,
  type OutboxAckRequest,
  type OutboxPendingRequest,
  type StorageSizeRequest,
  type WorkerRequest,
  type WorkerResponse,
  type WorkerResponseData,
} from "./storage/worker-protocol";
export {
  attachWorkerHandler,
  createWorkerMessageProcessor,
  type WorkerHostOptions,
  type WorkerPortLike,
} from "./storage/worker";
export {
  WorkerClientError,
  makeWorkerClient,
  type OpenWorkerDatabaseOptions,
  type WorkerDatabaseClient,
  type WorkerLike,
} from "./storage/worker-client";
export {
  INT64_MAX,
  INT64_MIN,
  booleanToSql,
  cloneIndexDefinition,
  cloneRow,
  cloneSqlValue,
  cloneTableSchema,
  encodeTypedIndexKey,
  sqlToBoolean,
  type ColumnDefinition,
  type ColumnType,
  type IndexDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlBoolean,
  type SqlValue,
  type TableSchema,
} from "./schema/types";
export {
  SchemaError,
  integerFromSafeNumber,
  validateColumnValue,
  validatePrimaryKeyValue,
  validateRow,
  validateTableSchema,
} from "./schema/validator";
export {
  SchemaService,
  SchemaServiceLive,
  type SchemaServiceShape,
} from "./schema/service";
export {
  DuplicatePrimaryKeyError,
  IndexAlreadyExistsError,
  IndexNotFoundError,
  RowNotFoundError,
  TableAlreadyExistsError,
  TableNotFoundError,
  TransactionRolledBackError,
  UniqueConstraintError,
  type EngineError,
  type EngineRecoveryError,
} from "./engine/errors";
export {
  BPlusTree,
  type BTreeBound,
  type BTreeEntry,
  type BTreeRangeOptions,
  type KeyComparator,
} from "./engine/btree";
export {
  BTreeTableStore,
  type IndexRangeQuery,
  type PrimaryKeyRangeQuery,
  type RangeColumnBound,
} from "./engine/btree-table-store";
export { TableStore } from "./engine/table-store";
export { DatabaseState } from "./engine/database-state";
export {
  buildSnapshotFromState,
  chooseInactiveSlot,
  executeCheckpoint,
  pickBestCheckpointSlot,
  restoreStateFromSnapshot,
  type AutoCompactionConfig,
  type CheckpointReport,
  type SelectedCheckpoint,
} from "./engine/compaction";
export {
  replayWalFromStorage,
  type RecoveryReport,
  type WalReplayOutcome,
} from "./engine/replay";
export {
  Engine,
  EngineLive,
  makeEngine,
  makeEngineLayer,
  makeEngineWithOptions,
  type EngineOptions,
  type EngineShape,
  type TransactionContext,
} from "./engine/engine";
export {
  type ColumnAssignment,
  type ComparisonOperator,
  type CreateIndexStatement,
  type CreateTableStatement,
  type DeleteStatement,
  type DropIndexStatement,
  type InsertStatement,
  type LogicalOperator,
  type OrderByClause,
  type OrderDirection,
  type QueryStatement,
  type SelectStatement,
  type SqlLiteral,
  type UpdateStatement,
  type WhereExpr,
} from "./query/ast";
export {
  QueryExecutionError,
  SqlLexError,
  SqlParseError,
} from "./query/errors";
export {
  tokenizeSql,
  type SqlToken,
  type TokenKind,
} from "./query/lexer";
export { parseSql } from "./query/parser";
export {
  executeSql,
  executeSqlInTx,
  executeStatement,
  executeStatementInTx,
  type CreateIndexResult,
  type CreateTableResult,
  type DeleteResult,
  type DropIndexResult,
  type InsertResult,
  type QueryResult,
  type SelectResult,
  type SqlExecutionError,
  type StatementExecutionError,
  type UpdateResult,
} from "./query/executor";
export {
  CreateIndexBuilder,
  CreateTableBuilder,
  DeleteBuilder,
  DropIndexBuilder,
  InsertBuilder,
  SelectBuilder,
  UpdateBuilder,
  and,
  blobLit,
  boolLit,
  createIndex,
  createTable,
  deleteFrom,
  dropIndex,
  eq,
  gt,
  gte,
  insertInto,
  intLit,
  isNotNull,
  isNull,
  lit,
  lt,
  lte,
  neq,
  nullLit,
  or,
  realLit,
  selectFrom,
  textLit,
  updateTable,
  type ColumnBuilderOptions,
  type LiteralInput,
} from "./query/builder";
export { OutboxRecordNotFoundError } from "./outbox/errors";
export {
  OUTBOX_TABLE_NAME,
  OUTBOX_TABLE_SCHEMA,
  TOMBSTONES_TABLE_NAME,
  TOMBSTONES_TABLE_SCHEMA,
  type OutboxOperation,
  type OutboxRecord,
  type TombstoneRecord,
} from "./outbox/types";
export {
  Outbox,
  OutboxLive,
  makeOutbox,
  makeOutboxLayer,
  type CaptureOptions,
  type CreateTrackedTableOptions,
  type OutboxInitError,
  type OutboxOptions,
  type OutboxReadError,
  type OutboxShape,
  type OutboxTransactionContext,
} from "./outbox/outbox";
