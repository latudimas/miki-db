import type { RowRecord, SqlBoolean, TableSchema } from "../schema/types";

export const OUTBOX_TABLE_NAME = "_outbox";
export const TOMBSTONES_TABLE_NAME = "_tombstones";

export type OutboxOperation = "INSERT" | "UPDATE" | "DELETE";

export interface OutboxRecord {
  readonly seq: bigint;
  readonly recordId: string;
  readonly txId: bigint;
  readonly tableName: string;
  readonly rowKey: string;
  readonly op: OutboxOperation;
  readonly payload: RowRecord;
  readonly tombstone: SqlBoolean;
  readonly acked: SqlBoolean;
}

export interface TombstoneRecord {
  readonly tombstoneKey: string;
  readonly tableName: string;
  readonly rowKey: string;
  readonly deleted: SqlBoolean;
  readonly version: bigint;
  readonly lastTxId: bigint;
}

export const OUTBOX_TABLE_SCHEMA: TableSchema = {
  name: OUTBOX_TABLE_NAME,
  primaryKey: "seq",
  columns: [
    { name: "seq", type: "INTEGER", nullable: false },
    { name: "record_id", type: "TEXT", nullable: false },
    { name: "tx_id", type: "INTEGER", nullable: false },
    { name: "table_name", type: "TEXT", nullable: false },
    { name: "row_key", type: "TEXT", nullable: false },
    { name: "op", type: "TEXT", nullable: false },
    { name: "payload", type: "BLOB", nullable: false },
    { name: "tombstone", type: "BOOLEAN", nullable: false },
    { name: "acked", type: "BOOLEAN", nullable: false },
  ],
  indexes: ["record_id", "tx_id", "table_name", "acked"],
};

export const TOMBSTONES_TABLE_SCHEMA: TableSchema = {
  name: TOMBSTONES_TABLE_NAME,
  primaryKey: "tombstone_key",
  columns: [
    { name: "tombstone_key", type: "TEXT", nullable: false },
    { name: "table_name", type: "TEXT", nullable: false },
    { name: "row_key", type: "TEXT", nullable: false },
    { name: "deleted", type: "BOOLEAN", nullable: false },
    { name: "version", type: "INTEGER", nullable: false },
    { name: "last_tx_id", type: "INTEGER", nullable: false },
  ],
  indexes: ["table_name", "deleted"],
};
