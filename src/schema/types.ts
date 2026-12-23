export type ColumnType = "INTEGER" | "TEXT" | "REAL" | "BLOB" | "BOOLEAN";

export type SqlBoolean = 0 | 1;

export type SqlValue =
  | bigint
  | string
  | number
  | Uint8Array
  | SqlBoolean
  | null;

export type PrimaryKeyValue = bigint | string;

export type RowRecord = Record<string, SqlValue>;

export interface ColumnDefinition {
  readonly name: string;
  readonly type: ColumnType;
  readonly nullable: boolean;
}

export interface TableSchema {
  readonly name: string;
  readonly primaryKey: string;
  readonly columns: ReadonlyArray<ColumnDefinition>;
  readonly indexes: ReadonlyArray<string>;
}

export interface IndexDefinition {
  readonly name: string;
  readonly columns: ReadonlyArray<string>;
  readonly unique: boolean;
}

export const INT64_MIN = -9223372036854775808n;
export const INT64_MAX = 9223372036854775807n;

export const booleanToSql = (value: boolean): SqlBoolean => (value ? 1 : 0);

export const sqlToBoolean = (value: SqlBoolean): boolean => value === 1;

export const encodeTypedIndexKey = (
  columnType: ColumnType,
  value: SqlValue,
): string => {
  if (value === null) {
    return "N";
  }
  switch (columnType) {
    case "INTEGER":
      return `I:${(value as bigint).toString()}`;
    case "TEXT":
      return `T:${value as string}`;
    case "REAL": {
      const numeric = value as number;
      const normalized = Object.is(numeric, -0) ? 0 : numeric;
      return `R:${normalized.toString()}`;
    }
    case "BOOLEAN":
      return `B:${value as SqlBoolean}`;
    case "BLOB":
      return `X:${Array.from(value as Uint8Array)
        .map((byte) => byte.toString(16).padStart(2, "0"))
        .join("")}`;
  }
};

export const cloneSqlValue = (value: SqlValue): SqlValue =>
  value instanceof Uint8Array ? value.slice() : value;

export const cloneRow = (row: RowRecord): RowRecord => {
  const copy: RowRecord = {};
  for (const [key, value] of Object.entries(row)) {
    copy[key] = cloneSqlValue(value);
  }
  return copy;
};

export const cloneTableSchema = (schema: TableSchema): TableSchema => ({
  name: schema.name,
  primaryKey: schema.primaryKey,
  columns: schema.columns.map((column) => ({
    name: column.name,
    type: column.type,
    nullable: column.nullable,
  })),
  indexes: [...schema.indexes],
});

export const cloneIndexDefinition = (
  definition: IndexDefinition,
): IndexDefinition => ({
  name: definition.name,
  columns: [...definition.columns],
  unique: definition.unique,
});
