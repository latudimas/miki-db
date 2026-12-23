import { Data, Effect } from "effect";
import {
  INT64_MAX,
  INT64_MIN,
  cloneSqlValue,
  cloneTableSchema,
  type ColumnDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "./types";

export class SchemaError extends Data.TaggedError("SchemaError")<{
  readonly tableName?: string;
  readonly columnName?: string;
  readonly message: string;
}> {}

export const integerFromSafeNumber = (
  value: number,
): Effect.Effect<bigint, SchemaError> => {
  if (!Number.isSafeInteger(value)) {
    return Effect.fail(
      new SchemaError({
        message: `Expected safe integer for INTEGER column, received ${String(value)}`,
      }),
    );
  }
  return Effect.succeed(BigInt(value));
};

export const validateTableSchema = (
  schema: TableSchema,
): Effect.Effect<TableSchema, SchemaError> => {
  if (schema.name.trim().length === 0) {
    return Effect.fail(
      new SchemaError({
        message: "Table name must be non-empty",
      }),
    );
  }

  if (schema.columns.length === 0) {
    return Effect.fail(
      new SchemaError({
        tableName: schema.name,
        message: "Table schema must declare at least one column",
      }),
    );
  }

  const columnMap = new Map<string, ColumnDefinition>();
  for (const column of schema.columns) {
    if (column.name.trim().length === 0) {
      return Effect.fail(
        new SchemaError({
          tableName: schema.name,
          message: "Column name must be non-empty",
        }),
      );
    }
    if (columnMap.has(column.name)) {
      return Effect.fail(
        new SchemaError({
          tableName: schema.name,
          columnName: column.name,
          message: `Duplicate column name: ${column.name}`,
        }),
      );
    }
    columnMap.set(column.name, column);
  }

  const pkColumn = columnMap.get(schema.primaryKey);
  if (pkColumn === undefined) {
    return Effect.fail(
      new SchemaError({
        tableName: schema.name,
        columnName: schema.primaryKey,
        message: `Primary key column does not exist: ${schema.primaryKey}`,
      }),
    );
  }

  if (pkColumn.nullable) {
    return Effect.fail(
      new SchemaError({
        tableName: schema.name,
        columnName: pkColumn.name,
        message: `Primary key column must be non-nullable: ${pkColumn.name}`,
      }),
    );
  }

  if (pkColumn.type !== "INTEGER" && pkColumn.type !== "TEXT") {
    return Effect.fail(
      new SchemaError({
        tableName: schema.name,
        columnName: pkColumn.name,
        message: `Primary key column must be INTEGER or TEXT, received ${pkColumn.type}`,
      }),
    );
  }

  const seenIndexes = new Set<string>();
  for (const indexColumnName of schema.indexes) {
    const indexColumn = columnMap.get(indexColumnName);
    if (indexColumn === undefined) {
      return Effect.fail(
        new SchemaError({
          tableName: schema.name,
          columnName: indexColumnName,
          message: `Indexed column does not exist: ${indexColumnName}`,
        }),
      );
    }
    if (indexColumn.type === "BLOB") {
      return Effect.fail(
        new SchemaError({
          tableName: schema.name,
          columnName: indexColumnName,
          message: `BLOB column cannot be secondary-indexed: ${indexColumnName}`,
        }),
      );
    }
    if (seenIndexes.has(indexColumnName)) {
      return Effect.fail(
        new SchemaError({
          tableName: schema.name,
          columnName: indexColumnName,
          message: `Duplicate secondary index column: ${indexColumnName}`,
        }),
      );
    }
    seenIndexes.add(indexColumnName);
  }

  return Effect.succeed(cloneTableSchema(schema));
};

export const validateColumnValue = (
  tableName: string,
  column: ColumnDefinition,
  value: SqlValue,
): Effect.Effect<SqlValue, SchemaError> => {
  if (value === null) {
    if (!column.nullable) {
      return Effect.fail(
        new SchemaError({
          tableName,
          columnName: column.name,
          message: `Column ${column.name} is non-nullable`,
        }),
      );
    }
    return Effect.succeed(null);
  }

  switch (column.type) {
    case "INTEGER": {
      if (typeof value !== "bigint") {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires bigint for INTEGER`,
          }),
        );
      }
      if (value < INT64_MIN || value > INT64_MAX) {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} bigint exceeds signed 64-bit INTEGER bounds`,
          }),
        );
      }
      return Effect.succeed(value);
    }
    case "TEXT": {
      if (typeof value !== "string") {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires string for TEXT`,
          }),
        );
      }
      return Effect.succeed(value);
    }
    case "REAL": {
      if (typeof value !== "number" || !Number.isFinite(value)) {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires finite number for REAL`,
          }),
        );
      }
      return Effect.succeed(value);
    }
    case "BLOB": {
      if (!(value instanceof Uint8Array)) {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires Uint8Array for BLOB`,
          }),
        );
      }
      return Effect.succeed(cloneSqlValue(value));
    }
    case "BOOLEAN": {
      if (value !== 0 && value !== 1) {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires 0 or 1 for BOOLEAN`,
          }),
        );
      }
      return Effect.succeed(value);
    }
  }
};

export const validatePrimaryKeyValue = (
  schema: TableSchema,
  primaryKey: PrimaryKeyValue,
): Effect.Effect<PrimaryKeyValue, SchemaError> => {
  const pkColumn = schema.columns.find((col) => col.name === schema.primaryKey);
  if (pkColumn === undefined) {
    return Effect.fail(
      new SchemaError({
        tableName: schema.name,
        columnName: schema.primaryKey,
        message: `Primary key column does not exist: ${schema.primaryKey}`,
      }),
    );
  }
  return validateColumnValue(schema.name, pkColumn, primaryKey).pipe(
    Effect.map((validated) => validated as PrimaryKeyValue),
  );
};

export const validateRow = (
  schema: TableSchema,
  row: RowRecord,
): Effect.Effect<RowRecord, SchemaError> =>
  Effect.gen(function* () {
    const knownColumns = new Set(schema.columns.map((column) => column.name));
    for (const key of Object.keys(row)) {
      if (!knownColumns.has(key)) {
        return yield* Effect.fail(
          new SchemaError({
            tableName: schema.name,
            columnName: key,
            message: `Unknown column ${key} for table ${schema.name}`,
          }),
        );
      }
    }

    const validatedRow: RowRecord = {};
    for (const column of schema.columns) {
      const rawValue = keyPresent(row, column.name) ? row[column.name]! : null;
      validatedRow[column.name] = yield* validateColumnValue(
        schema.name,
        column,
        rawValue,
      );
    }

    return validatedRow;
  });

const keyPresent = (record: RowRecord, key: string): boolean =>
  Object.prototype.hasOwnProperty.call(record, key) &&
  record[key] !== undefined;
