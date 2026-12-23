// deprecated
import { Effect } from "effect";
import {
  cloneRow,
  cloneTableSchema,
  encodeTypedIndexKey,
  type ColumnDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import {
  SchemaError,
  validateColumnValue,
  validatePrimaryKeyValue,
  validateRow,
} from "../schema/validator";
import {
  DuplicatePrimaryKeyError,
  IndexNotFoundError,
  RowNotFoundError,
} from "./errors";

export class TableStore {
  readonly schema: TableSchema;
  private readonly columnByName: Map<string, ColumnDefinition>;
  private readonly pkColumn: ColumnDefinition;
  private readonly rows: Map<string, RowRecord>;
  private readonly secondaryIndexes: Map<string, Map<string, Set<string>>>;

  constructor(
    schema: TableSchema,
    initialRows?: Map<string, RowRecord>,
    initialIndexes?: Map<string, Map<string, Set<string>>>,
  ) {
    this.schema = cloneTableSchema(schema);
    this.columnByName = new Map();
    for (const column of this.schema.columns) {
      this.columnByName.set(column.name, column);
    }
    const pkColumn = this.columnByName.get(this.schema.primaryKey);
    if (pkColumn === undefined) {
      throw new SchemaError({
        tableName: this.schema.name,
        columnName: this.schema.primaryKey,
        message: `Missing primary key column: ${this.schema.primaryKey}`,
      });
    }
    this.pkColumn = pkColumn;
    this.rows = initialRows ?? new Map();
    if (initialIndexes !== undefined) {
      this.secondaryIndexes = initialIndexes;
    } else {
      this.secondaryIndexes = new Map();
      for (const indexColumn of this.schema.indexes) {
        this.secondaryIndexes.set(indexColumn, new Map());
      }
    }
  }

  insert(
    row: RowRecord,
  ): Effect.Effect<RowRecord, SchemaError | DuplicatePrimaryKeyError> {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateRow(this.schema, row);
      const pkValue = validated[this.schema.primaryKey] as PrimaryKeyValue;
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, pkValue);

      if (this.rows.has(pkKey)) {
        return yield* Effect.fail(
          new DuplicatePrimaryKeyError({
            tableName: this.schema.name,
            primaryKey: pkValue,
          }),
        );
      }

      this.rows.set(pkKey, validated);
      this.addRowToIndexes(pkKey, validated);
      return cloneRow(validated);
    });
  }

  update(
    row: RowRecord,
  ): Effect.Effect<RowRecord, SchemaError | RowNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateRow(this.schema, row);
      const pkValue = validated[this.schema.primaryKey] as PrimaryKeyValue;
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, pkValue);
      const existing = this.rows.get(pkKey);

      if (existing === undefined) {
        return yield* Effect.fail(
          new RowNotFoundError({
            tableName: this.schema.name,
            primaryKey: pkValue,
          }),
        );
      }

      this.removeRowFromIndexes(pkKey, existing);
      this.rows.set(pkKey, validated);
      this.addRowToIndexes(pkKey, validated);
      return cloneRow(validated);
    });
  }

  delete(
    primaryKey: PrimaryKeyValue,
  ): Effect.Effect<RowRecord, SchemaError | RowNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      const validatedPk = yield* validatePrimaryKeyValue(
        this.schema,
        primaryKey,
      );
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, validatedPk);
      const existing = this.rows.get(pkKey);

      if (existing === undefined) {
        return yield* Effect.fail(
          new RowNotFoundError({
            tableName: this.schema.name,
            primaryKey: validatedPk,
          }),
        );
      }

      this.rows.delete(pkKey);
      this.removeRowFromIndexes(pkKey, existing);
      return cloneRow(existing);
    });
  }

  getByPrimaryKey(
    primaryKey: PrimaryKeyValue,
  ): Effect.Effect<RowRecord | undefined, SchemaError> {
    return Effect.gen({ self: this }, function* () {
      const validatedPk = yield* validatePrimaryKeyValue(
        this.schema,
        primaryKey,
      );
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, validatedPk);
      const row = this.rows.get(pkKey);
      return row === undefined ? undefined : cloneRow(row);
    });
  }

  findByIndex(
    columnName: string,
    value: SqlValue,
  ): Effect.Effect<ReadonlyArray<RowRecord>, SchemaError | IndexNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      const bucketMap = this.secondaryIndexes.get(columnName);
      const column = this.columnByName.get(columnName);
      if (bucketMap === undefined || column === undefined) {
        return yield* Effect.fail(
          new IndexNotFoundError({
            tableName: this.schema.name,
            columnName,
          }),
        );
      }

      const validatedValue = yield* validateColumnValue(
        this.schema.name,
        column,
        value,
      );
      const indexKey = encodeTypedIndexKey(column.type, validatedValue);
      const pkSet = bucketMap.get(indexKey);
      if (pkSet === undefined) {
        return [];
      }

      const matches: Array<RowRecord> = [];
      for (const pkKey of pkSet) {
        const row = this.rows.get(pkKey);
        if (row !== undefined) {
          matches.push(cloneRow(row));
        }
      }
      return matches;
    });
  }

  scanAll(): ReadonlyArray<RowRecord> {
    const allRows: Array<RowRecord> = [];
    for (const row of this.rows.values()) {
      allRows.push(cloneRow(row));
    }
    return allRows;
  }

  count(): number {
    return this.rows.size;
  }

  clone(): TableStore {
    const clonedRows = new Map<string, RowRecord>();
    for (const [pkKey, row] of this.rows.entries()) {
      clonedRows.set(pkKey, cloneRow(row));
    }

    const clonedIndexes = new Map<string, Map<string, Set<string>>>();
    for (const [columnName, bucketMap] of this.secondaryIndexes.entries()) {
      const clonedBuckets = new Map<string, Set<string>>();
      for (const [indexKey, pkSet] of bucketMap.entries()) {
        clonedBuckets.set(indexKey, new Set(pkSet));
      }
      clonedIndexes.set(columnName, clonedBuckets);
    }

    return new TableStore(this.schema, clonedRows, clonedIndexes);
  }

  private addRowToIndexes(pkKey: string, row: RowRecord): void {
    for (const [columnName, bucketMap] of this.secondaryIndexes.entries()) {
      const column = this.columnByName.get(columnName)!;
      const indexKey = encodeTypedIndexKey(column.type, row[columnName]!);
      let pkSet = bucketMap.get(indexKey);
      if (pkSet === undefined) {
        pkSet = new Set();
        bucketMap.set(indexKey, pkSet);
      }
      pkSet.add(pkKey);
    }
  }

  private removeRowFromIndexes(pkKey: string, row: RowRecord): void {
    for (const [columnName, bucketMap] of this.secondaryIndexes.entries()) {
      const column = this.columnByName.get(columnName)!;
      const indexKey = encodeTypedIndexKey(column.type, row[columnName]!);
      const pkSet = bucketMap.get(indexKey);
      if (pkSet !== undefined) {
        pkSet.delete(pkKey);
        if (pkSet.size === 0) {
          bucketMap.delete(indexKey);
        }
      }
    }
  }
}
