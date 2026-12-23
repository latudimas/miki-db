import { Effect } from "effect";
import {
  Engine,
  type EngineShape,
  type TransactionContext,
} from "../engine/engine";
import type {
  DuplicatePrimaryKeyError,
  IndexNotFoundError,
  RowNotFoundError,
  TableAlreadyExistsError,
  TableNotFoundError,
} from "../engine/errors";
import {
  cloneRow,
  cloneSqlValue,
  type ColumnDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import { SchemaError, validateColumnValue } from "../schema/validator";
import type { StorageError } from "../storage/adapter";
import type {
  ComparisonOperator,
  CreateTableStatement,
  DeleteStatement,
  InsertStatement,
  QueryStatement,
  SelectStatement,
  SqlLiteral,
  UpdateStatement,
  WhereExpr,
} from "./ast";
import {
  QueryExecutionError,
  type SqlLexError,
  type SqlParseError,
} from "./errors";
import { parseSql } from "./parser";

export interface CreateTableResult {
  readonly kind: "CREATE_TABLE";
  readonly schema: TableSchema;
}

export interface InsertResult {
  readonly kind: "INSERT";
  readonly row: RowRecord;
}

export interface UpdateResult {
  readonly kind: "UPDATE";
  readonly rows: ReadonlyArray<RowRecord>;
  readonly affectedCount: number;
}

export interface DeleteResult {
  readonly kind: "DELETE";
  readonly rows: ReadonlyArray<RowRecord>;
  readonly affectedCount: number;
}

export interface SelectResult {
  readonly kind: "SELECT";
  readonly rows: ReadonlyArray<RowRecord>;
  readonly usedIndex: string | null;
}

export type QueryResult =
  | CreateTableResult
  | InsertResult
  | UpdateResult
  | DeleteResult
  | SelectResult;

export type StatementExecutionError =
  | QueryExecutionError
  | SchemaError
  | StorageError
  | TableAlreadyExistsError
  | TableNotFoundError
  | DuplicatePrimaryKeyError
  | RowNotFoundError
  | IndexNotFoundError;

export type SqlExecutionError =
  | StatementExecutionError
  | SqlLexError
  | SqlParseError;

type ReadableEngine = Pick<
  EngineShape | TransactionContext,
  "getTableSchema" | "getByPrimaryKey" | "findByIndex" | "scanAll"
>;

const findColumn = (
  schema: TableSchema,
  columnName: string,
): Effect.Effect<ColumnDefinition, QueryExecutionError> => {
  const column = schema.columns.find((col) => col.name === columnName);
  if (column === undefined) {
    return Effect.fail(
      new QueryExecutionError({
        message: `Unknown column '${columnName}' in table '${schema.name}'`,
      }),
    );
  }
  return Effect.succeed(column);
};

const resolveLiteralForColumn = (
  tableName: string,
  column: ColumnDefinition,
  literal: SqlLiteral,
): Effect.Effect<SqlValue, SchemaError> => {
  if (literal.kind === "NULL") {
    return validateColumnValue(tableName, column, null);
  }

  switch (column.type) {
    case "INTEGER": {
      if (literal.kind !== "INTEGER") {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires INTEGER literal, received ${literal.kind}`,
          }),
        );
      }
      return validateColumnValue(tableName, column, literal.value);
    }
    case "BOOLEAN": {
      if (literal.kind === "BOOLEAN") {
        return validateColumnValue(tableName, column, literal.value);
      }
      if (literal.kind === "INTEGER") {
        if (literal.value === 0n) {
          return Effect.succeed(0);
        }
        if (literal.value === 1n) {
          return Effect.succeed(1);
        }
      }
      return Effect.fail(
        new SchemaError({
          tableName,
          columnName: column.name,
          message: `Column ${column.name} requires BOOLEAN (0 or 1), received ${literal.kind}`,
        }),
      );
    }
    case "REAL": {
      if (literal.kind === "REAL") {
        return validateColumnValue(tableName, column, literal.value);
      }
      if (literal.kind === "INTEGER") {
        return validateColumnValue(tableName, column, Number(literal.value));
      }
      return Effect.fail(
        new SchemaError({
          tableName,
          columnName: column.name,
          message: `Column ${column.name} requires REAL literal, received ${literal.kind}`,
        }),
      );
    }
    case "TEXT": {
      if (literal.kind !== "TEXT") {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires TEXT literal, received ${literal.kind}`,
          }),
        );
      }
      return validateColumnValue(tableName, column, literal.value);
    }
    case "BLOB": {
      if (literal.kind !== "BLOB") {
        return Effect.fail(
          new SchemaError({
            tableName,
            columnName: column.name,
            message: `Column ${column.name} requires BLOB literal, received ${literal.kind}`,
          }),
        );
      }
      return validateColumnValue(tableName, column, literal.value);
    }
  }
};

const compareBytes = (left: Uint8Array, right: Uint8Array): number => {
  const minLen = Math.min(left.byteLength, right.byteLength);
  for (let index = 0; index < minLen; index += 1) {
    const diff = left[index]! - right[index]!;
    if (diff !== 0) {
      return diff;
    }
  }
  return left.byteLength - right.byteLength;
};

const compareNonNullValues = (left: SqlValue, right: SqlValue): number => {
  if (typeof left === "bigint" && typeof right === "bigint") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "string" && typeof right === "string") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "number") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return compareBytes(left, right);
  }
  return 0;
};

const applyComparison = (
  operator: ComparisonOperator,
  ordering: number,
): boolean => {
  switch (operator) {
    case "=":
      return ordering === 0;
    case "!=":
      return ordering !== 0;
    case "<":
      return ordering < 0;
    case ">":
      return ordering > 0;
    case "<=":
      return ordering <= 0;
    case ">=":
      return ordering >= 0;
  }
};

const evaluateWhere = (
  schema: TableSchema,
  row: RowRecord,
  expr: WhereExpr,
): Effect.Effect<boolean, QueryExecutionError | SchemaError> => {
  switch (expr.kind) {
    case "IS_NULL":
      return Effect.gen(function* () {
        yield* findColumn(schema, expr.column);
        const value = row[expr.column] ?? null;
        return expr.negated ? value !== null : value === null;
      });
    case "COMPARE":
      return Effect.gen(function* () {
        const column = yield* findColumn(schema, expr.column);
        if (expr.value.kind === "NULL") {
          return false;
        }
        const rowValue = row[expr.column] ?? null;
        if (rowValue === null) {
          return false;
        }
        const expectedValue = yield* resolveLiteralForColumn(
          schema.name,
          column,
          expr.value,
        );
        const ordering = compareNonNullValues(rowValue, expectedValue);
        return applyComparison(expr.operator, ordering);
      });
    case "LOGICAL":
      return Effect.gen(function* () {
        const leftMatch = yield* evaluateWhere(schema, row, expr.left);
        if (expr.operator === "AND") {
          if (!leftMatch) {
            return false;
          }
          return yield* evaluateWhere(schema, row, expr.right);
        }
        if (leftMatch) {
          return true;
        }
        return yield* evaluateWhere(schema, row, expr.right);
      });
  }
};

const collectConjunctiveEqualities = (
  expr: WhereExpr | null,
): ReadonlyArray<{ readonly column: string; readonly value: SqlLiteral }> => {
  if (expr === null) {
    return [];
  }
  if (expr.kind === "COMPARE") {
    if (expr.operator === "=" && expr.value.kind !== "NULL") {
      return [{ column: expr.column, value: expr.value }];
    }
    return [];
  }
  if (expr.kind === "LOGICAL" && expr.operator === "AND") {
    return [
      ...collectConjunctiveEqualities(expr.left),
      ...collectConjunctiveEqualities(expr.right),
    ];
  }
  return [];
};

const selectCandidateRows = (
  reader: ReadableEngine,
  schema: TableSchema,
  where: WhereExpr | null,
): Effect.Effect<
  {
    readonly rows: ReadonlyArray<RowRecord>;
    readonly usedIndex: string | null;
  },
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const equalities = collectConjunctiveEqualities(where);

    const pkEquality = equalities.find(
      (clause) => clause.column === schema.primaryKey,
    );
    if (pkEquality !== undefined) {
      const pkColumn = yield* findColumn(schema, schema.primaryKey);
      const pkValue = (yield* resolveLiteralForColumn(
        schema.name,
        pkColumn,
        pkEquality.value,
      )) as PrimaryKeyValue;
      const found = yield* reader.getByPrimaryKey(schema.name, pkValue);
      return {
        rows: found === undefined ? [] : [found],
        usedIndex: schema.primaryKey,
      };
    }

    const indexSet = new Set(schema.indexes);
    const secondaryEquality = equalities.find((clause) =>
      indexSet.has(clause.column),
    );
    if (secondaryEquality !== undefined) {
      const indexColumn = yield* findColumn(schema, secondaryEquality.column);
      const indexValue = yield* resolveLiteralForColumn(
        schema.name,
        indexColumn,
        secondaryEquality.value,
      );
      const rows = yield* reader.findByIndex(
        schema.name,
        secondaryEquality.column,
        indexValue,
      );
      return {
        rows,
        usedIndex: secondaryEquality.column,
      };
    }

    const rows = yield* reader.scanAll(schema.name);
    return {
      rows,
      usedIndex: null,
    };
  });

const filterMatchingRows = (
  reader: ReadableEngine,
  schema: TableSchema,
  where: WhereExpr | null,
): Effect.Effect<
  {
    readonly rows: ReadonlyArray<RowRecord>;
    readonly usedIndex: string | null;
  },
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const candidates = yield* selectCandidateRows(reader, schema, where);
    if (where === null) {
      return candidates;
    }

    const matched: Array<RowRecord> = [];
    for (const row of candidates.rows) {
      const keep = yield* evaluateWhere(schema, row, where);
      if (keep) {
        matched.push(row);
      }
    }

    return {
      rows: matched,
      usedIndex: candidates.usedIndex,
    };
  });

const executeCreateTableInTx = (
  tx: TransactionContext,
  statement: CreateTableStatement,
): Effect.Effect<CreateTableResult, SchemaError | TableAlreadyExistsError> =>
  Effect.map(tx.createTable(statement.schema), (schema) => ({
    kind: "CREATE_TABLE" as const,
    schema,
  }));

const executeInsertInTx = (
  tx: TransactionContext,
  statement: InsertStatement,
): Effect.Effect<
  InsertResult,
  QueryExecutionError | SchemaError | TableNotFoundError | DuplicatePrimaryKeyError
> =>
  Effect.gen(function* () {
    if (statement.columns.length !== statement.values.length) {
      return yield* Effect.fail(
        new QueryExecutionError({
          message: `INSERT column count (${statement.columns.length}) does not match values count (${statement.values.length})`,
        }),
      );
    }

    const schema = yield* tx.getTableSchema(statement.table);
    const row: RowRecord = {};
    const seen = new Set<string>();

    for (let index = 0; index < statement.columns.length; index += 1) {
      const columnName = statement.columns[index]!;
      const literal = statement.values[index]!;
      if (seen.has(columnName)) {
        return yield* Effect.fail(
          new QueryExecutionError({
            message: `Duplicate column '${columnName}' in INSERT statement`,
          }),
        );
      }
      seen.add(columnName);
      const column = yield* findColumn(schema, columnName);
      row[columnName] = yield* resolveLiteralForColumn(
        schema.name,
        column,
        literal,
      );
    }

    const inserted = yield* tx.insert(statement.table, row);
    return {
      kind: "INSERT" as const,
      row: inserted,
    };
  });

const executeUpdateInTx = (
  tx: TransactionContext,
  statement: UpdateStatement,
): Effect.Effect<
  UpdateResult,
  | QueryExecutionError
  | SchemaError
  | TableNotFoundError
  | DuplicatePrimaryKeyError
  | RowNotFoundError
  | IndexNotFoundError
> =>
  Effect.gen(function* () {
    if (statement.assignments.length === 0) {
      return yield* Effect.fail(
        new QueryExecutionError({
          message: "UPDATE statement must specify at least one assignment",
        }),
      );
    }

    const schema = yield* tx.getTableSchema(statement.table);
    const resolvedAssignments: Array<{
      readonly column: string;
      readonly value: SqlValue;
    }> = [];

    for (const assignment of statement.assignments) {
      const column = yield* findColumn(schema, assignment.column);
      const value = yield* resolveLiteralForColumn(
        schema.name,
        column,
        assignment.value,
      );
      resolvedAssignments.push({
        column: assignment.column,
        value,
      });
    }

    const { rows: matched } = yield* filterMatchingRows(
      tx,
      schema,
      statement.where,
    );

    const updatedRows: Array<RowRecord> = [];
    for (const existing of matched) {
      const oldPk = existing[schema.primaryKey] as PrimaryKeyValue;
      const nextRow = cloneRow(existing);
      for (const assignment of resolvedAssignments) {
        nextRow[assignment.column] = cloneSqlValue(assignment.value);
      }
      const newPk = nextRow[schema.primaryKey] as PrimaryKeyValue;

      if (newPk !== oldPk) {
        yield* tx.delete(statement.table, oldPk);
        const inserted = yield* tx.insert(statement.table, nextRow);
        updatedRows.push(inserted);
      } else {
        const updated = yield* tx.update(statement.table, nextRow);
        updatedRows.push(updated);
      }
    }

    return {
      kind: "UPDATE" as const,
      rows: updatedRows,
      affectedCount: updatedRows.length,
    };
  });

const executeDeleteInTx = (
  tx: TransactionContext,
  statement: DeleteStatement,
): Effect.Effect<
  DeleteResult,
  | QueryExecutionError
  | SchemaError
  | TableNotFoundError
  | RowNotFoundError
  | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const schema = yield* tx.getTableSchema(statement.table);
    const { rows: matched } = yield* filterMatchingRows(
      tx,
      schema,
      statement.where,
    );

    const deletedRows: Array<RowRecord> = [];
    for (const existing of matched) {
      const pk = existing[schema.primaryKey] as PrimaryKeyValue;
      const deleted = yield* tx.delete(statement.table, pk);
      deletedRows.push(deleted);
    }

    return {
      kind: "DELETE" as const,
      rows: deletedRows,
      affectedCount: deletedRows.length,
    };
  });

const executeSelectWithReader = (
  reader: ReadableEngine,
  statement: SelectStatement,
): Effect.Effect<
  SelectResult,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const schema = yield* reader.getTableSchema(statement.table);

    if (statement.columns !== "*") {
      for (const colName of statement.columns) {
        yield* findColumn(schema, colName);
      }
    }

    for (const orderClause of statement.orderBy) {
      yield* findColumn(schema, orderClause.column);
    }

    if (
      statement.limit !== null &&
      (!Number.isSafeInteger(statement.limit) || statement.limit < 0)
    ) {
      return yield* Effect.fail(
        new QueryExecutionError({
          message: `Invalid LIMIT value: ${statement.limit}`,
        }),
      );
    }

    if (
      statement.offset !== null &&
      (!Number.isSafeInteger(statement.offset) || statement.offset < 0)
    ) {
      return yield* Effect.fail(
        new QueryExecutionError({
          message: `Invalid OFFSET value: ${statement.offset}`,
        }),
      );
    }

    const { rows: filtered, usedIndex } = yield* filterMatchingRows(
      reader,
      schema,
      statement.where,
    );

    const sorted = [...filtered];
    if (statement.orderBy.length > 0) {
      sorted.sort((leftRow, rightRow) => {
        for (const clause of statement.orderBy) {
          const leftVal = leftRow[clause.column] ?? null;
          const rightVal = rightRow[clause.column] ?? null;
          let comparison = 0;
          if (leftVal === null && rightVal === null) {
            comparison = 0;
          } else if (leftVal === null) {
            comparison = -1;
          } else if (rightVal === null) {
            comparison = 1;
          } else {
            comparison = compareNonNullValues(leftVal, rightVal);
          }
          if (comparison !== 0) {
            return clause.direction === "ASC" ? comparison : -comparison;
          }
        }
        return 0;
      });
    }

    const startOffset = statement.offset ?? 0;
    const sliced =
      statement.limit === null
        ? sorted.slice(startOffset)
        : sorted.slice(startOffset, startOffset + statement.limit);

    const projected =
      statement.columns === "*"
        ? sliced.map(cloneRow)
        : sliced.map((row) => {
            const projection: RowRecord = {};
            for (const colName of statement.columns as ReadonlyArray<string>) {
              projection[colName] = cloneSqlValue(row[colName] ?? null);
            }
            return projection;
          });

    return {
      kind: "SELECT" as const,
      rows: projected,
      usedIndex,
    };
  });

export const executeStatementInTx = (
  tx: TransactionContext,
  statement: QueryStatement,
): Effect.Effect<QueryResult, Exclude<StatementExecutionError, StorageError>> => {
  switch (statement.kind) {
    case "CREATE_TABLE":
      return executeCreateTableInTx(tx, statement);
    case "INSERT":
      return executeInsertInTx(tx, statement);
    case "UPDATE":
      return executeUpdateInTx(tx, statement);
    case "DELETE":
      return executeDeleteInTx(tx, statement);
    case "SELECT":
      return executeSelectWithReader(tx, statement);
  }
};

export const executeStatement = (
  statement: QueryStatement,
): Effect.Effect<QueryResult, StatementExecutionError, Engine> =>
  Effect.gen(function* () {
    const engine = yield* Engine;
    if (statement.kind === "SELECT") {
      return yield* executeSelectWithReader(engine, statement);
    }
    return yield* engine.transaction((tx) =>
      executeStatementInTx(tx, statement),
    );
  });

export const executeSql = (
  sql: string,
): Effect.Effect<QueryResult, SqlExecutionError, Engine> =>
  Effect.gen(function* () {
    const statement = yield* parseSql(sql);
    return yield* executeStatement(statement);
  });

export const executeSqlInTx = (
  tx: TransactionContext,
  sql: string,
): Effect.Effect<
  QueryResult,
  Exclude<StatementExecutionError, StorageError> | SqlLexError | SqlParseError
> =>
  Effect.gen(function* () {
    const statement = yield* parseSql(sql);
    return yield* executeStatementInTx(tx, statement);
  });
