import { Effect } from "effect";
import type { RangeColumnBound } from "../engine/btree-table-store";
import {
  Engine,
  type EngineShape,
  type TransactionContext,
} from "../engine/engine";
import type {
  DuplicatePrimaryKeyError,
  IndexAlreadyExistsError,
  IndexNotFoundError,
  RowNotFoundError,
  TableAlreadyExistsError,
  TableNotFoundError,
  UniqueConstraintError,
} from "../engine/errors";
import {
  cloneRow,
  cloneSqlValue,
  type ColumnDefinition,
  type IndexDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import { SchemaError, validateColumnValue } from "../schema/validator";
import type { StorageError } from "../storage/adapter";
import type {
  ComparisonOperator,
  CreateIndexStatement,
  CreateTableStatement,
  DeleteStatement,
  DropIndexStatement,
  InsertStatement,
  OrderByClause,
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

export interface CreateIndexResult {
  readonly kind: "CREATE_INDEX";
  readonly table: string;
  readonly index: IndexDefinition;
}

export interface DropIndexResult {
  readonly kind: "DROP_INDEX";
  readonly indexName: string;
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
  | CreateIndexResult
  | DropIndexResult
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
  | IndexNotFoundError
  | IndexAlreadyExistsError
  | UniqueConstraintError;

export type SqlExecutionError =
  | StatementExecutionError
  | SqlLexError
  | SqlParseError;

type ReadableEngine = Pick<
  EngineShape | TransactionContext,
  | "getTableSchema"
  | "getByPrimaryKey"
  | "findByIndex"
  | "scanIndexRange"
  | "scanPrimaryKeyRange"
  | "listIndexes"
  | "scanAll"
>;

interface ColumnPredicateConstraints {
  equalities: Array<SqlLiteral>;
  lowers: Array<{ readonly value: SqlLiteral; readonly inclusive: boolean }>;
  uppers: Array<{ readonly value: SqlLiteral; readonly inclusive: boolean }>;
}

interface ResolvedRangeBounds {
  readonly lower?: RangeColumnBound;
  readonly upper?: RangeColumnBound;
  readonly impossible: boolean;
}

interface PlannedScan {
  readonly rows: ReadonlyArray<RowRecord>;
  readonly usedIndex: string | null;
  readonly orderSatisfied: boolean;
}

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

const collectConjunctivePredicates = (
  expr: WhereExpr | null,
): {
  readonly byColumn: Map<string, ColumnPredicateConstraints>;
  readonly hasResidualNonIndexClauses: boolean;
} => {
  const byColumn = new Map<string, ColumnPredicateConstraints>();
  let hasResidual = false;

  const getBucket = (column: string): ColumnPredicateConstraints => {
    let bucket = byColumn.get(column);
    if (bucket === undefined) {
      bucket = { equalities: [], lowers: [], uppers: [] };
      byColumn.set(column, bucket);
    }
    return bucket;
  };

  const visit = (node: WhereExpr): void => {
    if (node.kind === "LOGICAL") {
      if (node.operator === "AND") {
        visit(node.left);
        visit(node.right);
      } else {
        hasResidual = true;
      }
      return;
    }
    if (node.kind === "IS_NULL") {
      hasResidual = true;
      return;
    }
    if (node.value.kind === "NULL") {
      hasResidual = true;
      return;
    }

    const bucket = getBucket(node.column);
    switch (node.operator) {
      case "=":
        bucket.equalities.push(node.value);
        break;
      case ">":
        bucket.lowers.push({ value: node.value, inclusive: false });
        break;
      case ">=":
        bucket.lowers.push({ value: node.value, inclusive: true });
        break;
      case "<":
        bucket.uppers.push({ value: node.value, inclusive: false });
        break;
      case "<=":
        bucket.uppers.push({ value: node.value, inclusive: true });
        break;
      case "!=":
        hasResidual = true;
        break;
    }
  };

  if (expr !== null) {
    visit(expr);
  }

  return { byColumn, hasResidualNonIndexClauses: hasResidual };
};

const resolveTightestRangeBounds = (
  tableName: string,
  column: ColumnDefinition,
  constraints: ColumnPredicateConstraints,
): Effect.Effect<ResolvedRangeBounds, SchemaError> =>
  Effect.gen(function* () {
    let lower: RangeColumnBound | undefined;
    for (const rawLower of constraints.lowers) {
      const val = yield* resolveLiteralForColumn(
        tableName,
        column,
        rawLower.value,
      );
      if (lower === undefined) {
        lower = { value: val, inclusive: rawLower.inclusive };
      } else {
        const cmp = compareNonNullValues(val, lower.value);
        if (cmp > 0 || (cmp === 0 && !rawLower.inclusive)) {
          lower = { value: val, inclusive: rawLower.inclusive };
        }
      }
    }

    let upper: RangeColumnBound | undefined;
    for (const rawUpper of constraints.uppers) {
      const val = yield* resolveLiteralForColumn(
        tableName,
        column,
        rawUpper.value,
      );
      if (upper === undefined) {
        upper = { value: val, inclusive: rawUpper.inclusive };
      } else {
        const cmp = compareNonNullValues(val, upper.value);
        if (cmp < 0 || (cmp === 0 && !rawUpper.inclusive)) {
          upper = { value: val, inclusive: rawUpper.inclusive };
        }
      }
    }

    if (lower !== undefined && upper !== undefined) {
      const cmp = compareNonNullValues(lower.value, upper.value);
      if (cmp > 0 || (cmp === 0 && (!lower.inclusive || !upper.inclusive))) {
        return { impossible: true };
      }
    }

    return {
      ...(lower !== undefined ? { lower } : {}),
      ...(upper !== undefined ? { upper } : {}),
      impossible: false,
    };
  });

const checkIndexOrderMatch = (
  indexColumns: ReadonlyArray<string>,
  prefixEqCount: number,
  orderBy: ReadonlyArray<OrderByClause>,
): { readonly matches: boolean; readonly reverse: boolean } => {
  if (orderBy.length === 0) {
    return { matches: false, reverse: false };
  }
  const remainingCols = indexColumns.slice(prefixEqCount);
  if (orderBy.length > remainingCols.length) {
    return { matches: false, reverse: false };
  }
  const direction = orderBy[0]!.direction;
  for (let i = 0; i < orderBy.length; i += 1) {
    if (orderBy[i]!.column !== remainingCols[i]) {
      return { matches: false, reverse: false };
    }
    if (orderBy[i]!.direction !== direction) {
      return { matches: false, reverse: false };
    }
  }
  return { matches: true, reverse: direction === "DESC" };
};

const planAndScanCandidates = (
  reader: ReadableEngine,
  schema: TableSchema,
  where: WhereExpr | null,
  orderBy: ReadonlyArray<OrderByClause>,
  pushdownLimit: number | null,
): Effect.Effect<
  PlannedScan,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const { byColumn, hasResidualNonIndexClauses } =
      collectConjunctivePredicates(where);

    const pkConstraints = byColumn.get(schema.primaryKey);
    if (pkConstraints !== undefined && pkConstraints.equalities.length > 0) {
      const pkColumn = yield* findColumn(schema, schema.primaryKey);
      const pkValue = (yield* resolveLiteralForColumn(
        schema.name,
        pkColumn,
        pkConstraints.equalities[0]!,
      )) as PrimaryKeyValue;
      const found = yield* reader.getByPrimaryKey(schema.name, pkValue);
      return {
        rows: found === undefined ? [] : [found],
        usedIndex: schema.primaryKey,
        orderSatisfied: true,
      };
    }

    const secondaryIndexes = yield* reader.listIndexes(schema.name);

    interface CandidatePlan {
      readonly score: number;
      readonly isPrimaryKey: boolean;
      readonly indexName: string;
      readonly columns: ReadonlyArray<string>;
      readonly prefixEqCount: number;
      readonly hasRange: boolean;
      readonly orderSatisfied: boolean;
      readonly reverse: boolean;
      readonly canPushdownLimit: boolean;
    }

    const candidates: Array<CandidatePlan> = [];

    const evaluateCandidate = (
      isPrimaryKey: boolean,
      indexName: string,
      columns: ReadonlyArray<string>,
      unique: boolean,
    ): void => {
      let prefixEqCount = 0;
      while (prefixEqCount < columns.length) {
        const colName = columns[prefixEqCount]!;
        const colPred = byColumn.get(colName);
        if (colPred !== undefined && colPred.equalities.length > 0) {
          prefixEqCount += 1;
        } else {
          break;
        }
      }

      let hasLower = false;
      let hasUpper = false;
      if (prefixEqCount < columns.length) {
        const rangeColName = columns[prefixEqCount]!;
        const rangePred = byColumn.get(rangeColName);
        if (rangePred !== undefined) {
          hasLower = rangePred.lowers.length > 0;
          hasUpper = rangePred.uppers.length > 0;
        }
      }
      const hasRange = hasLower || hasUpper;

      const orderCheck = checkIndexOrderMatch(columns, prefixEqCount, orderBy);
      const orderSatisfied =
        orderBy.length === 0
          ? false
          : orderCheck.matches ||
            (unique && prefixEqCount === columns.length);

      let score = 0;
      if (unique && prefixEqCount === columns.length) {
        score = 900;
      } else {
        score += prefixEqCount * 100;
        if (hasLower && hasUpper) {
          score += 60;
        } else if (hasRange) {
          score += 40;
        }
        if (orderCheck.matches) {
          score += 30;
        }
      }

      if (score <= 0) {
        return;
      }

      const coveredColumns = new Set<string>(columns.slice(0, prefixEqCount));
      if (hasRange) {
        coveredColumns.add(columns[prefixEqCount]!);
      }

      let allWhereCovered = !hasResidualNonIndexClauses;
      for (const [colName, pred] of byColumn.entries()) {
        if (!coveredColumns.has(colName)) {
          allWhereCovered = false;
          break;
        }
        if (pred.equalities.length > 1) {
          allWhereCovered = false;
          break;
        }
        if (
          pred.equalities.length > 0 &&
          (pred.lowers.length > 0 || pred.uppers.length > 0)
        ) {
          allWhereCovered = false;
          break;
        }
      }

      if (hasUpper && !hasLower) {
        const rangeCol = schema.columns.find(
          (c) => c.name === columns[prefixEqCount],
        );
        if (rangeCol?.nullable === true) {
          allWhereCovered = false;
        }
      }

      const canPushdownLimit =
        pushdownLimit !== null &&
        allWhereCovered &&
        (orderBy.length === 0 || orderSatisfied);

      candidates.push({
        score,
        isPrimaryKey,
        indexName,
        columns,
        prefixEqCount,
        hasRange,
        orderSatisfied,
        reverse: orderCheck.reverse,
        canPushdownLimit,
      });
    };

    evaluateCandidate(true, schema.primaryKey, [schema.primaryKey], true);
    for (const index of secondaryIndexes) {
      evaluateCandidate(false, index.name, index.columns, index.unique);
    }

    candidates.sort((a, b) => b.score - a.score);
    const best = candidates[0];

    if (best === undefined) {
      const rows = yield* reader.scanAll(schema.name);
      return {
        rows,
        usedIndex: null,
        orderSatisfied: false,
      };
    }

    if (best.isPrimaryKey) {
      const pkCol = yield* findColumn(schema, schema.primaryKey);
      let lower:
        | { readonly value: PrimaryKeyValue; readonly inclusive: boolean }
        | undefined;
      let upper:
        | { readonly value: PrimaryKeyValue; readonly inclusive: boolean }
        | undefined;

      if (best.hasRange && pkConstraints !== undefined) {
        const resolved = yield* resolveTightestRangeBounds(
          schema.name,
          pkCol,
          pkConstraints,
        );
        if (resolved.impossible) {
          return {
            rows: [],
            usedIndex: schema.primaryKey,
            orderSatisfied: best.orderSatisfied,
          };
        }
        if (resolved.lower !== undefined) {
          lower = {
            value: resolved.lower.value as PrimaryKeyValue,
            inclusive: resolved.lower.inclusive,
          };
        }
        if (resolved.upper !== undefined) {
          upper = {
            value: resolved.upper.value as PrimaryKeyValue,
            inclusive: resolved.upper.inclusive,
          };
        }
      }

      const rows = yield* reader.scanPrimaryKeyRange(schema.name, {
        ...(lower !== undefined ? { lower } : {}),
        ...(upper !== undefined ? { upper } : {}),
        reverse: best.reverse,
        ...(best.canPushdownLimit && pushdownLimit !== null
          ? { limit: pushdownLimit }
          : {}),
      });
      return {
        rows,
        usedIndex: schema.primaryKey,
        orderSatisfied: best.orderSatisfied,
      };
    }

    const prefixValues: Array<SqlValue> = [];
    for (let i = 0; i < best.prefixEqCount; i += 1) {
      const colName = best.columns[i]!;
      const colDef = yield* findColumn(schema, colName);
      const litVal = byColumn.get(colName)!.equalities[0]!;
      prefixValues.push(
        yield* resolveLiteralForColumn(schema.name, colDef, litVal),
      );
    }

    let lower: RangeColumnBound | undefined;
    let upper: RangeColumnBound | undefined;
    if (best.hasRange) {
      const rangeColName = best.columns[best.prefixEqCount]!;
      const rangeColDef = yield* findColumn(schema, rangeColName);
      const resolved = yield* resolveTightestRangeBounds(
        schema.name,
        rangeColDef,
        byColumn.get(rangeColName)!,
      );
      if (resolved.impossible) {
        return {
          rows: [],
          usedIndex: best.indexName,
          orderSatisfied: best.orderSatisfied,
        };
      }
      lower = resolved.lower;
      upper = resolved.upper;
    }

    const rows = yield* reader.scanIndexRange(schema.name, best.indexName, {
      ...(prefixValues.length > 0 ? { prefixValues } : {}),
      ...(lower !== undefined ? { lower } : {}),
      ...(upper !== undefined ? { upper } : {}),
      reverse: best.reverse,
      ...(best.canPushdownLimit && pushdownLimit !== null
        ? { limit: pushdownLimit }
        : {}),
    });

    return {
      rows,
      usedIndex: best.indexName,
      orderSatisfied: best.orderSatisfied,
    };
  });

const filterMatchingRows = (
  reader: ReadableEngine,
  schema: TableSchema,
  where: WhereExpr | null,
  orderBy: ReadonlyArray<OrderByClause>,
  pushdownLimit: number | null,
): Effect.Effect<
  PlannedScan,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const planned = yield* planAndScanCandidates(
      reader,
      schema,
      where,
      orderBy,
      pushdownLimit,
    );
    if (where === null) {
      return planned;
    }

    const matched: Array<RowRecord> = [];
    for (const row of planned.rows) {
      const keep = yield* evaluateWhere(schema, row, where);
      if (keep) {
        matched.push(row);
      }
    }

    return {
      rows: matched,
      usedIndex: planned.usedIndex,
      orderSatisfied: planned.orderSatisfied,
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

const executeCreateIndexInTx = (
  tx: TransactionContext,
  statement: CreateIndexStatement,
): Effect.Effect<
  CreateIndexResult,
  | SchemaError
  | TableNotFoundError
  | IndexAlreadyExistsError
  | UniqueConstraintError
> =>
  Effect.map(tx.createIndex(statement.table, statement.index), (index) => ({
    kind: "CREATE_INDEX" as const,
    table: statement.table,
    index,
  }));

const executeDropIndexInTx = (
  tx: TransactionContext,
  statement: DropIndexStatement,
): Effect.Effect<DropIndexResult, TableNotFoundError | IndexNotFoundError> =>
  Effect.map(
    tx.dropIndex(
      statement.indexName,
      statement.table !== null ? statement.table : undefined,
    ),
    () => ({
      kind: "DROP_INDEX" as const,
      indexName: statement.indexName,
    }),
  );

const executeInsertInTx = (
  tx: TransactionContext,
  statement: InsertStatement,
): Effect.Effect<
  InsertResult,
  | QueryExecutionError
  | SchemaError
  | TableNotFoundError
  | DuplicatePrimaryKeyError
  | UniqueConstraintError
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
  | UniqueConstraintError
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
      [],
      null,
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
      [],
      null,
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

    const startOffset = statement.offset ?? 0;
    const pushdownLimit =
      statement.limit !== null ? startOffset + statement.limit : null;

    const { rows: filtered, usedIndex, orderSatisfied } =
      yield* filterMatchingRows(
        reader,
        schema,
        statement.where,
        statement.orderBy,
        pushdownLimit,
      );

    const sorted = [...filtered];
    if (statement.orderBy.length > 0 && !orderSatisfied) {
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
    case "CREATE_INDEX":
      return executeCreateIndexInTx(tx, statement);
    case "DROP_INDEX":
      return executeDropIndexInTx(tx, statement);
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
