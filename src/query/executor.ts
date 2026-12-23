import { Effect, Stream } from "effect";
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
  encodeTypedIndexKey,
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
  AggregateFunction,
  ComparisonOperator,
  CreateIndexStatement,
  CreateTableStatement,
  DeleteStatement,
  DropIndexStatement,
  DropTableStatement,
  ExplainStatement,
  HavingExpr,
  HavingTarget,
  InsertStatement,
  OrderByClause,
  QueryStatement,
  SelectItem,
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

export interface DropTableResult {
  readonly kind: "DROP_TABLE";
  readonly table: string;
  readonly dropped: boolean;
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

export type ScanType =
  | "PRIMARY_KEY_LOOKUP"
  | "PRIMARY_KEY_RANGE"
  | "INDEX_SCAN"
  | "INDEX_RANGE"
  | "INDEX_IN"
  | "INDEX_INTERSECTION"
  | "INDEX_UNION"
  | "FULL_SCAN";

export interface QueryPlanRangeBounds {
  readonly column: string;
  readonly lower: RangeColumnBound | null;
  readonly upper: RangeColumnBound | null;
}

export interface QueryPlan {
  readonly table: string;
  readonly scanType: ScanType;
  readonly usedIndex: string | null;
  readonly indexColumns: ReadonlyArray<string>;
  readonly prefixValues: ReadonlyArray<SqlValue>;
  readonly rangeBounds: QueryPlanRangeBounds | null;
  readonly orderSatisfiedByIndex: boolean;
  readonly reverse: boolean;
  readonly limitPushdown: number | null;
  readonly hasAggregates: boolean;
  readonly groupBy: ReadonlyArray<string>;
}

export interface ExplainResult {
  readonly kind: "EXPLAIN";
  readonly plan: QueryPlan;
}

export type QueryResult =
  | CreateTableResult
  | DropTableResult
  | CreateIndexResult
  | DropIndexResult
  | InsertResult
  | UpdateResult
  | DeleteResult
  | SelectResult
  | ExplainResult;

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
  inLists: Array<ReadonlyArray<SqlLiteral>>;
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

const paramValueToLiteral = (value: SqlValue): SqlLiteral => {
  if (value === null) {
    return { kind: "NULL" };
  }
  if (typeof value === "bigint") {
    return { kind: "INTEGER", value };
  }
  if (typeof value === "string") {
    return { kind: "TEXT", value };
  }
  if (typeof value === "number") {
    return { kind: "REAL", value };
  }
  return { kind: "BLOB", value: value.slice() };
};

const resolveLiteralParam = (
  literal: SqlLiteral,
  params: ReadonlyArray<SqlValue> | undefined,
): Effect.Effect<SqlLiteral, QueryExecutionError> => {
  if (literal.kind !== "PARAM") {
    return Effect.succeed(literal);
  }
  if (params === undefined || literal.index >= params.length) {
    return Effect.fail(
      new QueryExecutionError({
        message: `Missing bound parameter at index ${literal.index}`,
      }),
    );
  }
  return Effect.succeed(paramValueToLiteral(params[literal.index]!));
};

const bindWhereParams = (
  expr: WhereExpr | null,
  params: ReadonlyArray<SqlValue> | undefined,
): Effect.Effect<WhereExpr | null, QueryExecutionError> => {
  if (expr === null) {
    return Effect.succeed(null);
  }
  switch (expr.kind) {
    case "IS_NULL":
      return Effect.succeed(expr);
    case "COMPARE":
      return Effect.map(resolveLiteralParam(expr.value, params), (value) => ({
        ...expr,
        value,
      }));
    case "BETWEEN":
      return Effect.gen(function* () {
        const low = yield* resolveLiteralParam(expr.low, params);
        const high = yield* resolveLiteralParam(expr.high, params);
        return { ...expr, low, high };
      });
    case "IN":
      return Effect.map(
        Effect.all(expr.values.map((v) => resolveLiteralParam(v, params))),
        (values) => ({ ...expr, values }),
      );
    case "LIKE":
      return Effect.map(
        resolveLiteralParam(expr.pattern, params),
        (pattern) => ({ ...expr, pattern }),
      );
    case "LOGICAL":
      return Effect.gen(function* () {
        const left = (yield* bindWhereParams(expr.left, params))!;
        const right = (yield* bindWhereParams(expr.right, params))!;
        return { ...expr, left, right };
      });
  }
};

const bindHavingParams = (
  expr: HavingExpr | null | undefined,
  params: ReadonlyArray<SqlValue> | undefined,
): Effect.Effect<HavingExpr | null | undefined, QueryExecutionError> => {
  if (expr === undefined || expr === null) {
    return Effect.succeed(expr);
  }
  if (expr.kind === "COMPARE") {
    return Effect.map(resolveLiteralParam(expr.value, params), (value) => ({
      ...expr,
      value,
    }));
  }
  return Effect.gen(function* () {
    const left = (yield* bindHavingParams(expr.left, params))!;
    const right = (yield* bindHavingParams(expr.right, params))!;
    return { ...expr, left, right };
  });
};

const bindStatementParams = (
  statement: QueryStatement,
  params: ReadonlyArray<SqlValue> | undefined,
): Effect.Effect<QueryStatement, QueryExecutionError> => {
  switch (statement.kind) {
    case "CREATE_TABLE":
    case "DROP_TABLE":
    case "CREATE_INDEX":
    case "DROP_INDEX":
      return Effect.succeed(statement);
    case "INSERT":
      return Effect.map(
        Effect.all(statement.values.map((v) => resolveLiteralParam(v, params))),
        (values) => ({ ...statement, values }),
      );
    case "UPDATE":
      return Effect.gen(function* () {
        const assignments = yield* Effect.all(
          statement.assignments.map((a) =>
            Effect.map(resolveLiteralParam(a.value, params), (value) => ({
              column: a.column,
              value,
            })),
          ),
        );
        const where = yield* bindWhereParams(statement.where, params);
        return { ...statement, assignments, where };
      });
    case "DELETE":
      return Effect.map(bindWhereParams(statement.where, params), (where) => ({
        ...statement,
        where,
      }));
    case "SELECT":
      return Effect.gen(function* () {
        const where = yield* bindWhereParams(statement.where, params);
        const having = yield* bindHavingParams(statement.having, params);
        return {
          ...statement,
          where,
          ...(having !== undefined ? { having } : {}),
        };
      });
    case "EXPLAIN":
      return Effect.gen(function* () {
        const inner = (yield* bindStatementParams(
          statement.statement,
          params,
        )) as SelectStatement;
        return {
          kind: "EXPLAIN" as const,
          statement: inner,
        };
      });
  }
};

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
  if (literal.kind === "PARAM") {
    return Effect.fail(
      new SchemaError({
        tableName,
        columnName: column.name,
        message: `Unbound parameter at index ${literal.index}`,
      }),
    );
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
      if (literal.kind === "REAL") {
        if (literal.value === 0) {
          return Effect.succeed(0);
        }
        if (literal.value === 1) {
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
  if (typeof left === "bigint" && typeof right === "number") {
    const numLeft = Number(left);
    return numLeft < right ? -1 : numLeft > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "bigint") {
    const numRight = Number(right);
    return left < numRight ? -1 : left > numRight ? 1 : 0;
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

const matchSqlLike = (text: string, pattern: string): boolean => {
  const s = text.toLowerCase();
  const p = pattern.toLowerCase();
  let si = 0;
  let pi = 0;
  let starIdx = -1;
  let matchIdx = 0;

  while (si < s.length) {
    if (pi < p.length && (p[pi] === "_" || p[pi] === s[si])) {
      si += 1;
      pi += 1;
    } else if (pi < p.length && p[pi] === "%") {
      starIdx = pi;
      matchIdx = si;
      pi += 1;
    } else if (starIdx !== -1) {
      pi = starIdx + 1;
      matchIdx += 1;
      si = matchIdx;
    } else {
      return false;
    }
  }

  while (pi < p.length && p[pi] === "%") {
    pi += 1;
  }
  return pi === p.length;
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
    case "BETWEEN":
      return Effect.gen(function* () {
        const column = yield* findColumn(schema, expr.column);
        const rowValue = row[expr.column] ?? null;
        if (
          rowValue === null ||
          expr.low.kind === "NULL" ||
          expr.high.kind === "NULL"
        ) {
          return false;
        }
        const lowVal = yield* resolveLiteralForColumn(
          schema.name,
          column,
          expr.low,
        );
        const highVal = yield* resolveLiteralForColumn(
          schema.name,
          column,
          expr.high,
        );
        const inRange =
          compareNonNullValues(rowValue, lowVal) >= 0 &&
          compareNonNullValues(rowValue, highVal) <= 0;
        return expr.negated ? !inRange : inRange;
      });
    case "IN":
      return Effect.gen(function* () {
        const column = yield* findColumn(schema, expr.column);
        const rowValue = row[expr.column] ?? null;
        if (rowValue === null) {
          return false;
        }
        let matched = false;
        let sawNull = false;
        for (const litVal of expr.values) {
          if (litVal.kind === "NULL") {
            sawNull = true;
            continue;
          }
          const resolved = yield* resolveLiteralForColumn(
            schema.name,
            column,
            litVal,
          );
          if (compareNonNullValues(rowValue, resolved) === 0) {
            matched = true;
            break;
          }
        }
        if (expr.negated) {
          return !matched && !sawNull;
        }
        return matched;
      });
    case "LIKE":
      return Effect.gen(function* () {
        const column = yield* findColumn(schema, expr.column);
        if (column.type !== "TEXT") {
          return yield* Effect.fail(
            new SchemaError({
              tableName: schema.name,
              columnName: column.name,
              message: `LIKE operator requires TEXT column, received ${column.type}`,
            }),
          );
        }
        const rowValue = row[expr.column] ?? null;
        if (rowValue === null || expr.pattern.kind === "NULL") {
          return false;
        }
        const patternValue = (yield* resolveLiteralForColumn(
          schema.name,
          column,
          expr.pattern,
        )) as string;
        const matched = matchSqlLike(rowValue as string, patternValue);
        return expr.negated ? !matched : matched;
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

const flattenOrBranches = (expr: WhereExpr): ReadonlyArray<WhereExpr> => {
  if (expr.kind === "LOGICAL" && expr.operator === "OR") {
    return [...flattenOrBranches(expr.left), ...flattenOrBranches(expr.right)];
  }
  return [expr];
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
      bucket = { equalities: [], lowers: [], uppers: [], inLists: [] };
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
    if (node.kind === "IS_NULL" || node.kind === "LIKE") {
      hasResidual = true;
      return;
    }
    if (node.kind === "BETWEEN") {
      if (
        node.negated ||
        node.low.kind === "NULL" ||
        node.high.kind === "NULL"
      ) {
        hasResidual = true;
        return;
      }
      const bucket = getBucket(node.column);
      bucket.lowers.push({ value: node.low, inclusive: true });
      bucket.uppers.push({ value: node.high, inclusive: true });
      return;
    }
    if (node.kind === "IN") {
      if (node.negated || node.values.length === 0) {
        hasResidual = true;
        return;
      }
      const nonNulls = node.values.filter((v) => v.kind !== "NULL");
      if (nonNulls.length === 0) {
        hasResidual = true;
        return;
      }
      const bucket = getBucket(node.column);
      bucket.inLists.push(nonNulls);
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

interface CandidatePlan {
  readonly score: number;
  readonly isPrimaryKey: boolean;
  readonly indexName: string;
  readonly columns: ReadonlyArray<string>;
  readonly prefixEqCount: number;
  readonly hasRange: boolean;
  readonly hasInList: boolean;
  readonly orderSatisfied: boolean;
  readonly reverse: boolean;
  readonly canPushdownLimit: boolean;
  readonly coveredColumns: ReadonlySet<string>;
}

const executeCandidatePlan = (
  reader: ReadableEngine,
  schema: TableSchema,
  byColumn: Map<string, ColumnPredicateConstraints>,
  plan: CandidatePlan,
  pushdownLimit: number | null,
): Effect.Effect<
  PlannedScan,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const pkCol = yield* findColumn(schema, schema.primaryKey);

    if (plan.isPrimaryKey) {
      const pkPred = byColumn.get(schema.primaryKey);
      if (plan.prefixEqCount === 1 && pkPred !== undefined) {
        const pkValue = (yield* resolveLiteralForColumn(
          schema.name,
          pkCol,
          pkPred.equalities[0]!,
        )) as PrimaryKeyValue;
        const found = yield* reader.getByPrimaryKey(schema.name, pkValue);
        return {
          rows: found === undefined ? [] : [found],
          usedIndex: schema.primaryKey,
          orderSatisfied: true,
        };
      }

      if (plan.hasInList && pkPred !== undefined) {
        const dedup = new Map<string, RowRecord>();
        for (const litVal of pkPred.inLists[0]!) {
          const pkVal = (yield* resolveLiteralForColumn(
            schema.name,
            pkCol,
            litVal,
          )) as PrimaryKeyValue;
          const found = yield* reader.getByPrimaryKey(schema.name, pkVal);
          if (found !== undefined) {
            dedup.set(encodeTypedIndexKey(pkCol.type, pkVal), found);
          }
        }
        return {
          rows: Array.from(dedup.values()),
          usedIndex: schema.primaryKey,
          orderSatisfied: false,
        };
      }

      let lower:
        | { readonly value: PrimaryKeyValue; readonly inclusive: boolean }
        | undefined;
      let upper:
        | { readonly value: PrimaryKeyValue; readonly inclusive: boolean }
        | undefined;

      if (plan.hasRange && pkPred !== undefined) {
        const resolved = yield* resolveTightestRangeBounds(
          schema.name,
          pkCol,
          pkPred,
        );
        if (resolved.impossible) {
          return {
            rows: [],
            usedIndex: schema.primaryKey,
            orderSatisfied: plan.orderSatisfied,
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
        reverse: plan.reverse,
        ...(plan.canPushdownLimit && pushdownLimit !== null
          ? { limit: pushdownLimit }
          : {}),
      });
      return {
        rows,
        usedIndex: schema.primaryKey,
        orderSatisfied: plan.orderSatisfied,
      };
    }

    const prefixValues: Array<SqlValue> = [];
    for (let i = 0; i < plan.prefixEqCount; i += 1) {
      const colName = plan.columns[i]!;
      const colDef = yield* findColumn(schema, colName);
      const litVal = byColumn.get(colName)!.equalities[0]!;
      prefixValues.push(
        yield* resolveLiteralForColumn(schema.name, colDef, litVal),
      );
    }

    if (plan.hasInList) {
      const inColName = plan.columns[plan.prefixEqCount]!;
      const inColDef = yield* findColumn(schema, inColName);
      const inValues = byColumn.get(inColName)!.inLists[0]!;
      const dedup = new Map<string, RowRecord>();
      for (const litVal of inValues) {
        const resolved = yield* resolveLiteralForColumn(
          schema.name,
          inColDef,
          litVal,
        );
        const batch = yield* reader.scanIndexRange(
          schema.name,
          plan.indexName,
          {
            prefixValues: [...prefixValues, resolved],
          },
        );
        for (const row of batch) {
          const pkKey = encodeTypedIndexKey(
            pkCol.type,
            row[schema.primaryKey] as PrimaryKeyValue,
          );
          dedup.set(pkKey, row);
        }
      }
      return {
        rows: Array.from(dedup.values()),
        usedIndex: plan.indexName,
        orderSatisfied: false,
      };
    }

    let lower: RangeColumnBound | undefined;
    let upper: RangeColumnBound | undefined;
    if (plan.hasRange) {
      const rangeColName = plan.columns[plan.prefixEqCount]!;
      const rangeColDef = yield* findColumn(schema, rangeColName);
      const resolved = yield* resolveTightestRangeBounds(
        schema.name,
        rangeColDef,
        byColumn.get(rangeColName)!,
      );
      if (resolved.impossible) {
        return {
          rows: [],
          usedIndex: plan.indexName,
          orderSatisfied: plan.orderSatisfied,
        };
      }
      lower = resolved.lower;
      upper = resolved.upper;
    }

    const rows = yield* reader.scanIndexRange(schema.name, plan.indexName, {
      ...(prefixValues.length > 0 ? { prefixValues } : {}),
      ...(lower !== undefined ? { lower } : {}),
      ...(upper !== undefined ? { upper } : {}),
      reverse: plan.reverse,
      ...(plan.canPushdownLimit && pushdownLimit !== null
        ? { limit: pushdownLimit }
        : {}),
    });

    return {
      rows,
      usedIndex: plan.indexName,
      orderSatisfied: plan.orderSatisfied,
    };
  });

const planConjunctiveScan = (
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

    const secondaryIndexes = yield* reader.listIndexes(schema.name);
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
      let hasInList = false;
      if (prefixEqCount < columns.length) {
        const nextColName = columns[prefixEqCount]!;
        const nextPred = byColumn.get(nextColName);
        if (nextPred !== undefined) {
          hasLower = nextPred.lowers.length > 0;
          hasUpper = nextPred.uppers.length > 0;
          if (!hasLower && !hasUpper && nextPred.inLists.length > 0) {
            hasInList = true;
          }
        }
      }
      const hasRange = hasLower || hasUpper;

      const orderCheck = hasInList
        ? { matches: false, reverse: false }
        : checkIndexOrderMatch(columns, prefixEqCount, orderBy);
      const orderSatisfied =
        orderBy.length === 0
          ? false
          : orderCheck.matches ||
            (unique && prefixEqCount === columns.length);

      let score = 0;
      if (isPrimaryKey && prefixEqCount === 1) {
        score = 1000;
      } else if (unique && prefixEqCount === columns.length) {
        score = 900;
      } else {
        score += prefixEqCount * 100;
        if (hasLower && hasUpper) {
          score += 60;
        } else if (hasRange) {
          score += 40;
        } else if (hasInList) {
          score += 50;
        }
        if (orderCheck.matches) {
          score += 30;
        }
      }

      if (score <= 0) {
        return;
      }

      const coveredColumns = new Set<string>(columns.slice(0, prefixEqCount));
      if (hasRange || hasInList) {
        coveredColumns.add(columns[prefixEqCount]!);
      }

      let allWhereCovered = !hasResidualNonIndexClauses && !hasInList;
      for (const [colName, pred] of byColumn.entries()) {
        if (!coveredColumns.has(colName)) {
          allWhereCovered = false;
          break;
        }
        if (pred.equalities.length > 1 || pred.inLists.length > 0) {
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
        hasInList,
        orderSatisfied,
        reverse: orderCheck.reverse,
        canPushdownLimit,
        coveredColumns,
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

    if (best.score < 900 && best.coveredColumns.size > 0) {
      const intersectingPlans: Array<CandidatePlan> = [best];
      const covered = new Set<string>(best.coveredColumns);

      for (let i = 1; i < candidates.length; i += 1) {
        const nextPlan = candidates[i]!;
        if (nextPlan.coveredColumns.size === 0) {
          continue;
        }
        let addsNewColumn = false;
        for (const col of nextPlan.coveredColumns) {
          if (!covered.has(col)) {
            addsNewColumn = true;
            break;
          }
        }
        if (addsNewColumn) {
          intersectingPlans.push(nextPlan);
          for (const col of nextPlan.coveredColumns) {
            covered.add(col);
          }
        }
      }

      if (intersectingPlans.length >= 2) {
        const pkCol = yield* findColumn(schema, schema.primaryKey);
        const resultSets: Array<{
          readonly name: string;
          readonly map: Map<string, RowRecord>;
        }> = [];

        for (const plan of intersectingPlans) {
          const scanned = yield* executeCandidatePlan(
            reader,
            schema,
            byColumn,
            plan,
            null,
          );
          const map = new Map<string, RowRecord>();
          for (const row of scanned.rows) {
            const pkKey = encodeTypedIndexKey(
              pkCol.type,
              row[schema.primaryKey] as PrimaryKeyValue,
            );
            map.set(pkKey, row);
          }
          resultSets.push({ name: plan.indexName, map });
        }

        const orderedBySize = [...resultSets].sort(
          (a, b) => a.map.size - b.map.size,
        );
        const smallest = orderedBySize[0]!;
        const intersected: Array<RowRecord> = [];

        for (const [pkKey, row] of smallest.map.entries()) {
          let presentInAll = true;
          for (let i = 1; i < orderedBySize.length; i += 1) {
            if (!orderedBySize[i]!.map.has(pkKey)) {
              presentInAll = false;
              break;
            }
          }
          if (presentInAll) {
            intersected.push(row);
          }
        }

        return {
          rows: intersected,
          usedIndex: intersectingPlans.map((p) => p.indexName).join("&"),
          orderSatisfied: false,
        };
      }
    }

    return yield* executeCandidatePlan(
      reader,
      schema,
      byColumn,
      best,
      pushdownLimit,
    );
  });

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
    if (where !== null && where.kind === "LOGICAL" && where.operator === "OR") {
      const branches = flattenOrBranches(where);
      const branchScans: Array<PlannedScan> = [];
      let allIndexed = true;

      for (const branch of branches) {
        const scan = yield* planConjunctiveScan(
          reader,
          schema,
          branch,
          [],
          null,
        );
        if (scan.usedIndex === null) {
          allIndexed = false;
          break;
        }
        branchScans.push(scan);
      }

      if (allIndexed) {
        const pkCol = yield* findColumn(schema, schema.primaryKey);
        const unionMap = new Map<string, RowRecord>();
        const usedIndexNames: Array<string> = [];
        const seenNames = new Set<string>();

        for (const scan of branchScans) {
          if (scan.usedIndex !== null && !seenNames.has(scan.usedIndex)) {
            seenNames.add(scan.usedIndex);
            usedIndexNames.push(scan.usedIndex);
          }
          for (const row of scan.rows) {
            const pkKey = encodeTypedIndexKey(
              pkCol.type,
              row[schema.primaryKey] as PrimaryKeyValue,
            );
            unionMap.set(pkKey, row);
          }
        }

        return {
          rows: Array.from(unionMap.values()),
          usedIndex: usedIndexNames.join("|"),
          orderSatisfied: false,
        };
      }
    }

    return yield* planConjunctiveScan(
      reader,
      schema,
      where,
      orderBy,
      pushdownLimit,
    );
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

const computeAggregateValue = (
  schema: TableSchema,
  groupRows: ReadonlyArray<RowRecord>,
  fn: AggregateFunction,
  column: string | "*",
): Effect.Effect<SqlValue, QueryExecutionError | SchemaError> =>
  Effect.gen(function* () {
    if (fn === "COUNT") {
      if (column === "*") {
        return BigInt(groupRows.length);
      }
      yield* findColumn(schema, column);
      let count = 0n;
      for (const row of groupRows) {
        if ((row[column] ?? null) !== null) {
          count += 1n;
        }
      }
      return count;
    }

    if (column === "*") {
      return yield* Effect.fail(
        new QueryExecutionError({
          message: `Aggregate ${fn} does not accept '*'`,
        }),
      );
    }

    const colDef = yield* findColumn(schema, column);

    if (fn === "SUM") {
      if (colDef.type !== "INTEGER" && colDef.type !== "REAL") {
        return yield* Effect.fail(
          new SchemaError({
            tableName: schema.name,
            columnName: column,
            message: `SUM requires INTEGER or REAL column, received ${colDef.type}`,
          }),
        );
      }
      if (colDef.type === "INTEGER") {
        let sum = 0n;
        let hasValue = false;
        for (const row of groupRows) {
          const val = row[column] ?? null;
          if (val !== null) {
            sum += val as bigint;
            hasValue = true;
          }
        }
        return hasValue ? sum : null;
      }
      let sum = 0;
      let hasValue = false;
      for (const row of groupRows) {
        const val = row[column] ?? null;
        if (val !== null) {
          sum += val as number;
          hasValue = true;
        }
      }
      return hasValue ? sum : null;
    }

    if (fn === "AVG") {
      if (colDef.type !== "INTEGER" && colDef.type !== "REAL") {
        return yield* Effect.fail(
          new SchemaError({
            tableName: schema.name,
            columnName: column,
            message: `AVG requires INTEGER or REAL column, received ${colDef.type}`,
          }),
        );
      }
      let count = 0;
      if (colDef.type === "INTEGER") {
        let sum = 0n;
        for (const row of groupRows) {
          const val = row[column] ?? null;
          if (val !== null) {
            sum += val as bigint;
            count += 1;
          }
        }
        return count === 0 ? null : Number(sum) / count;
      }
      let sum = 0;
      for (const row of groupRows) {
        const val = row[column] ?? null;
        if (val !== null) {
          sum += val as number;
          count += 1;
        }
      }
      return count === 0 ? null : sum / count;
    }

    let best: SqlValue = null;
    for (const row of groupRows) {
      const val = row[column] ?? null;
      if (val === null) {
        continue;
      }
      if (best === null) {
        best = cloneSqlValue(val);
      } else {
        const cmp = compareNonNullValues(val, best);
        if ((fn === "MIN" && cmp < 0) || (fn === "MAX" && cmp > 0)) {
          best = cloneSqlValue(val);
        }
      }
    }
    return best;
  });

const resolveHavingLiteral = (
  literal: SqlLiteral,
): Effect.Effect<SqlValue, QueryExecutionError> => {
  switch (literal.kind) {
    case "NULL":
      return Effect.succeed(null);
    case "INTEGER":
      return Effect.succeed(literal.value);
    case "REAL":
      return Effect.succeed(literal.value);
    case "TEXT":
      return Effect.succeed(literal.value);
    case "BOOLEAN":
      return Effect.succeed(literal.value);
    case "BLOB":
      return Effect.succeed(literal.value.slice());
    case "PARAM":
      return Effect.fail(
        new QueryExecutionError({
          message: `Unbound parameter at index ${literal.index}`,
        }),
      );
  }
};

const evaluateHaving = (
  schema: TableSchema,
  groupRows: ReadonlyArray<RowRecord>,
  groupKeyRow: RowRecord,
  expr: HavingExpr,
): Effect.Effect<boolean, QueryExecutionError | SchemaError> => {
  if (expr.kind === "LOGICAL") {
    return Effect.gen(function* () {
      const left = yield* evaluateHaving(
        schema,
        groupRows,
        groupKeyRow,
        expr.left,
      );
      if (expr.operator === "AND") {
        return left
          ? yield* evaluateHaving(schema, groupRows, groupKeyRow, expr.right)
          : false;
      }
      return left
        ? true
        : yield* evaluateHaving(schema, groupRows, groupKeyRow, expr.right);
    });
  }

  return Effect.gen(function* () {
    const target: HavingTarget = expr.target;
    const leftVal =
      target.kind === "AGGREGATE"
        ? yield* computeAggregateValue(
            schema,
            groupRows,
            target.fn,
            target.column,
          )
        : (groupKeyRow[target.column] ?? null);
    const rightVal = yield* resolveHavingLiteral(expr.value);
    if (leftVal === null || rightVal === null) {
      return false;
    }
    const ordering = compareNonNullValues(leftVal, rightVal);
    return applyComparison(expr.operator, ordering);
  });
};

const sortRows = (
  rows: ReadonlyArray<RowRecord>,
  orderBy: ReadonlyArray<OrderByClause>,
): Array<RowRecord> => {
  const sorted = [...rows];
  if (orderBy.length === 0) {
    return sorted;
  }
  sorted.sort((leftRow, rightRow) => {
    for (const clause of orderBy) {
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
  return sorted;
};

const executeCreateTableInTx = (
  tx: TransactionContext,
  statement: CreateTableStatement,
): Effect.Effect<CreateTableResult, SchemaError | TableAlreadyExistsError> =>
  Effect.map(
    tx.createTable(
      statement.schema,
      statement.ifNotExists === true ? { ifNotExists: true } : undefined,
    ),
    (schema) => ({
      kind: "CREATE_TABLE" as const,
      schema,
    }),
  );

const executeDropTableInTx = (
  tx: TransactionContext,
  statement: DropTableStatement,
): Effect.Effect<DropTableResult, TableNotFoundError> =>
  Effect.map(
    tx.dropTable(statement.table, { ifExists: statement.ifExists }),
    (dropped) => ({
      kind: "DROP_TABLE" as const,
      table: statement.table,
      dropped,
    }),
  );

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

const executeAggregateSelect = (
  reader: ReadableEngine,
  schema: TableSchema,
  statement: SelectStatement,
): Effect.Effect<
  SelectResult,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const groupByCols = statement.groupBy ?? [];
    const groupColDefs: Array<ColumnDefinition> = [];
    for (const colName of groupByCols) {
      groupColDefs.push(yield* findColumn(schema, colName));
    }

    const items: ReadonlyArray<SelectItem> =
      statement.selectItems !== undefined
        ? statement.selectItems
        : statement.columns === "*"
          ? schema.columns.map((c) => ({ kind: "COLUMN" as const, column: c.name }))
          : statement.columns.map((c) => ({ kind: "COLUMN" as const, column: c }));

    for (const item of items) {
      if (item.kind === "COLUMN") {
        yield* findColumn(schema, item.column);
      } else if (item.column !== "*") {
        yield* findColumn(schema, item.column);
      }
    }

    const { rows: filtered, usedIndex } = yield* filterMatchingRows(
      reader,
      schema,
      statement.where,
      [],
      null,
    );

    const groups = new Map<
      string,
      { readonly keyRow: RowRecord; readonly rows: Array<RowRecord> }
    >();

    if (groupByCols.length === 0) {
      groups.set("__ALL__", { keyRow: {}, rows: [...filtered] });
    } else {
      for (const row of filtered) {
        const keyParts: Array<string> = [];
        const keyRow: RowRecord = {};
        for (const colDef of groupColDefs) {
          const val = row[colDef.name] ?? null;
          keyParts.push(encodeTypedIndexKey(colDef.type, val));
          keyRow[colDef.name] = cloneSqlValue(val);
        }
        const compositeKey = keyParts.join("\u0000");
        let bucket = groups.get(compositeKey);
        if (bucket === undefined) {
          bucket = { keyRow, rows: [] };
          groups.set(compositeKey, bucket);
        }
        bucket.rows.push(row);
      }
    }

    const outputRows: Array<RowRecord> = [];
    for (const group of groups.values()) {
      if (statement.having !== undefined && statement.having !== null) {
        const keep = yield* evaluateHaving(
          schema,
          group.rows,
          group.keyRow,
          statement.having,
        );
        if (!keep) {
          continue;
        }
      }

      const projected: RowRecord = {};
      for (const item of items) {
        const outputKey =
          item.alias !== undefined
            ? item.alias
            : item.kind === "COLUMN"
              ? item.column
              : `${item.fn}(${item.column})`;
        if (item.kind === "COLUMN") {
          const sampleVal =
            group.keyRow[item.column] ??
            group.rows[0]?.[item.column] ??
            null;
          projected[outputKey] = cloneSqlValue(sampleVal);
        } else {
          projected[outputKey] = yield* computeAggregateValue(
            schema,
            group.rows,
            item.fn,
            item.column,
          );
        }
      }
      outputRows.push(projected);
    }

    const sorted = sortRows(outputRows, statement.orderBy);
    const startOffset = statement.offset ?? 0;
    const sliced =
      statement.limit === null
        ? sorted.slice(startOffset)
        : sorted.slice(startOffset, startOffset + statement.limit);

    return {
      kind: "SELECT" as const,
      rows: sliced,
      usedIndex,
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

    const hasAggregates =
      (statement.groupBy !== undefined && statement.groupBy.length > 0) ||
      (statement.selectItems !== undefined &&
        statement.selectItems.some((item) => item.kind === "AGGREGATE"));

    if (hasAggregates) {
      return yield* executeAggregateSelect(reader, schema, statement);
    }

    if (statement.selectItems !== undefined) {
      for (const item of statement.selectItems) {
        if (item.kind === "COLUMN") {
          yield* findColumn(schema, item.column);
        }
      }
    } else if (statement.columns !== "*") {
      for (const colName of statement.columns) {
        yield* findColumn(schema, colName);
      }
    }

    const aliasToColumn = new Map<string, string>();
    if (statement.selectItems !== undefined) {
      for (const item of statement.selectItems) {
        if (item.kind === "COLUMN" && item.alias !== undefined) {
          aliasToColumn.set(item.alias, item.column);
        }
      }
    }

    const resolvedOrderBy: ReadonlyArray<OrderByClause> = statement.orderBy.map(
      (clause) => ({
        column: aliasToColumn.get(clause.column) ?? clause.column,
        direction: clause.direction,
      }),
    );

    for (const orderClause of resolvedOrderBy) {
      yield* findColumn(schema, orderClause.column);
    }

    const startOffset = statement.offset ?? 0;
    const pushdownLimit =
      statement.limit !== null ? startOffset + statement.limit : null;

    const { rows: filtered, usedIndex, orderSatisfied } =
      yield* filterMatchingRows(
        reader,
        schema,
        statement.where,
        resolvedOrderBy,
        pushdownLimit,
      );

    const sorted = orderSatisfied
      ? [...filtered]
      : sortRows(filtered, resolvedOrderBy);

    const sliced =
      statement.limit === null
        ? sorted.slice(startOffset)
        : sorted.slice(startOffset, startOffset + statement.limit);

    const projected =
      statement.selectItems !== undefined
        ? sliced.map((row) => {
            const projection: RowRecord = {};
            for (const item of statement.selectItems!) {
              if (item.kind === "COLUMN") {
                const outKey = item.alias ?? item.column;
                projection[outKey] = cloneSqlValue(row[item.column] ?? null);
              }
            }
            return projection;
          })
        : statement.columns === "*"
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

const explainConjunctivePlan = (
  reader: ReadableEngine,
  schema: TableSchema,
  where: WhereExpr | null,
  orderBy: ReadonlyArray<OrderByClause>,
  pushdownLimit: number | null,
  hasAggregates: boolean,
  groupBy: ReadonlyArray<string>,
): Effect.Effect<
  QueryPlan,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const { byColumn, hasResidualNonIndexClauses } =
      collectConjunctivePredicates(where);
    const secondaryIndexes = yield* reader.listIndexes(schema.name);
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
      let hasInList = false;
      if (prefixEqCount < columns.length) {
        const nextColName = columns[prefixEqCount]!;
        const nextPred = byColumn.get(nextColName);
        if (nextPred !== undefined) {
          hasLower = nextPred.lowers.length > 0;
          hasUpper = nextPred.uppers.length > 0;
          if (!hasLower && !hasUpper && nextPred.inLists.length > 0) {
            hasInList = true;
          }
        }
      }
      const hasRange = hasLower || hasUpper;

      const orderCheck = hasInList
        ? { matches: false, reverse: false }
        : checkIndexOrderMatch(columns, prefixEqCount, orderBy);
      const orderSatisfied =
        orderBy.length === 0
          ? false
          : orderCheck.matches ||
            (unique && prefixEqCount === columns.length);

      let score = 0;
      if (isPrimaryKey && prefixEqCount === 1) {
        score = 1000;
      } else if (unique && prefixEqCount === columns.length) {
        score = 900;
      } else {
        score += prefixEqCount * 100;
        if (hasLower && hasUpper) {
          score += 60;
        } else if (hasRange) {
          score += 40;
        } else if (hasInList) {
          score += 50;
        }
        if (orderCheck.matches) {
          score += 30;
        }
      }

      if (score <= 0) {
        return;
      }

      const coveredColumns = new Set<string>(columns.slice(0, prefixEqCount));
      if (hasRange || hasInList) {
        coveredColumns.add(columns[prefixEqCount]!);
      }

      let allWhereCovered = !hasResidualNonIndexClauses && !hasInList;
      for (const [colName, pred] of byColumn.entries()) {
        if (!coveredColumns.has(colName)) {
          allWhereCovered = false;
          break;
        }
        if (pred.equalities.length > 1 || pred.inLists.length > 0) {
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
        hasInList,
        orderSatisfied,
        reverse: orderCheck.reverse,
        canPushdownLimit,
        coveredColumns,
      });
    };

    evaluateCandidate(true, schema.primaryKey, [schema.primaryKey], true);
    for (const index of secondaryIndexes) {
      evaluateCandidate(false, index.name, index.columns, index.unique);
    }

    candidates.sort((a, b) => b.score - a.score);
    const best = candidates[0];

    if (best === undefined) {
      return {
        table: schema.name,
        scanType: "FULL_SCAN",
        usedIndex: null,
        indexColumns: [],
        prefixValues: [],
        rangeBounds: null,
        orderSatisfiedByIndex: false,
        reverse: false,
        limitPushdown: null,
        hasAggregates,
        groupBy,
      };
    }

    if (best.score < 900 && best.coveredColumns.size > 0) {
      const intersectingPlans: Array<CandidatePlan> = [best];
      const covered = new Set<string>(best.coveredColumns);

      for (let i = 1; i < candidates.length; i += 1) {
        const nextPlan = candidates[i]!;
        if (nextPlan.coveredColumns.size === 0) {
          continue;
        }
        let addsNewColumn = false;
        for (const col of nextPlan.coveredColumns) {
          if (!covered.has(col)) {
            addsNewColumn = true;
            break;
          }
        }
        if (addsNewColumn) {
          intersectingPlans.push(nextPlan);
          for (const col of nextPlan.coveredColumns) {
            covered.add(col);
          }
        }
      }

      if (intersectingPlans.length >= 2) {
        return {
          table: schema.name,
          scanType: "INDEX_INTERSECTION",
          usedIndex: intersectingPlans.map((p) => p.indexName).join("&"),
          indexColumns: Array.from(covered),
          prefixValues: [],
          rangeBounds: null,
          orderSatisfiedByIndex: false,
          reverse: false,
          limitPushdown: null,
          hasAggregates,
          groupBy,
        };
      }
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

    let rangeBounds: QueryPlanRangeBounds | null = null;
    if (best.hasRange) {
      const rangeColName = best.columns[best.prefixEqCount]!;
      const rangeColDef = yield* findColumn(schema, rangeColName);
      const resolved = yield* resolveTightestRangeBounds(
        schema.name,
        rangeColDef,
        byColumn.get(rangeColName)!,
      );
      rangeBounds = {
        column: rangeColName,
        lower: resolved.lower ?? null,
        upper: resolved.upper ?? null,
      };
    }

    const scanType: ScanType = best.isPrimaryKey
      ? best.prefixEqCount === 1
        ? "PRIMARY_KEY_LOOKUP"
        : best.hasInList
          ? "INDEX_IN"
          : "PRIMARY_KEY_RANGE"
      : best.hasInList
        ? "INDEX_IN"
        : best.hasRange
          ? "INDEX_RANGE"
          : "INDEX_SCAN";

    return {
      table: schema.name,
      scanType,
      usedIndex: best.indexName,
      indexColumns: [...best.columns],
      prefixValues,
      rangeBounds,
      orderSatisfiedByIndex: best.orderSatisfied,
      reverse: best.reverse,
      limitPushdown: best.canPushdownLimit ? pushdownLimit : null,
      hasAggregates,
      groupBy,
    };
  });

const explainSelectWithReader = (
  reader: ReadableEngine,
  statement: SelectStatement,
): Effect.Effect<
  ExplainResult,
  QueryExecutionError | SchemaError | TableNotFoundError | IndexNotFoundError
> =>
  Effect.gen(function* () {
    const schema = yield* reader.getTableSchema(statement.table);
    const groupBy = statement.groupBy ? [...statement.groupBy] : [];
    const hasAggregates =
      groupBy.length > 0 ||
      (statement.selectItems !== undefined &&
        statement.selectItems.some((item) => item.kind === "AGGREGATE"));
    const startOffset = statement.offset ?? 0;
    const pushdownLimit =
      !hasAggregates && statement.limit !== null
        ? startOffset + statement.limit
        : null;
    const orderForPlan = hasAggregates ? [] : statement.orderBy;

    if (
      statement.where !== null &&
      statement.where.kind === "LOGICAL" &&
      statement.where.operator === "OR"
    ) {
      const branches = flattenOrBranches(statement.where);
      const branchPlans: Array<QueryPlan> = [];
      let allIndexed = true;

      for (const branch of branches) {
        const plan = yield* explainConjunctivePlan(
          reader,
          schema,
          branch,
          [],
          null,
          hasAggregates,
          groupBy,
        );
        if (plan.usedIndex === null) {
          allIndexed = false;
          break;
        }
        branchPlans.push(plan);
      }

      if (allIndexed) {
        const names: Array<string> = [];
        const cols = new Set<string>();
        for (const p of branchPlans) {
          if (p.usedIndex !== null && !names.includes(p.usedIndex)) {
            names.push(p.usedIndex);
          }
          for (const col of p.indexColumns) {
            cols.add(col);
          }
        }
        return {
          kind: "EXPLAIN" as const,
          plan: {
            table: schema.name,
            scanType: "INDEX_UNION",
            usedIndex: names.join("|"),
            indexColumns: Array.from(cols),
            prefixValues: [],
            rangeBounds: null,
            orderSatisfiedByIndex: false,
            reverse: false,
            limitPushdown: null,
            hasAggregates,
            groupBy,
          },
        };
      }
    }

    const plan = yield* explainConjunctivePlan(
      reader,
      schema,
      statement.where,
      orderForPlan,
      pushdownLimit,
      hasAggregates,
      groupBy,
    );
    return {
      kind: "EXPLAIN" as const,
      plan,
    };
  });

export const executeStatementInTx = (
  tx: TransactionContext,
  statement: QueryStatement,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<QueryResult, Exclude<StatementExecutionError, StorageError>> =>
  Effect.gen(function* () {
    const bound = yield* bindStatementParams(statement, params);
    switch (bound.kind) {
      case "CREATE_TABLE":
        return yield* executeCreateTableInTx(tx, bound);
      case "DROP_TABLE":
        return yield* executeDropTableInTx(tx, bound);
      case "CREATE_INDEX":
        return yield* executeCreateIndexInTx(tx, bound);
      case "DROP_INDEX":
        return yield* executeDropIndexInTx(tx, bound);
      case "INSERT":
        return yield* executeInsertInTx(tx, bound);
      case "UPDATE":
        return yield* executeUpdateInTx(tx, bound);
      case "DELETE":
        return yield* executeDeleteInTx(tx, bound);
      case "SELECT":
        return yield* executeSelectWithReader(tx, bound);
      case "EXPLAIN":
        return yield* explainSelectWithReader(tx, bound.statement);
    }
  });

export const executeStatement = (
  statement: QueryStatement,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<QueryResult, StatementExecutionError, Engine> =>
  Effect.gen(function* () {
    const engine = yield* Engine;
    const bound = yield* bindStatementParams(statement, params);
    if (bound.kind === "SELECT") {
      return yield* executeSelectWithReader(engine, bound);
    }
    if (bound.kind === "EXPLAIN") {
      return yield* explainSelectWithReader(engine, bound.statement);
    }
    return yield* engine.transaction((tx) => executeStatementInTx(tx, bound));
  });

export const explainStatement = (
  statement: SelectStatement,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<ExplainResult, StatementExecutionError, Engine> =>
  Effect.map(
    executeStatement({ kind: "EXPLAIN", statement }, params),
    (res) => res as ExplainResult,
  );

export const explainSql = (
  sql: string,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<ExplainResult, SqlExecutionError, Engine> =>
  Effect.gen(function* () {
    const parsed = yield* parseSql(sql);
    if (parsed.kind === "EXPLAIN") {
      return yield* explainStatement(parsed.statement, params);
    }
    if (parsed.kind === "SELECT") {
      return yield* explainStatement(parsed, params);
    }
    return yield* Effect.fail(
      new QueryExecutionError({
        message: `EXPLAIN currently supports SELECT statements, received ${parsed.kind}`,
      }),
    );
  });

export const watchStatement = (
  statement: SelectStatement,
  params?: ReadonlyArray<SqlValue>,
): Stream.Stream<SelectResult, StatementExecutionError, Engine> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const engine = yield* Engine;
      const runOnce = Effect.map(
        executeStatement(statement, params),
        (res) => res as SelectResult,
      );
      const updates = engine
        .tableChanges(statement.table)
        .pipe(Stream.mapEffect(() => runOnce));
      return Stream.concat(Stream.fromEffect(runOnce), updates);
    }),
  );

export const watchSql = (
  sql: string,
  params?: ReadonlyArray<SqlValue>,
): Stream.Stream<SelectResult, SqlExecutionError, Engine> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const parsed = yield* parseSql(sql);
      if (parsed.kind !== "SELECT") {
        return yield* Effect.fail(
          new QueryExecutionError({
            message: `watchSql requires a SELECT statement, received ${parsed.kind}`,
          }),
        );
      }
      return watchStatement(parsed, params);
    }),
  );

export const executeSql = (
  sql: string,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<QueryResult, SqlExecutionError, Engine> =>
  Effect.gen(function* () {
    const statement = yield* parseSql(sql);
    return yield* executeStatement(statement, params);
  });

export const executeSqlInTx = (
  tx: TransactionContext,
  sql: string,
  params?: ReadonlyArray<SqlValue>,
): Effect.Effect<
  QueryResult,
  Exclude<StatementExecutionError, StorageError> | SqlLexError | SqlParseError
> =>
  Effect.gen(function* () {
    const statement = yield* parseSql(sql);
    return yield* executeStatementInTx(tx, statement, params);
  });
