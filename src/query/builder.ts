import { Effect } from "effect";
import type { Engine, TransactionContext } from "../engine/engine";
import type {
  ColumnDefinition,
  ColumnType,
  SqlBoolean,
  SqlValue,
} from "../schema/types";
import type { StorageError } from "../storage/adapter";
import type {
  AggregateFunction,
  ColumnAssignment,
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
  OrderDirection,
  SelectItem,
  SelectStatement,
  SqlLiteral,
  UpdateStatement,
  WhereExpr,
} from "./ast";
import {
  executeStatement,
  executeStatementInTx,
  explainStatement,
  type CreateIndexResult,
  type CreateTableResult,
  type DeleteResult,
  type DropIndexResult,
  type DropTableResult,
  type ExplainResult,
  type InsertResult,
  type SelectResult,
  type StatementExecutionError,
  type UpdateResult,
} from "./executor";

export type LiteralInput =
  | SqlLiteral
  | bigint
  | string
  | number
  | Uint8Array
  | null;

const isSqlLiteral = (value: LiteralInput): value is SqlLiteral =>
  value !== null &&
  typeof value === "object" &&
  !(value instanceof Uint8Array) &&
  "kind" in value;

export const nullLit = (): SqlLiteral => ({ kind: "NULL" });

export const intLit = (value: bigint): SqlLiteral => ({
  kind: "INTEGER",
  value,
});

export const realLit = (value: number): SqlLiteral => ({
  kind: "REAL",
  value,
});

export const textLit = (value: string): SqlLiteral => ({
  kind: "TEXT",
  value,
});

export const boolLit = (value: SqlBoolean | boolean): SqlLiteral => ({
  kind: "BOOLEAN",
  value: typeof value === "boolean" ? (value ? 1 : 0) : value,
});

export const blobLit = (value: Uint8Array): SqlLiteral => ({
  kind: "BLOB",
  value: value.slice(),
});

export const param = (index: number): SqlLiteral => ({
  kind: "PARAM",
  index,
});

export const lit = (value: LiteralInput): SqlLiteral => {
  if (isSqlLiteral(value)) {
    return value;
  }
  if (value === null) {
    return nullLit();
  }
  if (typeof value === "bigint") {
    return intLit(value);
  }
  if (typeof value === "string") {
    return textLit(value);
  }
  if (typeof value === "number") {
    return realLit(value);
  }
  return blobLit(value);
};

const compare = (
  column: string,
  operator: ComparisonOperator,
  value: LiteralInput,
): WhereExpr => ({
  kind: "COMPARE",
  column,
  operator,
  value: lit(value),
});

export const eq = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, "=", value);

export const neq = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, "!=", value);

export const lt = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, "<", value);

export const gt = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, ">", value);

export const lte = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, "<=", value);

export const gte = (column: string, value: LiteralInput): WhereExpr =>
  compare(column, ">=", value);

export const isNull = (column: string): WhereExpr => ({
  kind: "IS_NULL",
  column,
  negated: false,
});

export const isNotNull = (column: string): WhereExpr => ({
  kind: "IS_NULL",
  column,
  negated: true,
});

export const between = (
  column: string,
  low: LiteralInput,
  high: LiteralInput,
): WhereExpr => ({
  kind: "BETWEEN",
  column,
  low: lit(low),
  high: lit(high),
  negated: false,
});

export const notBetween = (
  column: string,
  low: LiteralInput,
  high: LiteralInput,
): WhereExpr => ({
  kind: "BETWEEN",
  column,
  low: lit(low),
  high: lit(high),
  negated: true,
});

export const inList = (
  column: string,
  values: ReadonlyArray<LiteralInput>,
): WhereExpr => ({
  kind: "IN",
  column,
  values: values.map(lit),
  negated: false,
});

export const notInList = (
  column: string,
  values: ReadonlyArray<LiteralInput>,
): WhereExpr => ({
  kind: "IN",
  column,
  values: values.map(lit),
  negated: true,
});

export const like = (column: string, pattern: LiteralInput): WhereExpr => ({
  kind: "LIKE",
  column,
  pattern: lit(pattern),
  negated: false,
});

export const notLike = (column: string, pattern: LiteralInput): WhereExpr => ({
  kind: "LIKE",
  column,
  pattern: lit(pattern),
  negated: true,
});

export const and = (
  left: WhereExpr,
  right: WhereExpr,
  ...rest: ReadonlyArray<WhereExpr>
): WhereExpr =>
  rest.reduce<WhereExpr>(
    (acc, next) => ({
      kind: "LOGICAL",
      operator: "AND",
      left: acc,
      right: next,
    }),
    {
      kind: "LOGICAL",
      operator: "AND",
      left,
      right,
    },
  );

export const or = (
  left: WhereExpr,
  right: WhereExpr,
  ...rest: ReadonlyArray<WhereExpr>
): WhereExpr =>
  rest.reduce<WhereExpr>(
    (acc, next) => ({
      kind: "LOGICAL",
      operator: "OR",
      left: acc,
      right: next,
    }),
    {
      kind: "LOGICAL",
      operator: "OR",
      left,
      right,
    },
  );

export const colItem = (column: string, alias?: string): SelectItem => ({
  kind: "COLUMN",
  column,
  ...(alias !== undefined ? { alias } : {}),
});

const aggItem = (
  fn: AggregateFunction,
  column: string | "*",
  alias?: string,
): SelectItem => ({
  kind: "AGGREGATE",
  fn,
  column,
  ...(alias !== undefined ? { alias } : {}),
});

export const count = (column: string | "*" = "*", alias?: string): SelectItem =>
  aggItem("COUNT", column, alias);

export const sum = (column: string, alias?: string): SelectItem =>
  aggItem("SUM", column, alias);

export const min = (column: string, alias?: string): SelectItem =>
  aggItem("MIN", column, alias);

export const max = (column: string, alias?: string): SelectItem =>
  aggItem("MAX", column, alias);

export const avg = (column: string, alias?: string): SelectItem =>
  aggItem("AVG", column, alias);

export const havingAgg = (
  fn: AggregateFunction,
  column: string | "*",
  operator: ComparisonOperator,
  value: LiteralInput,
): HavingExpr => ({
  kind: "COMPARE",
  target: { kind: "AGGREGATE", fn, column },
  operator,
  value: lit(value),
});

export const havingCol = (
  column: string,
  operator: ComparisonOperator,
  value: LiteralInput,
): HavingExpr => ({
  kind: "COMPARE",
  target: { kind: "COLUMN", column },
  operator,
  value: lit(value),
});

export const havingAnd = (left: HavingExpr, right: HavingExpr): HavingExpr => ({
  kind: "LOGICAL",
  operator: "AND",
  left,
  right,
});

export const havingOr = (left: HavingExpr, right: HavingExpr): HavingExpr => ({
  kind: "LOGICAL",
  operator: "OR",
  left,
  right,
});

export const havingCompare = (
  target: HavingTarget,
  operator: ComparisonOperator,
  value: LiteralInput,
): HavingExpr => ({
  kind: "COMPARE",
  target,
  operator,
  value: lit(value),
});

export interface ColumnBuilderOptions {
  readonly nullable?: boolean;
  readonly primaryKey?: boolean;
  readonly indexed?: boolean;
}

export class CreateTableBuilder {
  constructor(
    private readonly tableName: string,
    private readonly cols: ReadonlyArray<ColumnDefinition> = [],
    private readonly pk: string = "",
    private readonly idxs: ReadonlyArray<string> = [],
    private readonly shouldSkipIfExists: boolean = false,
  ) {}

  ifNotExists(enabled: boolean = true): CreateTableBuilder {
    return new CreateTableBuilder(
      this.tableName,
      this.cols,
      this.pk,
      this.idxs,
      enabled,
    );
  }

  column(
    name: string,
    type: ColumnType,
    options: ColumnBuilderOptions = {},
  ): CreateTableBuilder {
    const isPrimary = options.primaryKey === true;
    const nullable = isPrimary ? false : (options.nullable ?? true);
    const nextCols = [...this.cols, { name, type, nullable }];
    const nextPk = isPrimary ? name : this.pk;
    const nextIdxs =
      options.indexed === true ? [...this.idxs, name] : this.idxs;
    return new CreateTableBuilder(
      this.tableName,
      nextCols,
      nextPk,
      nextIdxs,
      this.shouldSkipIfExists,
    );
  }

  primaryKey(columnName: string): CreateTableBuilder {
    return new CreateTableBuilder(
      this.tableName,
      this.cols.map((col) =>
        col.name === columnName ? { ...col, nullable: false } : col,
      ),
      columnName,
      this.idxs,
      this.shouldSkipIfExists,
    );
  }

  index(columnName: string): CreateTableBuilder {
    return new CreateTableBuilder(
      this.tableName,
      this.cols,
      this.pk,
      [...this.idxs, columnName],
      this.shouldSkipIfExists,
    );
  }

  toAst(): CreateTableStatement {
    return {
      kind: "CREATE_TABLE",
      schema: {
        name: this.tableName,
        primaryKey: this.pk,
        columns: this.cols,
        indexes: this.idxs,
      },
      ...(this.shouldSkipIfExists ? { ifNotExists: true } : {}),
    };
  }

  execute(): Effect.Effect<CreateTableResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst()),
      (result) => result as CreateTableResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
  ): Effect.Effect<
    CreateTableResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst()),
      (result) => result as CreateTableResult,
    );
  }
}

export class DropTableBuilder {
  constructor(
    private readonly tableName: string,
    private readonly ignoreMissing: boolean = false,
  ) {}

  ifExists(enabled: boolean = true): DropTableBuilder {
    return new DropTableBuilder(this.tableName, enabled);
  }

  toAst(): DropTableStatement {
    return {
      kind: "DROP_TABLE",
      table: this.tableName,
      ifExists: this.ignoreMissing,
    };
  }

  execute(): Effect.Effect<DropTableResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst()),
      (result) => result as DropTableResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
  ): Effect.Effect<
    DropTableResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst()),
      (result) => result as DropTableResult,
    );
  }
}

export class CreateIndexBuilder {
  constructor(
    private readonly indexName: string,
    private readonly tableName: string = "",
    private readonly cols: ReadonlyArray<string> = [],
    private readonly isUnique: boolean = false,
  ) {}

  on(tableName: string, ...columns: ReadonlyArray<string>): CreateIndexBuilder {
    return new CreateIndexBuilder(
      this.indexName,
      tableName,
      columns,
      this.isUnique,
    );
  }

  unique(enabled: boolean = true): CreateIndexBuilder {
    return new CreateIndexBuilder(
      this.indexName,
      this.tableName,
      this.cols,
      enabled,
    );
  }

  toAst(): CreateIndexStatement {
    return {
      kind: "CREATE_INDEX",
      table: this.tableName,
      index: {
        name: this.indexName,
        columns: this.cols,
        unique: this.isUnique,
      },
    };
  }

  execute(): Effect.Effect<CreateIndexResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst()),
      (result) => result as CreateIndexResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
  ): Effect.Effect<
    CreateIndexResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst()),
      (result) => result as CreateIndexResult,
    );
  }
}

export class DropIndexBuilder {
  constructor(
    private readonly indexName: string,
    private readonly tableName: string | null = null,
  ) {}

  on(tableName: string): DropIndexBuilder {
    return new DropIndexBuilder(this.indexName, tableName);
  }

  toAst(): DropIndexStatement {
    return {
      kind: "DROP_INDEX",
      indexName: this.indexName,
      table: this.tableName,
    };
  }

  execute(): Effect.Effect<DropIndexResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst()),
      (result) => result as DropIndexResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
  ): Effect.Effect<
    DropIndexResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst()),
      (result) => result as DropIndexResult,
    );
  }
}

export class InsertBuilder {
  constructor(
    private readonly tableName: string,
    private readonly cols: ReadonlyArray<string> = [],
    private readonly vals: ReadonlyArray<SqlLiteral> = [],
  ) {}

  values(record: Record<string, LiteralInput>): InsertBuilder {
    const entries = Object.entries(record);
    return new InsertBuilder(
      this.tableName,
      entries.map(([key]) => key),
      entries.map(([, value]) => lit(value)),
    );
  }

  toAst(): InsertStatement {
    return {
      kind: "INSERT",
      table: this.tableName,
      columns: this.cols,
      values: this.vals,
    };
  }

  execute(
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<InsertResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst(), params),
      (result) => result as InsertResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<
    InsertResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst(), params),
      (result) => result as InsertResult,
    );
  }
}

export class UpdateBuilder {
  constructor(
    private readonly tableName: string,
    private readonly assignments: ReadonlyArray<ColumnAssignment> = [],
    private readonly whereExpr: WhereExpr | null = null,
  ) {}

  set(record: Record<string, LiteralInput>): UpdateBuilder {
    const nextAssignments: ReadonlyArray<ColumnAssignment> = Object.entries(
      record,
    ).map(([column, value]) => ({
      column,
      value: lit(value),
    }));
    return new UpdateBuilder(
      this.tableName,
      [...this.assignments, ...nextAssignments],
      this.whereExpr,
    );
  }

  where(expr: WhereExpr): UpdateBuilder {
    return new UpdateBuilder(this.tableName, this.assignments, expr);
  }

  toAst(): UpdateStatement {
    return {
      kind: "UPDATE",
      table: this.tableName,
      assignments: this.assignments,
      where: this.whereExpr,
    };
  }

  execute(
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<UpdateResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst(), params),
      (result) => result as UpdateResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<
    UpdateResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst(), params),
      (result) => result as UpdateResult,
    );
  }
}

export class DeleteBuilder {
  constructor(
    private readonly tableName: string,
    private readonly whereExpr: WhereExpr | null = null,
  ) {}

  where(expr: WhereExpr): DeleteBuilder {
    return new DeleteBuilder(this.tableName, expr);
  }

  toAst(): DeleteStatement {
    return {
      kind: "DELETE",
      table: this.tableName,
      where: this.whereExpr,
    };
  }

  execute(
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<DeleteResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst(), params),
      (result) => result as DeleteResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<
    DeleteResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst(), params),
      (result) => result as DeleteResult,
    );
  }
}

export class SelectBuilder {
  constructor(
    private readonly tableName: string,
    private readonly selectedColumns: ReadonlyArray<string> | "*" = "*",
    private readonly selectedItems: ReadonlyArray<SelectItem> | undefined = undefined,
    private readonly whereExpr: WhereExpr | null = null,
    private readonly groupByCols: ReadonlyArray<string> | undefined = undefined,
    private readonly havingExpr: HavingExpr | null | undefined = undefined,
    private readonly orderClauses: ReadonlyArray<OrderByClause> = [],
    private readonly limitValue: number | null = null,
    private readonly offsetValue: number | null = null,
  ) {}

  columns(...cols: ReadonlyArray<string>): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      cols,
      undefined,
      this.whereExpr,
      this.groupByCols,
      this.havingExpr,
      this.orderClauses,
      this.limitValue,
      this.offsetValue,
    );
  }

  select(...items: ReadonlyArray<SelectItem | string>): SelectBuilder {
    const normalized: ReadonlyArray<SelectItem> = items.map((item) =>
      typeof item === "string" ? { kind: "COLUMN", column: item } : item,
    );
    const colNames = normalized.map((item) =>
      item.alias !== undefined
        ? item.alias
        : item.kind === "COLUMN"
          ? item.column
          : `${item.fn}(${item.column})`,
    );
    return new SelectBuilder(
      this.tableName,
      colNames,
      normalized,
      this.whereExpr,
      this.groupByCols,
      this.havingExpr,
      this.orderClauses,
      this.limitValue,
      this.offsetValue,
    );
  }

  where(expr: WhereExpr): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      expr,
      this.groupByCols,
      this.havingExpr,
      this.orderClauses,
      this.limitValue,
      this.offsetValue,
    );
  }

  groupBy(...cols: ReadonlyArray<string>): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      this.whereExpr,
      cols,
      this.havingExpr,
      this.orderClauses,
      this.limitValue,
      this.offsetValue,
    );
  }

  having(expr: HavingExpr): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      this.whereExpr,
      this.groupByCols,
      expr,
      this.orderClauses,
      this.limitValue,
      this.offsetValue,
    );
  }

  orderBy(column: string, direction: OrderDirection = "ASC"): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      this.whereExpr,
      this.groupByCols,
      this.havingExpr,
      [...this.orderClauses, { column, direction }],
      this.limitValue,
      this.offsetValue,
    );
  }

  limit(count: number): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      this.whereExpr,
      this.groupByCols,
      this.havingExpr,
      this.orderClauses,
      count,
      this.offsetValue,
    );
  }

  offset(count: number): SelectBuilder {
    return new SelectBuilder(
      this.tableName,
      this.selectedColumns,
      this.selectedItems,
      this.whereExpr,
      this.groupByCols,
      this.havingExpr,
      this.orderClauses,
      this.limitValue,
      count,
    );
  }

  toAst(): SelectStatement {
    return {
      kind: "SELECT",
      table: this.tableName,
      columns: this.selectedColumns,
      ...(this.selectedItems !== undefined
        ? { selectItems: this.selectedItems }
        : {}),
      where: this.whereExpr,
      ...(this.groupByCols !== undefined ? { groupBy: this.groupByCols } : {}),
      ...(this.havingExpr !== undefined ? { having: this.havingExpr } : {}),
      orderBy: this.orderClauses,
      limit: this.limitValue,
      offset: this.offsetValue,
    };
  }

  execute(
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<SelectResult, StatementExecutionError, Engine> {
    return Effect.map(
      executeStatement(this.toAst(), params),
      (result) => result as SelectResult,
    );
  }

  executeInTx(
    tx: TransactionContext,
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<
    SelectResult,
    Exclude<StatementExecutionError, StorageError>
  > {
    return Effect.map(
      executeStatementInTx(tx, this.toAst(), params),
      (result) => result as SelectResult,
    );
  }

  explain(
    params?: ReadonlyArray<SqlValue>,
  ): Effect.Effect<ExplainResult, StatementExecutionError, Engine> {
    return explainStatement(this.toAst(), params);
  }
}

export const explainSelect = (builder: SelectBuilder): ExplainStatement => ({
  kind: "EXPLAIN",
  statement: builder.toAst(),
});

export const createTable = (tableName: string): CreateTableBuilder =>
  new CreateTableBuilder(tableName);

export const dropTable = (tableName: string): DropTableBuilder =>
  new DropTableBuilder(tableName);

export const createIndex = (indexName: string): CreateIndexBuilder =>
  new CreateIndexBuilder(indexName);

export const dropIndex = (
  indexName: string,
  tableName?: string,
): DropIndexBuilder => new DropIndexBuilder(indexName, tableName ?? null);

export const insertInto = (tableName: string): InsertBuilder =>
  new InsertBuilder(tableName);

export const updateTable = (tableName: string): UpdateBuilder =>
  new UpdateBuilder(tableName);

export const deleteFrom = (tableName: string): DeleteBuilder =>
  new DeleteBuilder(tableName);

export const selectFrom = (tableName: string): SelectBuilder =>
  new SelectBuilder(tableName);
