import type {
  IndexDefinition,
  SqlBoolean,
  TableSchema,
} from "../schema/types";

export type SqlLiteral =
  | { readonly kind: "NULL" }
  | { readonly kind: "INTEGER"; readonly value: bigint }
  | { readonly kind: "REAL"; readonly value: number }
  | { readonly kind: "TEXT"; readonly value: string }
  | { readonly kind: "BOOLEAN"; readonly value: SqlBoolean }
  | { readonly kind: "BLOB"; readonly value: Uint8Array }
  | { readonly kind: "PARAM"; readonly index: number };

export type ComparisonOperator = "=" | "!=" | "<" | ">" | "<=" | ">=";

export type LogicalOperator = "AND" | "OR";

export type OrderDirection = "ASC" | "DESC";

export type AggregateFunction = "COUNT" | "SUM" | "MIN" | "MAX" | "AVG";

export type SelectItem =
  | {
      readonly kind: "COLUMN";
      readonly column: string;
      readonly alias?: string;
    }
  | {
      readonly kind: "AGGREGATE";
      readonly fn: AggregateFunction;
      readonly column: string | "*";
      readonly alias?: string;
    };

export type HavingTarget =
  | { readonly kind: "COLUMN"; readonly column: string }
  | {
      readonly kind: "AGGREGATE";
      readonly fn: AggregateFunction;
      readonly column: string | "*";
    };

export type HavingExpr =
  | {
      readonly kind: "COMPARE";
      readonly target: HavingTarget;
      readonly operator: ComparisonOperator;
      readonly value: SqlLiteral;
    }
  | {
      readonly kind: "LOGICAL";
      readonly operator: LogicalOperator;
      readonly left: HavingExpr;
      readonly right: HavingExpr;
    };

export type WhereExpr =
  | {
      readonly kind: "COMPARE";
      readonly column: string;
      readonly operator: ComparisonOperator;
      readonly value: SqlLiteral;
    }
  | {
      readonly kind: "IS_NULL";
      readonly column: string;
      readonly negated: boolean;
    }
  | {
      readonly kind: "BETWEEN";
      readonly column: string;
      readonly low: SqlLiteral;
      readonly high: SqlLiteral;
      readonly negated: boolean;
    }
  | {
      readonly kind: "IN";
      readonly column: string;
      readonly values: ReadonlyArray<SqlLiteral>;
      readonly negated: boolean;
    }
  | {
      readonly kind: "LIKE";
      readonly column: string;
      readonly pattern: SqlLiteral;
      readonly negated: boolean;
    }
  | {
      readonly kind: "LOGICAL";
      readonly operator: LogicalOperator;
      readonly left: WhereExpr;
      readonly right: WhereExpr;
    };

export interface ColumnAssignment {
  readonly column: string;
  readonly value: SqlLiteral;
}

export interface OrderByClause {
  readonly column: string;
  readonly direction: OrderDirection;
}

export interface CreateTableStatement {
  readonly kind: "CREATE_TABLE";
  readonly schema: TableSchema;
  readonly ifNotExists?: boolean;
}

export interface DropTableStatement {
  readonly kind: "DROP_TABLE";
  readonly table: string;
  readonly ifExists: boolean;
}

export interface CreateIndexStatement {
  readonly kind: "CREATE_INDEX";
  readonly table: string;
  readonly index: IndexDefinition;
}

export interface DropIndexStatement {
  readonly kind: "DROP_INDEX";
  readonly indexName: string;
  readonly table: string | null;
}

export interface InsertStatement {
  readonly kind: "INSERT";
  readonly table: string;
  readonly columns: ReadonlyArray<string>;
  readonly values: ReadonlyArray<SqlLiteral>;
}

export interface UpdateStatement {
  readonly kind: "UPDATE";
  readonly table: string;
  readonly assignments: ReadonlyArray<ColumnAssignment>;
  readonly where: WhereExpr | null;
}

export interface DeleteStatement {
  readonly kind: "DELETE";
  readonly table: string;
  readonly where: WhereExpr | null;
}

export interface SelectStatement {
  readonly kind: "SELECT";
  readonly table: string;
  readonly columns: ReadonlyArray<string> | "*";
  readonly selectItems?: ReadonlyArray<SelectItem>;
  readonly where: WhereExpr | null;
  readonly groupBy?: ReadonlyArray<string>;
  readonly having?: HavingExpr | null;
  readonly orderBy: ReadonlyArray<OrderByClause>;
  readonly limit: number | null;
  readonly offset: number | null;
}

export interface ExplainStatement {
  readonly kind: "EXPLAIN";
  readonly statement: SelectStatement;
}

export type QueryStatement =
  | CreateTableStatement
  | DropTableStatement
  | CreateIndexStatement
  | DropIndexStatement
  | InsertStatement
  | UpdateStatement
  | DeleteStatement
  | SelectStatement
  | ExplainStatement;
