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
  | { readonly kind: "BLOB"; readonly value: Uint8Array };

export type ComparisonOperator = "=" | "!=" | "<" | ">" | "<=" | ">=";

export type LogicalOperator = "AND" | "OR";

export type OrderDirection = "ASC" | "DESC";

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
  readonly where: WhereExpr | null;
  readonly orderBy: ReadonlyArray<OrderByClause>;
  readonly limit: number | null;
  readonly offset: number | null;
}

export type QueryStatement =
  | CreateTableStatement
  | CreateIndexStatement
  | DropIndexStatement
  | InsertStatement
  | UpdateStatement
  | DeleteStatement
  | SelectStatement;
