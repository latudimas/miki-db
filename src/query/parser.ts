import { Effect } from "effect";
import type { ColumnDefinition, ColumnType } from "../schema/types";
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
  QueryStatement,
  SelectItem,
  SelectStatement,
  SqlLiteral,
  UpdateStatement,
  WhereExpr,
} from "./ast";
import { SqlLexError, SqlParseError } from "./errors";
import { tokenizeSql, type SqlToken, type TokenKind } from "./lexer";

const decodeHexBytes = (hex: string): Uint8Array => {
  const bytes = new Uint8Array(hex.length / 2);
  for (let index = 0; index < bytes.byteLength; index += 1) {
    bytes[index] = Number.parseInt(hex.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
};

const isColumnTypeKeyword = (value: string): value is ColumnType =>
  value === "INTEGER" ||
  value === "TEXT" ||
  value === "REAL" ||
  value === "BLOB" ||
  value === "BOOLEAN";

const isAggregateKeyword = (value: string): value is AggregateFunction =>
  value === "COUNT" ||
  value === "SUM" ||
  value === "MIN" ||
  value === "MAX" ||
  value === "AVG";

class SqlParser {
  private index = 0;
  private nextParamIndex = 0;

  constructor(private readonly tokens: ReadonlyArray<SqlToken>) {}

  parseStatement(): Effect.Effect<QueryStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      const token = this.peek();
      if (token.kind !== "KEYWORD") {
        return yield* this.failAt(
          token,
          `Expected SQL statement keyword, found '${token.value || token.kind}'`,
        );
      }

      let statement: QueryStatement;
      switch (token.value) {
        case "CREATE":
          statement = yield* this.parseCreate();
          break;
        case "DROP":
          statement = yield* this.parseDrop();
          break;
        case "INSERT":
          statement = yield* this.parseInsert();
          break;
        case "UPDATE":
          statement = yield* this.parseUpdate();
          break;
        case "DELETE":
          statement = yield* this.parseDelete();
          break;
        case "SELECT":
          statement = yield* this.parseSelect();
          break;
        case "EXPLAIN":
          statement = yield* this.parseExplain();
          break;
        default:
          return yield* this.failAt(
            token,
            `Unsupported SQL statement keyword '${token.value}'`,
          );
      }

      if (this.peek().kind === "SEMICOLON") {
        this.advance();
      }
      if (this.peek().kind !== "EOF") {
        return yield* this.failAt(
          this.peek(),
          `Unexpected trailing token '${this.peek().value}'`,
        );
      }

      return statement;
    });
  }

  private parseCreate(): Effect.Effect<
    CreateTableStatement | CreateIndexStatement,
    SqlParseError
  > {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("CREATE");
      const next = this.peek();
      if (next.kind === "KEYWORD" && next.value === "TABLE") {
        return yield* this.parseCreateTableBody();
      }
      if (
        next.kind === "KEYWORD" &&
        (next.value === "INDEX" || next.value === "UNIQUE")
      ) {
        return yield* this.parseCreateIndexBody();
      }
      return yield* this.failAt(
        next,
        `Expected TABLE, INDEX, or UNIQUE after CREATE, found '${next.value || next.kind}'`,
      );
    });
  }

  private parseDrop(): Effect.Effect<
    DropTableStatement | DropIndexStatement,
    SqlParseError
  > {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("DROP");
      const next = this.peek();
      if (next.kind === "KEYWORD" && next.value === "TABLE") {
        this.advance();
        let ifExists = false;
        if (this.matchKeyword("IF")) {
          yield* this.expectKeyword("EXISTS");
          ifExists = true;
        }
        const table = yield* this.expectIdentifier();
        return {
          kind: "DROP_TABLE",
          table,
          ifExists,
        };
      }
      if (next.kind === "KEYWORD" && next.value === "INDEX") {
        this.advance();
        const indexName = yield* this.expectIdentifier();
        let table: string | null = null;
        if (this.matchKeyword("ON")) {
          table = yield* this.expectIdentifier();
        }
        return {
          kind: "DROP_INDEX",
          indexName,
          table,
        };
      }
      return yield* this.failAt(
        next,
        `Expected TABLE or INDEX after DROP, found '${next.value || next.kind}'`,
      );
    });
  }

  private parseCreateIndexBody(): Effect.Effect<
    CreateIndexStatement,
    SqlParseError
  > {
    return Effect.gen({ self: this }, function* () {
      const unique = this.matchKeyword("UNIQUE");
      yield* this.expectKeyword("INDEX");
      const indexName = yield* this.expectIdentifier();
      yield* this.expectKeyword("ON");
      const table = yield* this.expectIdentifier();
      yield* this.expectKind("LPAREN");

      const columns: Array<string> = [];
      while (true) {
        columns.push(yield* this.expectIdentifier());
        if (this.peek().kind === "COMMA") {
          this.advance();
          continue;
        }
        break;
      }
      yield* this.expectKind("RPAREN");

      return {
        kind: "CREATE_INDEX",
        table,
        index: {
          name: indexName,
          columns,
          unique,
        },
      };
    });
  }

  private parseCreateTableBody(): Effect.Effect<
    CreateTableStatement,
    SqlParseError
  > {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("TABLE");
      let ifNotExists = false;
      if (this.matchKeyword("IF")) {
        yield* this.expectKeyword("NOT");
        yield* this.expectKeyword("EXISTS");
        ifNotExists = true;
      }
      const tableName = yield* this.expectIdentifier();
      yield* this.expectKind("LPAREN");

      const columns: Array<ColumnDefinition> = [];
      const indexes: Array<string> = [];
      let primaryKey: string | null = null;

      while (true) {
        const colName = yield* this.expectIdentifier();
        const typeToken = this.peek();
        if (typeToken.kind !== "KEYWORD" || !isColumnTypeKeyword(typeToken.value)) {
          return yield* this.failAt(
            typeToken,
            `Expected column type (INTEGER, TEXT, REAL, BLOB, BOOLEAN), found '${typeToken.value || typeToken.kind}'`,
          );
        }
        this.advance();
        const colType: ColumnType = typeToken.value;

        let nullable = true;
        let isPrimary = false;
        let isIndexed = false;

        while (true) {
          const next = this.peek();
          if (next.kind === "KEYWORD" && next.value === "PRIMARY") {
            this.advance();
            yield* this.expectKeyword("KEY");
            isPrimary = true;
            nullable = false;
            continue;
          }
          if (next.kind === "KEYWORD" && next.value === "NOT") {
            this.advance();
            yield* this.expectKeyword("NULL");
            nullable = false;
            continue;
          }
          if (next.kind === "KEYWORD" && next.value === "NULL") {
            this.advance();
            nullable = true;
            continue;
          }
          if (next.kind === "KEYWORD" && next.value === "INDEX") {
            this.advance();
            isIndexed = true;
            continue;
          }
          break;
        }

        if (isPrimary) {
          if (primaryKey !== null) {
            return yield* this.failAt(
              this.peek(),
              `Table ${tableName} declares multiple PRIMARY KEY columns`,
            );
          }
          primaryKey = colName;
        }
        if (isIndexed) {
          indexes.push(colName);
        }
        columns.push({
          name: colName,
          type: colType,
          nullable,
        });

        if (this.peek().kind === "COMMA") {
          this.advance();
          continue;
        }
        break;
      }

      yield* this.expectKind("RPAREN");

      if (primaryKey === null) {
        return yield* this.failAt(
          this.peek(),
          `Table ${tableName} must declare a PRIMARY KEY column`,
        );
      }

      return {
        kind: "CREATE_TABLE",
        schema: {
          name: tableName,
          primaryKey,
          columns,
          indexes,
        },
        ...(ifNotExists ? { ifNotExists: true } : {}),
      };
    });
  }

  private parseInsert(): Effect.Effect<InsertStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("INSERT");
      yield* this.expectKeyword("INTO");
      const table = yield* this.expectIdentifier();
      yield* this.expectKind("LPAREN");

      const columns: Array<string> = [];
      while (true) {
        columns.push(yield* this.expectIdentifier());
        if (this.peek().kind === "COMMA") {
          this.advance();
          continue;
        }
        break;
      }
      yield* this.expectKind("RPAREN");
      yield* this.expectKeyword("VALUES");
      yield* this.expectKind("LPAREN");

      const values: Array<SqlLiteral> = [];
      while (true) {
        values.push(yield* this.parseLiteral());
        if (this.peek().kind === "COMMA") {
          this.advance();
          continue;
        }
        break;
      }
      yield* this.expectKind("RPAREN");

      if (columns.length !== values.length) {
        return yield* this.failAt(
          this.peek(),
          `INSERT column count (${columns.length}) does not match VALUES count (${values.length})`,
        );
      }

      return {
        kind: "INSERT",
        table,
        columns,
        values,
      };
    });
  }

  private parseUpdate(): Effect.Effect<UpdateStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("UPDATE");
      const table = yield* this.expectIdentifier();
      yield* this.expectKeyword("SET");

      const assignments: Array<ColumnAssignment> = [];
      while (true) {
        const column = yield* this.expectIdentifier();
        const opToken = this.peek();
        if (opToken.kind !== "OPERATOR" || opToken.value !== "=") {
          return yield* this.failAt(
            opToken,
            `Expected '=' in SET assignment for column ${column}`,
          );
        }
        this.advance();
        const value = yield* this.parseLiteral();
        assignments.push({ column, value });

        if (this.peek().kind === "COMMA") {
          this.advance();
          continue;
        }
        break;
      }

      let where: WhereExpr | null = null;
      if (this.matchKeyword("WHERE")) {
        where = yield* this.parseOrExpr();
      }

      return {
        kind: "UPDATE",
        table,
        assignments,
        where,
      };
    });
  }

  private parseDelete(): Effect.Effect<DeleteStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("DELETE");
      yield* this.expectKeyword("FROM");
      const table = yield* this.expectIdentifier();

      let where: WhereExpr | null = null;
      if (this.matchKeyword("WHERE")) {
        where = yield* this.parseOrExpr();
      }

      return {
        kind: "DELETE",
        table,
        where,
      };
    });
  }

  private parseAggregateCall(): Effect.Effect<
    { readonly fn: AggregateFunction; readonly column: string | "*" },
    SqlParseError
  > {
    return Effect.gen({ self: this }, function* () {
      const fnToken = this.peek();
      if (fnToken.kind !== "KEYWORD" || !isAggregateKeyword(fnToken.value)) {
        return yield* this.failAt(
          fnToken,
          `Expected aggregate function, found '${fnToken.value || fnToken.kind}'`,
        );
      }
      const fn: AggregateFunction = fnToken.value;
      this.advance();
      yield* this.expectKind("LPAREN");
      let column: string | "*";
      if (this.peek().kind === "STAR") {
        if (fn !== "COUNT") {
          return yield* this.failAt(
            this.peek(),
            `Only COUNT(*) supports '*' argument`,
          );
        }
        this.advance();
        column = "*";
      } else {
        column = yield* this.expectIdentifier();
      }
      yield* this.expectKind("RPAREN");
      return { fn, column };
    });
  }

  private parseExplain(): Effect.Effect<ExplainStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("EXPLAIN");
      const inner = yield* this.parseSelect();
      return {
        kind: "EXPLAIN",
        statement: inner,
      };
    });
  }

  private parseSelect(): Effect.Effect<SelectStatement, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.expectKeyword("SELECT");

      let columns: ReadonlyArray<string> | "*";
      let selectItems: Array<SelectItem> | undefined;

      if (this.peek().kind === "STAR") {
        this.advance();
        columns = "*";
      } else {
        const parsedItems: Array<SelectItem> = [];
        let hasAggregateOrAlias = false;

        while (true) {
          const next = this.peek();
          if (next.kind === "KEYWORD" && isAggregateKeyword(next.value)) {
            hasAggregateOrAlias = true;
            const agg = yield* this.parseAggregateCall();
            let alias: string | undefined;
            if (this.matchKeyword("AS")) {
              alias = yield* this.expectIdentifier();
            }
            parsedItems.push({
              kind: "AGGREGATE",
              fn: agg.fn,
              column: agg.column,
              ...(alias !== undefined ? { alias } : {}),
            });
          } else {
            const colName = yield* this.expectIdentifier();
            let alias: string | undefined;
            if (this.matchKeyword("AS")) {
              hasAggregateOrAlias = true;
              alias = yield* this.expectIdentifier();
            }
            parsedItems.push({
              kind: "COLUMN",
              column: colName,
              ...(alias !== undefined ? { alias } : {}),
            });
          }

          if (this.peek().kind === "COMMA") {
            this.advance();
            continue;
          }
          break;
        }

        if (hasAggregateOrAlias) {
          selectItems = parsedItems;
          columns = parsedItems.map((item) =>
            item.alias !== undefined
              ? item.alias
              : item.kind === "COLUMN"
                ? item.column
                : `${item.fn}(${item.column})`,
          );
        } else {
          columns = parsedItems.map((item) =>
            item.kind === "COLUMN" ? item.column : item.column,
          );
        }
      }

      yield* this.expectKeyword("FROM");
      const table = yield* this.expectIdentifier();

      let where: WhereExpr | null = null;
      if (this.matchKeyword("WHERE")) {
        where = yield* this.parseOrExpr();
      }

      let groupBy: Array<string> | undefined;
      if (this.matchKeyword("GROUP")) {
        yield* this.expectKeyword("BY");
        groupBy = [];
        while (true) {
          groupBy.push(yield* this.expectIdentifier());
          if (this.peek().kind === "COMMA") {
            this.advance();
            continue;
          }
          break;
        }
      }

      let having: HavingExpr | null | undefined;
      if (this.matchKeyword("HAVING")) {
        having = yield* this.parseHavingOrExpr();
      }

      const orderBy: Array<OrderByClause> = [];
      if (this.matchKeyword("ORDER")) {
        yield* this.expectKeyword("BY");
        while (true) {
          let column: string;
          if (
            this.peek().kind === "KEYWORD" &&
            isAggregateKeyword(this.peek().value)
          ) {
            const agg = yield* this.parseAggregateCall();
            column = `${agg.fn}(${agg.column})`;
          } else {
            column = yield* this.expectIdentifier();
          }
          let direction: OrderDirection = "ASC";
          if (this.matchKeyword("ASC")) {
            direction = "ASC";
          } else if (this.matchKeyword("DESC")) {
            direction = "DESC";
          }
          orderBy.push({ column, direction });
          if (this.peek().kind === "COMMA") {
            this.advance();
            continue;
          }
          break;
        }
      }

      let limit: number | null = null;
      if (this.matchKeyword("LIMIT")) {
        limit = yield* this.expectNonNegativeInteger();
      }

      let offset: number | null = null;
      if (this.matchKeyword("OFFSET")) {
        offset = yield* this.expectNonNegativeInteger();
      }

      return {
        kind: "SELECT",
        table,
        columns,
        ...(selectItems !== undefined ? { selectItems } : {}),
        where,
        ...(groupBy !== undefined ? { groupBy } : {}),
        ...(having !== undefined ? { having } : {}),
        orderBy,
        limit,
        offset,
      };
    });
  }

  private parseHavingOrExpr(): Effect.Effect<HavingExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      let left = yield* this.parseHavingAndExpr();
      while (this.matchKeyword("OR")) {
        const right = yield* this.parseHavingAndExpr();
        left = {
          kind: "LOGICAL",
          operator: "OR",
          left,
          right,
        };
      }
      return left;
    });
  }

  private parseHavingAndExpr(): Effect.Effect<HavingExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      let left = yield* this.parseHavingPrimaryExpr();
      while (this.matchKeyword("AND")) {
        const right = yield* this.parseHavingPrimaryExpr();
        left = {
          kind: "LOGICAL",
          operator: "AND",
          left,
          right,
        };
      }
      return left;
    });
  }

  private parseHavingPrimaryExpr(): Effect.Effect<HavingExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      if (this.peek().kind === "LPAREN") {
        this.advance();
        const inner = yield* this.parseHavingOrExpr();
        yield* this.expectKind("RPAREN");
        return inner;
      }

      let target: HavingTarget;
      const next = this.peek();
      if (next.kind === "KEYWORD" && isAggregateKeyword(next.value)) {
        const agg = yield* this.parseAggregateCall();
        target = {
          kind: "AGGREGATE",
          fn: agg.fn,
          column: agg.column,
        };
      } else {
        target = {
          kind: "COLUMN",
          column: yield* this.expectIdentifier(),
        };
      }

      const opToken = this.peek();
      if (opToken.kind !== "OPERATOR") {
        return yield* this.failAt(
          opToken,
          `Expected comparison operator in HAVING clause`,
        );
      }
      this.advance();
      const value = yield* this.parseLiteral();

      return {
        kind: "COMPARE",
        target,
        operator: opToken.value as ComparisonOperator,
        value,
      };
    });
  }

  private parseOrExpr(): Effect.Effect<WhereExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      let left = yield* this.parseAndExpr();
      while (this.matchKeyword("OR")) {
        const right = yield* this.parseAndExpr();
        left = {
          kind: "LOGICAL",
          operator: "OR",
          left,
          right,
        };
      }
      return left;
    });
  }

  private parseAndExpr(): Effect.Effect<WhereExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      let left = yield* this.parsePrimaryExpr();
      while (this.matchKeyword("AND")) {
        const right = yield* this.parsePrimaryExpr();
        left = {
          kind: "LOGICAL",
          operator: "AND",
          left,
          right,
        };
      }
      return left;
    });
  }

  private parsePrimaryExpr(): Effect.Effect<WhereExpr, SqlParseError> {
    return Effect.gen({ self: this }, function* () {
      if (this.peek().kind === "LPAREN") {
        this.advance();
        const inner = yield* this.parseOrExpr();
        yield* this.expectKind("RPAREN");
        return inner;
      }

      const column = yield* this.expectIdentifier();
      if (this.matchKeyword("IS")) {
        const negated = this.matchKeyword("NOT");
        yield* this.expectKeyword("NULL");
        return {
          kind: "IS_NULL",
          column,
          negated,
        };
      }

      const negated = this.matchKeyword("NOT");

      if (this.matchKeyword("BETWEEN")) {
        const low = yield* this.parseLiteral();
        yield* this.expectKeyword("AND");
        const high = yield* this.parseLiteral();
        return {
          kind: "BETWEEN",
          column,
          low,
          high,
          negated,
        };
      }

      if (this.matchKeyword("IN")) {
        yield* this.expectKind("LPAREN");
        const values: Array<SqlLiteral> = [];
        while (true) {
          values.push(yield* this.parseLiteral());
          if (this.peek().kind === "COMMA") {
            this.advance();
            continue;
          }
          break;
        }
        yield* this.expectKind("RPAREN");
        return {
          kind: "IN",
          column,
          values,
          negated,
        };
      }

      if (this.matchKeyword("LIKE")) {
        const pattern = yield* this.parseLiteral();
        return {
          kind: "LIKE",
          column,
          pattern,
          negated,
        };
      }

      if (negated) {
        return yield* this.failAt(
          this.peek(),
          `Expected BETWEEN, IN, or LIKE after NOT`,
        );
      }

      const opToken = this.peek();
      if (opToken.kind !== "OPERATOR") {
        return yield* this.failAt(
          opToken,
          `Expected comparison operator after column '${column}'`,
        );
      }
      this.advance();
      const value = yield* this.parseLiteral();

      return {
        kind: "COMPARE",
        column,
        operator: opToken.value as ComparisonOperator,
        value,
      };
    });
  }

  private parseLiteral(): Effect.Effect<SqlLiteral, SqlParseError> {
    const token = this.peek();
    switch (token.kind) {
      case "QUESTION": {
        this.advance();
        const index = this.nextParamIndex;
        this.nextParamIndex += 1;
        return Effect.succeed({
          kind: "PARAM",
          index,
        });
      }
      case "INTEGER":
        this.advance();
        return Effect.succeed({
          kind: "INTEGER",
          value: BigInt(token.value),
        });
      case "REAL":
        this.advance();
        return Effect.succeed({
          kind: "REAL",
          value: Number(token.value),
        });
      case "STRING":
        this.advance();
        return Effect.succeed({
          kind: "TEXT",
          value: token.value,
        });
      case "BLOB":
        this.advance();
        return Effect.succeed({
          kind: "BLOB",
          value: decodeHexBytes(token.value),
        });
      case "KEYWORD":
        if (token.value === "NULL") {
          this.advance();
          return Effect.succeed({ kind: "NULL" });
        }
        if (token.value === "TRUE") {
          this.advance();
          return Effect.succeed({ kind: "BOOLEAN", value: 1 });
        }
        if (token.value === "FALSE") {
          this.advance();
          return Effect.succeed({ kind: "BOOLEAN", value: 0 });
        }
        return this.failAt(
          token,
          `Expected literal value, found keyword '${token.value}'`,
        );
      default:
        return this.failAt(
          token,
          `Expected literal value, found '${token.value || token.kind}'`,
        );
    }
  }

  private expectNonNegativeInteger(): Effect.Effect<number, SqlParseError> {
    const token = this.peek();
    if (token.kind !== "INTEGER") {
      return this.failAt(
        token,
        `Expected non-negative integer, found '${token.value || token.kind}'`,
      );
    }
    const parsed = Number(token.value);
    if (!Number.isSafeInteger(parsed) || parsed < 0) {
      return this.failAt(
        token,
        `Expected non-negative safe integer, found '${token.value}'`,
      );
    }
    this.advance();
    return Effect.succeed(parsed);
  }

  private expectIdentifier(): Effect.Effect<string, SqlParseError> {
    const token = this.peek();
    if (token.kind !== "IDENTIFIER") {
      return this.failAt(
        token,
        `Expected identifier, found '${token.value || token.kind}'`,
      );
    }
    this.advance();
    return Effect.succeed(token.value);
  }

  private expectKeyword(keyword: string): Effect.Effect<void, SqlParseError> {
    const token = this.peek();
    if (token.kind !== "KEYWORD" || token.value !== keyword) {
      return this.failAt(
        token,
        `Expected keyword '${keyword}', found '${token.value || token.kind}'`,
      );
    }
    this.advance();
    return Effect.void;
  }

  private expectKind(kind: TokenKind): Effect.Effect<SqlToken, SqlParseError> {
    const token = this.peek();
    if (token.kind !== kind) {
      return this.failAt(
        token,
        `Expected token ${kind}, found '${token.value || token.kind}'`,
      );
    }
    this.advance();
    return Effect.succeed(token);
  }

  private matchKeyword(keyword: string): boolean {
    const token = this.peek();
    if (token.kind === "KEYWORD" && token.value === keyword) {
      this.advance();
      return true;
    }
    return false;
  }

  private peek(): SqlToken {
    return this.tokens[this.index]!;
  }

  private advance(): SqlToken {
    const token = this.tokens[this.index]!;
    if (this.index < this.tokens.length - 1) {
      this.index += 1;
    }
    return token;
  }

  private failAt(
    token: SqlToken,
    message: string,
  ): Effect.Effect<never, SqlParseError> {
    return Effect.fail(
      new SqlParseError({
        position: token.position,
        message,
      }),
    );
  }
}

export const parseSql = (
  sql: string,
): Effect.Effect<QueryStatement, SqlLexError | SqlParseError> =>
  Effect.gen(function* () {
    const tokens = yield* tokenizeSql(sql);
    const parser = new SqlParser(tokens);
    return yield* parser.parseStatement();
  });
