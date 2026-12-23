import { Effect } from "effect";
import { SqlLexError } from "./errors";

export type TokenKind =
  | "IDENTIFIER"
  | "KEYWORD"
  | "INTEGER"
  | "REAL"
  | "STRING"
  | "BLOB"
  | "OPERATOR"
  | "COMMA"
  | "LPAREN"
  | "RPAREN"
  | "STAR"
  | "QUESTION"
  | "SEMICOLON"
  | "EOF";

export interface SqlToken {
  readonly kind: TokenKind;
  readonly value: string;
  readonly position: number;
}

const SQL_KEYWORDS = new Set<string>([
  "CREATE",
  "TABLE",
  "DROP",
  "IF",
  "EXISTS",
  "UNIQUE",
  "ON",
  "PRIMARY",
  "KEY",
  "NOT",
  "NULL",
  "INDEX",
  "INSERT",
  "INTO",
  "VALUES",
  "UPDATE",
  "SET",
  "DELETE",
  "SELECT",
  "EXPLAIN",
  "AS",
  "FROM",
  "WHERE",
  "BETWEEN",
  "IN",
  "LIKE",
  "AND",
  "OR",
  "IS",
  "GROUP",
  "HAVING",
  "ORDER",
  "BY",
  "ASC",
  "DESC",
  "LIMIT",
  "OFFSET",
  "COUNT",
  "SUM",
  "MIN",
  "MAX",
  "AVG",
  "TRUE",
  "FALSE",
  "INTEGER",
  "TEXT",
  "REAL",
  "BLOB",
  "BOOLEAN",
]);

const isWhitespace = (char: string): boolean =>
  char === " " || char === "\t" || char === "\n" || char === "\r";

const isDigit = (char: string): boolean => char >= "0" && char <= "9";

const isIdentifierStart = (char: string): boolean =>
  (char >= "a" && char <= "z") ||
  (char >= "A" && char <= "Z") ||
  char === "_";

const isIdentifierPart = (char: string): boolean =>
  isIdentifierStart(char) || isDigit(char);

const isHexDigit = (char: string): boolean =>
  isDigit(char) ||
  (char >= "a" && char <= "f") ||
  (char >= "A" && char <= "F");

export const tokenizeSql = (
  input: string,
): Effect.Effect<ReadonlyArray<SqlToken>, SqlLexError> => {
  const tokens: Array<SqlToken> = [];
  let cursor = 0;

  while (cursor < input.length) {
    const char = input[cursor]!;

    if (isWhitespace(char)) {
      cursor += 1;
      continue;
    }

    if (char === ",") {
      tokens.push({ kind: "COMMA", value: ",", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === "(") {
      tokens.push({ kind: "LPAREN", value: "(", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === ")") {
      tokens.push({ kind: "RPAREN", value: ")", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === "*") {
      tokens.push({ kind: "STAR", value: "*", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === "?") {
      tokens.push({ kind: "QUESTION", value: "?", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === ";") {
      tokens.push({ kind: "SEMICOLON", value: ";", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === "=") {
      tokens.push({ kind: "OPERATOR", value: "=", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === "!") {
      if (input[cursor + 1] === "=") {
        tokens.push({ kind: "OPERATOR", value: "!=", position: cursor });
        cursor += 2;
        continue;
      }
      return Effect.fail(
        new SqlLexError({
          position: cursor,
          message: "Unexpected character '!' (expected '!=')",
        }),
      );
    }

    if (char === "<") {
      const next = input[cursor + 1];
      if (next === "=") {
        tokens.push({ kind: "OPERATOR", value: "<=", position: cursor });
        cursor += 2;
        continue;
      }
      if (next === ">") {
        tokens.push({ kind: "OPERATOR", value: "!=", position: cursor });
        cursor += 2;
        continue;
      }
      tokens.push({ kind: "OPERATOR", value: "<", position: cursor });
      cursor += 1;
      continue;
    }

    if (char === ">") {
      if (input[cursor + 1] === "=") {
        tokens.push({ kind: "OPERATOR", value: ">=", position: cursor });
        cursor += 2;
        continue;
      }
      tokens.push({ kind: "OPERATOR", value: ">", position: cursor });
      cursor += 1;
      continue;
    }

    if (
      (char === "X" || char === "x") &&
      input[cursor + 1] === "'"
    ) {
      const start = cursor;
      cursor += 2;
      let hex = "";
      while (cursor < input.length && input[cursor] !== "'") {
        const hexChar = input[cursor]!;
        if (!isHexDigit(hexChar)) {
          return Effect.fail(
            new SqlLexError({
              position: cursor,
              message: `Invalid hex character '${hexChar}' in BLOB literal`,
            }),
          );
        }
        hex += hexChar;
        cursor += 1;
      }
      if (cursor >= input.length) {
        return Effect.fail(
          new SqlLexError({
            position: start,
            message: "Unterminated BLOB literal",
          }),
        );
      }
      if (hex.length % 2 !== 0) {
        return Effect.fail(
          new SqlLexError({
            position: start,
            message: "BLOB hex literal must have an even number of hex digits",
          }),
        );
      }
      cursor += 1;
      tokens.push({ kind: "BLOB", value: hex, position: start });
      continue;
    }

    if (char === "'") {
      const start = cursor;
      cursor += 1;
      let value = "";
      let closed = false;
      while (cursor < input.length) {
        const current = input[cursor]!;
        if (current === "'") {
          if (input[cursor + 1] === "'") {
            value += "'";
            cursor += 2;
            continue;
          }
          closed = true;
          cursor += 1;
          break;
        }
        value += current;
        cursor += 1;
      }
      if (!closed) {
        return Effect.fail(
          new SqlLexError({
            position: start,
            message: "Unterminated string literal",
          }),
        );
      }
      tokens.push({ kind: "STRING", value, position: start });
      continue;
    }

    if (
      isDigit(char) ||
      (char === "-" &&
        cursor + 1 < input.length &&
        isDigit(input[cursor + 1]!))
    ) {
      const start = cursor;
      let text = "";
      if (char === "-") {
        text += "-";
        cursor += 1;
      }
      while (cursor < input.length && isDigit(input[cursor]!)) {
        text += input[cursor]!;
        cursor += 1;
      }
      let isReal = false;
      if (
        cursor < input.length &&
        input[cursor] === "." &&
        cursor + 1 < input.length &&
        isDigit(input[cursor + 1]!)
      ) {
        isReal = true;
        text += ".";
        cursor += 1;
        while (cursor < input.length && isDigit(input[cursor]!)) {
          text += input[cursor]!;
          cursor += 1;
        }
      }
      tokens.push({
        kind: isReal ? "REAL" : "INTEGER",
        value: text,
        position: start,
      });
      continue;
    }

    if (isIdentifierStart(char)) {
      const start = cursor;
      let word = "";
      while (cursor < input.length && isIdentifierPart(input[cursor]!)) {
        word += input[cursor]!;
        cursor += 1;
      }
      const upper = word.toUpperCase();
      if (SQL_KEYWORDS.has(upper)) {
        tokens.push({ kind: "KEYWORD", value: upper, position: start });
      } else {
        tokens.push({ kind: "IDENTIFIER", value: word, position: start });
      }
      continue;
    }

    return Effect.fail(
      new SqlLexError({
        position: cursor,
        message: `Unexpected character '${char}'`,
      }),
    );
  }

  tokens.push({ kind: "EOF", value: "", position: input.length });
  return Effect.succeed(tokens);
};
