import { Data } from "effect";

export class SqlLexError extends Data.TaggedError("SqlLexError")<{
  readonly position: number;
  readonly message: string;
}> {}

export class SqlParseError extends Data.TaggedError("SqlParseError")<{
  readonly position: number;
  readonly message: string;
}> {}

export class QueryExecutionError extends Data.TaggedError(
  "QueryExecutionError",
)<{
  readonly message: string;
}> {}
