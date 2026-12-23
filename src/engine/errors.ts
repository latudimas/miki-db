import { Data } from "effect";
import type { PayloadDecodeError } from "../codec/payload";
import type { PrimaryKeyValue } from "../schema/types";
import type { SchemaError } from "../schema/validator";
import type { StorageError } from "../storage/adapter";

export class TableAlreadyExistsError extends Data.TaggedError(
  "TableAlreadyExistsError",
)<{
  readonly tableName: string;
}> {}

export class TableNotFoundError extends Data.TaggedError("TableNotFoundError")<{
  readonly tableName: string;
}> {}

export class DuplicatePrimaryKeyError extends Data.TaggedError(
  "DuplicatePrimaryKeyError",
)<{
  readonly tableName: string;
  readonly primaryKey: PrimaryKeyValue;
}> {}

export class RowNotFoundError extends Data.TaggedError("RowNotFoundError")<{
  readonly tableName: string;
  readonly primaryKey: PrimaryKeyValue;
}> {}

export class IndexNotFoundError extends Data.TaggedError("IndexNotFoundError")<{
  readonly tableName: string;
  readonly columnName: string;
}> {}

export class TransactionRolledBackError extends Data.TaggedError(
  "TransactionRolledBackError",
)<{
  readonly txId: bigint;
  readonly reason?: string;
}> {}

export type EngineRecoveryError =
  | StorageError
  | SchemaError
  | PayloadDecodeError
  | TableAlreadyExistsError
  | TableNotFoundError
  | DuplicatePrimaryKeyError
  | RowNotFoundError;

export type EngineError =
  | EngineRecoveryError
  | IndexNotFoundError
  | TransactionRolledBackError;
