import { Context, Layer, type Effect } from "effect";
import type { PrimaryKeyValue, RowRecord, TableSchema } from "./types";
import {
  validatePrimaryKeyValue,
  validateRow,
  validateTableSchema,
  type SchemaError,
} from "./validator";

export interface SchemaServiceShape {
  readonly validateTableSchema: (
    schema: TableSchema,
  ) => Effect.Effect<TableSchema, SchemaError>;
  readonly validateRow: (
    schema: TableSchema,
    row: RowRecord,
  ) => Effect.Effect<RowRecord, SchemaError>;
  readonly validatePrimaryKeyValue: (
    schema: TableSchema,
    primaryKey: PrimaryKeyValue,
  ) => Effect.Effect<PrimaryKeyValue, SchemaError>;
}

export class SchemaService extends Context.Service<
  SchemaService,
  SchemaServiceShape
>()("miki-db/SchemaService") {}

export const SchemaServiceLive: Layer.Layer<SchemaService> = Layer.succeed(
  SchemaService,
  {
    validateTableSchema,
    validateRow,
    validatePrimaryKeyValue,
  },
);
