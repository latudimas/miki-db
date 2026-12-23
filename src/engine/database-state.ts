import { Effect } from "effect";
import { cloneTableSchema, type TableSchema } from "../schema/types";
import { validateTableSchema, type SchemaError } from "../schema/validator";
import { TableAlreadyExistsError, TableNotFoundError } from "./errors";
import { TableStore } from "./table-store";

export class DatabaseState {
  private readonly tables: Map<string, TableStore>;

  constructor(initialTables?: Map<string, TableStore>) {
    this.tables = initialTables ?? new Map();
  }

  createTable(
    schema: TableSchema,
  ): Effect.Effect<TableStore, SchemaError | TableAlreadyExistsError> {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateTableSchema(schema);
      if (this.tables.has(validated.name)) {
        return yield* Effect.fail(
          new TableAlreadyExistsError({
            tableName: validated.name,
          }),
        );
      }
      const store = new TableStore(validated);
      this.tables.set(validated.name, store);
      return store;
    });
  }

  getTable(tableName: string): Effect.Effect<TableStore, TableNotFoundError> {
    const store = this.tables.get(tableName);
    if (store === undefined) {
      return Effect.fail(new TableNotFoundError({ tableName }));
    }
    return Effect.succeed(store);
  }

  listTables(): ReadonlyArray<TableSchema> {
    const schemas: Array<TableSchema> = [];
    for (const store of this.tables.values()) {
      schemas.push(cloneTableSchema(store.schema));
    }
    return schemas;
  }

  clone(): DatabaseState {
    const clonedTables = new Map<string, TableStore>();
    for (const [name, store] of this.tables.entries()) {
      clonedTables.set(name, store.clone());
    }
    return new DatabaseState(clonedTables);
  }
}
