import { Effect } from "effect";
import { cloneTableSchema, type TableSchema } from "../schema/types";
import { validateTableSchema, type SchemaError } from "../schema/validator";
import { BTreeTableStore } from "./btree-table-store";
import {
  IndexNotFoundError,
  TableAlreadyExistsError,
  TableNotFoundError,
} from "./errors";

export class DatabaseState {
  private readonly tables: Map<string, BTreeTableStore>;

  constructor(initialTables?: Map<string, BTreeTableStore>) {
    this.tables = initialTables ?? new Map();
  }

  createTable(
    schema: TableSchema,
  ): Effect.Effect<BTreeTableStore, SchemaError | TableAlreadyExistsError> {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateTableSchema(schema);
      if (this.tables.has(validated.name)) {
        return yield* Effect.fail(
          new TableAlreadyExistsError({
            tableName: validated.name,
          }),
        );
      }
      const store = new BTreeTableStore(validated);
      this.tables.set(validated.name, store);
      return store;
    });
  }

  hasTable(tableName: string): boolean {
    return this.tables.has(tableName);
  }

  dropTable(tableName: string): Effect.Effect<void, TableNotFoundError> {
    if (!this.tables.has(tableName)) {
      return Effect.fail(new TableNotFoundError({ tableName }));
    }
    this.tables.delete(tableName);
    return Effect.void;
  }

  getTable(
    tableName: string,
  ): Effect.Effect<BTreeTableStore, TableNotFoundError> {
    const store = this.tables.get(tableName);
    if (store === undefined) {
      return Effect.fail(new TableNotFoundError({ tableName }));
    }
    return Effect.succeed(store);
  }

  findTableByIndexName(
    indexName: string,
  ): Effect.Effect<BTreeTableStore, IndexNotFoundError> {
    for (const store of this.tables.values()) {
      if (store.listIndexes().some((idx) => idx.name === indexName)) {
        return Effect.succeed(store);
      }
    }
    return Effect.fail(
      new IndexNotFoundError({
        tableName: "*",
        columnName: indexName,
      }),
    );
  }

  listTables(): ReadonlyArray<TableSchema> {
    const schemas: Array<TableSchema> = [];
    for (const store of this.tables.values()) {
      schemas.push(cloneTableSchema(store.schema));
    }
    return schemas;
  }

  clone(): DatabaseState {
    const clonedTables = new Map<string, BTreeTableStore>();
    for (const [name, store] of this.tables.entries()) {
      clonedTables.set(name, store.clone());
    }
    return new DatabaseState(clonedTables);
  }
}
