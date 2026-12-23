import { Effect } from "effect";
import {
  cloneIndexDefinition,
  cloneRow,
  cloneTableSchema,
  encodeTypedIndexKey,
  type ColumnDefinition,
  type IndexDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import {
  SchemaError,
  validateColumnValue,
  validatePrimaryKeyValue,
  validateRow,
} from "../schema/validator";
import { BPlusTree, type BTreeBound } from "./btree";
import {
  DuplicatePrimaryKeyError,
  IndexAlreadyExistsError,
  IndexNotFoundError,
  RowNotFoundError,
  UniqueConstraintError,
} from "./errors";

const MIN_SENTINEL = Symbol("MIN_SENTINEL");
const MAX_SENTINEL = Symbol("MAX_SENTINEL");

type BoundElement = SqlValue | typeof MIN_SENTINEL | typeof MAX_SENTINEL;
type TupleKey = ReadonlyArray<BoundElement>;

export interface RangeColumnBound {
  readonly value: SqlValue;
  readonly inclusive: boolean;
}

export interface IndexRangeQuery {
  readonly prefixValues?: ReadonlyArray<SqlValue>;
  readonly lower?: RangeColumnBound;
  readonly upper?: RangeColumnBound;
  readonly reverse?: boolean;
  readonly limit?: number;
}

export interface PrimaryKeyRangeQuery {
  readonly lower?: { readonly value: PrimaryKeyValue; readonly inclusive: boolean };
  readonly upper?: { readonly value: PrimaryKeyValue; readonly inclusive: boolean };
  readonly reverse?: boolean;
  readonly limit?: number;
}

interface SecondaryBTreeIndex {
  readonly definition: IndexDefinition;
  readonly tree: BPlusTree<TupleKey, string>;
}

const compareBytes = (left: Uint8Array, right: Uint8Array): number => {
  const minLen = Math.min(left.byteLength, right.byteLength);
  for (let index = 0; index < minLen; index += 1) {
    const diff = left[index]! - right[index]!;
    if (diff !== 0) {
      return diff;
    }
  }
  return left.byteLength - right.byteLength;
};

const compareBoundElements = (
  left: BoundElement,
  right: BoundElement,
): number => {
  if (left === right) {
    return 0;
  }
  if (left === MIN_SENTINEL || right === MAX_SENTINEL) {
    return -1;
  }
  if (left === MAX_SENTINEL || right === MIN_SENTINEL) {
    return 1;
  }
  if (left === null && right === null) {
    return 0;
  }
  if (left === null) {
    return -1;
  }
  if (right === null) {
    return 1;
  }
  if (typeof left === "bigint" && typeof right === "bigint") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "string" && typeof right === "string") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "number" && typeof right === "number") {
    const normLeft = Object.is(left, -0) ? 0 : left;
    const normRight = Object.is(right, -0) ? 0 : right;
    return normLeft < normRight ? -1 : normLeft > normRight ? 1 : 0;
  }
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return compareBytes(left, right);
  }
  return 0;
};

const compareTuples = (left: TupleKey, right: TupleKey): number => {
  const len = Math.min(left.length, right.length);
  for (let index = 0; index < len; index += 1) {
    const diff = compareBoundElements(left[index]!, right[index]!);
    if (diff !== 0) {
      return diff;
    }
  }
  return left.length - right.length;
};

const comparePrimaryKeys = (
  left: PrimaryKeyValue,
  right: PrimaryKeyValue,
): number => {
  if (typeof left === "bigint" && typeof right === "bigint") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "string" && typeof right === "string") {
    return left < right ? -1 : left > right ? 1 : 0;
  }
  return 0;
};

export class BTreeTableStore {
  readonly schema: TableSchema;
  private readonly columnByName: Map<string, ColumnDefinition>;
  private readonly pkColumn: ColumnDefinition;
  private readonly rows: Map<string, RowRecord>;
  private readonly pkTree: BPlusTree<PrimaryKeyValue, string>;
  private readonly secondaryIndexes: Map<string, SecondaryBTreeIndex>;

  constructor(
    schema: TableSchema,
    initialRows?: Map<string, RowRecord>,
    initialPkTree?: BPlusTree<PrimaryKeyValue, string>,
    initialIndexes?: Map<string, SecondaryBTreeIndex>,
  ) {
    this.schema = cloneTableSchema(schema);
    this.columnByName = new Map();
    for (const column of this.schema.columns) {
      this.columnByName.set(column.name, column);
    }
    const pkColumn = this.columnByName.get(this.schema.primaryKey);
    if (pkColumn === undefined) {
      throw new SchemaError({
        tableName: this.schema.name,
        columnName: this.schema.primaryKey,
        message: `Missing primary key column: ${this.schema.primaryKey}`,
      });
    }
    this.pkColumn = pkColumn;
    this.rows = initialRows ?? new Map();
    this.pkTree = initialPkTree ?? new BPlusTree(comparePrimaryKeys);

    if (initialIndexes !== undefined) {
      this.secondaryIndexes = initialIndexes;
    } else {
      this.secondaryIndexes = new Map();
      for (const indexColumn of this.schema.indexes) {
        this.secondaryIndexes.set(indexColumn, {
          definition: {
            name: indexColumn,
            columns: [indexColumn],
            unique: false,
          },
          tree: new BPlusTree(compareTuples),
        });
      }
    }
  }

  insert(
    row: RowRecord,
  ): Effect.Effect<
    RowRecord,
    SchemaError | DuplicatePrimaryKeyError | UniqueConstraintError
  > {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateRow(this.schema, row);
      const pkValue = validated[this.schema.primaryKey] as PrimaryKeyValue;
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, pkValue);

      if (this.rows.has(pkKey)) {
        return yield* Effect.fail(
          new DuplicatePrimaryKeyError({
            tableName: this.schema.name,
            primaryKey: pkValue,
          }),
        );
      }

      yield* this.checkUniqueConstraints(validated, null);

      this.rows.set(pkKey, validated);
      this.pkTree.insert(pkValue, pkKey);
      this.addRowToIndexes(pkKey, pkValue, validated);
      return cloneRow(validated);
    });
  }

  update(
    row: RowRecord,
  ): Effect.Effect<
    RowRecord,
    SchemaError | RowNotFoundError | UniqueConstraintError
  > {
    return Effect.gen({ self: this }, function* () {
      const validated = yield* validateRow(this.schema, row);
      const pkValue = validated[this.schema.primaryKey] as PrimaryKeyValue;
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, pkValue);
      const existing = this.rows.get(pkKey);

      if (existing === undefined) {
        return yield* Effect.fail(
          new RowNotFoundError({
            tableName: this.schema.name,
            primaryKey: pkValue,
          }),
        );
      }

      yield* this.checkUniqueConstraints(validated, pkKey);

      this.removeRowFromIndexes(pkValue, existing);
      this.rows.set(pkKey, validated);
      this.addRowToIndexes(pkKey, pkValue, validated);
      return cloneRow(validated);
    });
  }

  delete(
    primaryKey: PrimaryKeyValue,
  ): Effect.Effect<RowRecord, SchemaError | RowNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      const validatedPk = yield* validatePrimaryKeyValue(
        this.schema,
        primaryKey,
      );
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, validatedPk);
      const existing = this.rows.get(pkKey);

      if (existing === undefined) {
        return yield* Effect.fail(
          new RowNotFoundError({
            tableName: this.schema.name,
            primaryKey: validatedPk,
          }),
        );
      }

      this.rows.delete(pkKey);
      this.pkTree.delete(validatedPk);
      this.removeRowFromIndexes(validatedPk, existing);
      return cloneRow(existing);
    });
  }

  createIndex(
    definition: IndexDefinition,
  ): Effect.Effect<
    IndexDefinition,
    SchemaError | IndexAlreadyExistsError | UniqueConstraintError
  > {
    return Effect.gen({ self: this }, function* () {
      if (definition.name.trim().length === 0) {
        return yield* Effect.fail(
          new SchemaError({
            tableName: this.schema.name,
            message: "Index name must be non-empty",
          }),
        );
      }
      if (definition.columns.length === 0) {
        return yield* Effect.fail(
          new SchemaError({
            tableName: this.schema.name,
            message: `Index '${definition.name}' must specify at least one column`,
          }),
        );
      }
      if (this.secondaryIndexes.has(definition.name)) {
        return yield* Effect.fail(
          new IndexAlreadyExistsError({
            tableName: this.schema.name,
            indexName: definition.name,
          }),
        );
      }

      const seenCols = new Set<string>();
      for (const colName of definition.columns) {
        const column = this.columnByName.get(colName);
        if (column === undefined) {
          return yield* Effect.fail(
            new SchemaError({
              tableName: this.schema.name,
              columnName: colName,
              message: `Indexed column '${colName}' does not exist on table '${this.schema.name}'`,
            }),
          );
        }
        if (column.type === "BLOB") {
          return yield* Effect.fail(
            new SchemaError({
              tableName: this.schema.name,
              columnName: colName,
              message: `BLOB column '${colName}' cannot be indexed`,
            }),
          );
        }
        if (seenCols.has(colName)) {
          return yield* Effect.fail(
            new SchemaError({
              tableName: this.schema.name,
              columnName: colName,
              message: `Duplicate column '${colName}' in index '${definition.name}'`,
            }),
          );
        }
        seenCols.add(colName);
      }

      const clonedDef = cloneIndexDefinition(definition);
      const tree = new BPlusTree<TupleKey, string>(compareTuples);

      for (const [pkKey, row] of this.rows.entries()) {
        const pkValue = row[this.schema.primaryKey] as PrimaryKeyValue;
        const colValues = clonedDef.columns.map((col) => row[col] ?? null);

        if (clonedDef.unique && !colValues.some((v) => v === null)) {
          const duplicate = this.findFirstMatchingPrefix(tree, colValues, null);
          if (duplicate !== undefined) {
            return yield* Effect.fail(
              new UniqueConstraintError({
                tableName: this.schema.name,
                indexName: clonedDef.name,
                columns: clonedDef.columns,
              }),
            );
          }
        }

        tree.insert([...colValues, pkValue], pkKey);
      }

      this.secondaryIndexes.set(clonedDef.name, {
        definition: clonedDef,
        tree,
      });

      return cloneIndexDefinition(clonedDef);
    });
  }

  dropIndex(
    indexName: string,
  ): Effect.Effect<void, IndexNotFoundError> {
    if (!this.secondaryIndexes.has(indexName)) {
      return Effect.fail(
        new IndexNotFoundError({
          tableName: this.schema.name,
          columnName: indexName,
        }),
      );
    }
    this.secondaryIndexes.delete(indexName);
    return Effect.void;
  }

  listIndexes(): ReadonlyArray<IndexDefinition> {
    const definitions: Array<IndexDefinition> = [];
    for (const index of this.secondaryIndexes.values()) {
      definitions.push(cloneIndexDefinition(index.definition));
    }
    return definitions;
  }

  getByPrimaryKey(
    primaryKey: PrimaryKeyValue,
  ): Effect.Effect<RowRecord | undefined, SchemaError> {
    return Effect.gen({ self: this }, function* () {
      const validatedPk = yield* validatePrimaryKeyValue(
        this.schema,
        primaryKey,
      );
      const pkKey = encodeTypedIndexKey(this.pkColumn.type, validatedPk);
      const row = this.rows.get(pkKey);
      return row === undefined ? undefined : cloneRow(row);
    });
  }

  findByIndex(
    columnOrIndexName: string,
    value: SqlValue,
  ): Effect.Effect<ReadonlyArray<RowRecord>, SchemaError | IndexNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      let targetIndex = this.secondaryIndexes.get(columnOrIndexName);
      if (targetIndex === undefined) {
        for (const index of this.secondaryIndexes.values()) {
          if (
            index.definition.columns.length === 1 &&
            index.definition.columns[0] === columnOrIndexName
          ) {
            targetIndex = index;
            break;
          }
        }
      }
      if (targetIndex === undefined) {
        return yield* Effect.fail(
          new IndexNotFoundError({
            tableName: this.schema.name,
            columnName: columnOrIndexName,
          }),
        );
      }

      return yield* this.scanIndexRange(targetIndex.definition.name, {
        prefixValues: [value],
      });
    });
  }

  scanIndexRange(
    indexName: string,
    query: IndexRangeQuery,
  ): Effect.Effect<ReadonlyArray<RowRecord>, SchemaError | IndexNotFoundError> {
    return Effect.gen({ self: this }, function* () {
      const targetIndex = this.secondaryIndexes.get(indexName);
      if (targetIndex === undefined) {
        return yield* Effect.fail(
          new IndexNotFoundError({
            tableName: this.schema.name,
            columnName: indexName,
          }),
        );
      }

      const indexCols = targetIndex.definition.columns;
      const prefixRaw = query.prefixValues ?? [];
      if (prefixRaw.length > indexCols.length) {
        return yield* Effect.fail(
          new SchemaError({
            tableName: this.schema.name,
            message: `Prefix length ${prefixRaw.length} exceeds index '${indexName}' column count ${indexCols.length}`,
          }),
        );
      }

      const validatedPrefix: Array<SqlValue> = [];
      for (let i = 0; i < prefixRaw.length; i += 1) {
        const colDef = this.columnByName.get(indexCols[i]!)!;
        validatedPrefix.push(
          yield* validateColumnValue(this.schema.name, colDef, prefixRaw[i]!),
        );
      }

      const totalTupleLength = indexCols.length + 1;
      const rangeColIdx = validatedPrefix.length;

      let lowerBound: BTreeBound<TupleKey> | undefined;
      let upperBound: BTreeBound<TupleKey> | undefined;

      if (query.lower !== undefined) {
        if (rangeColIdx >= indexCols.length) {
          return yield* Effect.fail(
            new SchemaError({
              tableName: this.schema.name,
              message: `Range bound cannot be specified after full index prefix on '${indexName}'`,
            }),
          );
        }
        const rangeColDef = this.columnByName.get(indexCols[rangeColIdx]!)!;
        const lowerVal = yield* validateColumnValue(
          this.schema.name,
          rangeColDef,
          query.lower.value,
        );
        const padSentinel = query.lower.inclusive ? MIN_SENTINEL : MAX_SENTINEL;
        const padCount = totalTupleLength - rangeColIdx - 1;
        lowerBound = {
          key: [
            ...validatedPrefix,
            lowerVal,
            ...Array<BoundElement>(padCount).fill(padSentinel),
          ],
          inclusive: query.lower.inclusive,
        };
      } else if (validatedPrefix.length > 0) {
        const padCount = totalTupleLength - validatedPrefix.length;
        lowerBound = {
          key: [
            ...validatedPrefix,
            ...Array<BoundElement>(padCount).fill(MIN_SENTINEL),
          ],
          inclusive: true,
        };
      }

      if (query.upper !== undefined) {
        if (rangeColIdx >= indexCols.length) {
          return yield* Effect.fail(
            new SchemaError({
              tableName: this.schema.name,
              message: `Range bound cannot be specified after full index prefix on '${indexName}'`,
            }),
          );
        }
        const rangeColDef = this.columnByName.get(indexCols[rangeColIdx]!)!;
        const upperVal = yield* validateColumnValue(
          this.schema.name,
          rangeColDef,
          query.upper.value,
        );
        const padSentinel = query.upper.inclusive ? MAX_SENTINEL : MIN_SENTINEL;
        const padCount = totalTupleLength - rangeColIdx - 1;
        upperBound = {
          key: [
            ...validatedPrefix,
            upperVal,
            ...Array<BoundElement>(padCount).fill(padSentinel),
          ],
          inclusive: query.upper.inclusive,
        };
      } else if (validatedPrefix.length > 0) {
        const padCount = totalTupleLength - validatedPrefix.length;
        upperBound = {
          key: [
            ...validatedPrefix,
            ...Array<BoundElement>(padCount).fill(MAX_SENTINEL),
          ],
          inclusive: true,
        };
      }

      const matches: Array<RowRecord> = [];
      for (const entry of targetIndex.tree.range({
        ...(lowerBound !== undefined ? { lower: lowerBound } : {}),
        ...(upperBound !== undefined ? { upper: upperBound } : {}),
        ...(query.reverse !== undefined ? { reverse: query.reverse } : {}),
        ...(query.limit !== undefined ? { limit: query.limit } : {}),
      })) {
        const row = this.rows.get(entry.value);
        if (row !== undefined) {
          matches.push(cloneRow(row));
        }
      }
      return matches;
    });
  }

  scanPrimaryKeyRange(
    query: PrimaryKeyRangeQuery,
  ): Effect.Effect<ReadonlyArray<RowRecord>, SchemaError> {
    return Effect.gen({ self: this }, function* () {
      let lowerBound: BTreeBound<PrimaryKeyValue> | undefined;
      let upperBound: BTreeBound<PrimaryKeyValue> | undefined;

      if (query.lower !== undefined) {
        const val = yield* validatePrimaryKeyValue(
          this.schema,
          query.lower.value,
        );
        lowerBound = { key: val, inclusive: query.lower.inclusive };
      }
      if (query.upper !== undefined) {
        const val = yield* validatePrimaryKeyValue(
          this.schema,
          query.upper.value,
        );
        upperBound = { key: val, inclusive: query.upper.inclusive };
      }

      const matches: Array<RowRecord> = [];
      for (const entry of this.pkTree.range({
        ...(lowerBound !== undefined ? { lower: lowerBound } : {}),
        ...(upperBound !== undefined ? { upper: upperBound } : {}),
        ...(query.reverse !== undefined ? { reverse: query.reverse } : {}),
        ...(query.limit !== undefined ? { limit: query.limit } : {}),
      })) {
        const row = this.rows.get(entry.value);
        if (row !== undefined) {
          matches.push(cloneRow(row));
        }
      }
      return matches;
    });
  }

  scanAll(): ReadonlyArray<RowRecord> {
    const allRows: Array<RowRecord> = [];
    for (const row of this.rows.values()) {
      allRows.push(cloneRow(row));
    }
    return allRows;
  }

  count(): number {
    return this.rows.size;
  }

  verifyInvariants(): boolean {
    if (!this.pkTree.verifyInvariants() || this.pkTree.size() !== this.rows.size) {
      return false;
    }
    for (const index of this.secondaryIndexes.values()) {
      if (
        !index.tree.verifyInvariants() ||
        index.tree.size() !== this.rows.size
      ) {
        return false;
      }
    }
    return true;
  }

  clone(): BTreeTableStore {
    const clonedRows = new Map<string, RowRecord>();
    for (const [pkKey, row] of this.rows.entries()) {
      clonedRows.set(pkKey, cloneRow(row));
    }

    const clonedPkTree = this.pkTree.clone();
    const clonedIndexes = new Map<string, SecondaryBTreeIndex>();
    for (const [name, index] of this.secondaryIndexes.entries()) {
      clonedIndexes.set(name, {
        definition: cloneIndexDefinition(index.definition),
        tree: index.tree.clone((tuple) => [...tuple]),
      });
    }

    return new BTreeTableStore(
      this.schema,
      clonedRows,
      clonedPkTree,
      clonedIndexes,
    );
  }

  private checkUniqueConstraints(
    row: RowRecord,
    excludePkKey: string | null,
  ): Effect.Effect<void, UniqueConstraintError> {
    for (const index of this.secondaryIndexes.values()) {
      if (!index.definition.unique) {
        continue;
      }
      const values = index.definition.columns.map((col) => row[col] ?? null);
      if (values.some((value) => value === null)) {
        continue;
      }
      const conflictPk = this.findFirstMatchingPrefix(
        index.tree,
        values,
        excludePkKey,
      );
      if (conflictPk !== undefined) {
        return Effect.fail(
          new UniqueConstraintError({
            tableName: this.schema.name,
            indexName: index.definition.name,
            columns: index.definition.columns,
          }),
        );
      }
    }
    return Effect.void;
  }

  private findFirstMatchingPrefix(
    tree: BPlusTree<TupleKey, string>,
    prefixValues: ReadonlyArray<SqlValue>,
    excludePkKey: string | null,
  ): string | undefined {
    const lower: TupleKey = [...prefixValues, MIN_SENTINEL];
    const upper: TupleKey = [...prefixValues, MAX_SENTINEL];
    for (const entry of tree.range({
      lower: { key: lower, inclusive: true },
      upper: { key: upper, inclusive: true },
    })) {
      if (excludePkKey === null || entry.value !== excludePkKey) {
        return entry.value;
      }
    }
    return undefined;
  }

  private addRowToIndexes(
    pkKey: string,
    pkValue: PrimaryKeyValue,
    row: RowRecord,
  ): void {
    for (const index of this.secondaryIndexes.values()) {
      const tuple: TupleKey = [
        ...index.definition.columns.map((col) => row[col] ?? null),
        pkValue,
      ];
      index.tree.insert(tuple, pkKey);
    }
  }

  private removeRowFromIndexes(
    pkValue: PrimaryKeyValue,
    row: RowRecord,
  ): void {
    for (const index of this.secondaryIndexes.values()) {
      const tuple: TupleKey = [
        ...index.definition.columns.map((col) => row[col] ?? null),
        pkValue,
      ];
      index.tree.delete(tuple);
    }
  }
}
