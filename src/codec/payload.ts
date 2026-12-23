import { Data, Effect } from "effect";
import {
  type ColumnDefinition,
  type ColumnType,
  type IndexDefinition,
  type PrimaryKeyValue,
  type RowRecord,
  type SqlValue,
  type TableSchema,
} from "../schema/types";
import { WalOpType, type WalFrame } from "./frame";

export class PayloadDecodeError extends Data.TaggedError("PayloadDecodeError")<{
  readonly message: string;
}> {}

export type WalRecord =
  | {
      readonly kind: "SCHEMA";
      readonly txId: bigint;
      readonly schema: TableSchema;
    }
  | {
      readonly kind: "INSERT";
      readonly txId: bigint;
      readonly tableName: string;
      readonly row: RowRecord;
    }
  | {
      readonly kind: "UPDATE";
      readonly txId: bigint;
      readonly tableName: string;
      readonly row: RowRecord;
    }
  | {
      readonly kind: "DELETE";
      readonly txId: bigint;
      readonly tableName: string;
      readonly primaryKey: PrimaryKeyValue;
    }
  | {
      readonly kind: "COMMIT";
      readonly txId: bigint;
    }
  | {
      readonly kind: "CREATE_INDEX";
      readonly txId: bigint;
      readonly tableName: string;
      readonly index: IndexDefinition;
    }
  | {
      readonly kind: "DROP_INDEX";
      readonly txId: bigint;
      readonly tableName: string;
      readonly indexName: string;
    }
  | {
      readonly kind: "DROP_TABLE";
      readonly txId: bigint;
      readonly tableName: string;
    };

const VALUE_TAG_NULL = 0x00;
const VALUE_TAG_INTEGER = 0x01;
const VALUE_TAG_TEXT = 0x02;
const VALUE_TAG_REAL = 0x03;
const VALUE_TAG_BLOB = 0x04;
const VALUE_TAG_BOOLEAN = 0x05;

const COLUMN_TYPE_TO_CODE: Record<ColumnType, number> = {
  INTEGER: 0x01,
  TEXT: 0x02,
  REAL: 0x03,
  BLOB: 0x04,
  BOOLEAN: 0x05,
};

const CODE_TO_COLUMN_TYPE: Readonly<Record<number, ColumnType>> = {
  0x01: "INTEGER",
  0x02: "TEXT",
  0x03: "REAL",
  0x04: "BLOB",
  0x05: "BOOLEAN",
};

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

class BinaryWriter {
  private readonly chunks: Array<Uint8Array> = [];
  private totalLength = 0;

  writeUint8(value: number): void {
    const buf = new Uint8Array(1);
    buf[0] = value & 0xff;
    this.push(buf);
  }

  writeUint32(value: number): void {
    const buf = new Uint8Array(4);
    new DataView(buf.buffer).setUint32(0, value, false);
    this.push(buf);
  }

  writeUint64(value: bigint): void {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigUint64(0, value, false);
    this.push(buf);
  }

  writeInt64(value: bigint): void {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigInt64(0, value, false);
    this.push(buf);
  }

  writeFloat64(value: number): void {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setFloat64(0, value, false);
    this.push(buf);
  }

  writeBytes(bytes: Uint8Array): void {
    this.writeUint32(bytes.byteLength);
    this.push(bytes.slice());
  }

  writeString(text: string): void {
    const encoded = textEncoder.encode(text);
    this.writeBytes(encoded);
  }

  writeSqlValue(value: SqlValue, declaredType?: ColumnType): void {
    if (value === null) {
      this.writeUint8(VALUE_TAG_NULL);
      return;
    }
    if (declaredType === "BOOLEAN") {
      this.writeUint8(VALUE_TAG_BOOLEAN);
      this.writeUint8(value === 1 ? 1 : 0);
      return;
    }
    if (typeof value === "bigint") {
      this.writeUint8(VALUE_TAG_INTEGER);
      this.writeInt64(value);
      return;
    }
    if (typeof value === "string") {
      this.writeUint8(VALUE_TAG_TEXT);
      this.writeString(value);
      return;
    }
    if (typeof value === "number") {
      this.writeUint8(VALUE_TAG_REAL);
      this.writeFloat64(value);
      return;
    }
    this.writeUint8(VALUE_TAG_BLOB);
    this.writeBytes(value);
  }

  finish(): Uint8Array {
    const out = new Uint8Array(this.totalLength);
    let offset = 0;
    for (const chunk of this.chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  }

  private push(chunk: Uint8Array): void {
    this.chunks.push(chunk);
    this.totalLength += chunk.byteLength;
  }
}

class BinaryReader {
  private offset = 0;
  private readonly view: DataView;

  constructor(private readonly bytes: Uint8Array) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  ensureAvailable(byteCount: number): Effect.Effect<void, PayloadDecodeError> {
    if (this.offset + byteCount > this.bytes.byteLength) {
      return Effect.fail(
        new PayloadDecodeError({
          message: `Unexpected end of WAL payload at offset ${this.offset}`,
        }),
      );
    }
    return Effect.void;
  }

  readUint8(): Effect.Effect<number, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.ensureAvailable(1);
      const value = this.bytes[this.offset]!;
      this.offset += 1;
      return value;
    });
  }

  readUint32(): Effect.Effect<number, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.ensureAvailable(4);
      const value = this.view.getUint32(this.offset, false);
      this.offset += 4;
      return value;
    });
  }

  readUint64(): Effect.Effect<bigint, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.ensureAvailable(8);
      const value = this.view.getBigUint64(this.offset, false);
      this.offset += 8;
      return value;
    });
  }

  readInt64(): Effect.Effect<bigint, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.ensureAvailable(8);
      const value = this.view.getBigInt64(this.offset, false);
      this.offset += 8;
      return value;
    });
  }

  readFloat64(): Effect.Effect<number, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      yield* this.ensureAvailable(8);
      const value = this.view.getFloat64(this.offset, false);
      this.offset += 8;
      return value;
    });
  }

  readBytes(): Effect.Effect<Uint8Array, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      const length = yield* this.readUint32();
      yield* this.ensureAvailable(length);
      const slice = this.bytes.slice(this.offset, this.offset + length);
      this.offset += length;
      return slice;
    });
  }

  readString(): Effect.Effect<string, PayloadDecodeError> {
    return Effect.map(this.readBytes(), (bytes) => textDecoder.decode(bytes));
  }

  readSqlValue(): Effect.Effect<SqlValue, PayloadDecodeError> {
    return Effect.gen({ self: this }, function* () {
      const tag = yield* this.readUint8();
      switch (tag) {
        case VALUE_TAG_NULL:
          return null;
        case VALUE_TAG_INTEGER:
          return yield* this.readInt64();
        case VALUE_TAG_TEXT:
          return yield* this.readString();
        case VALUE_TAG_REAL:
          return yield* this.readFloat64();
        case VALUE_TAG_BLOB:
          return yield* this.readBytes();
        case VALUE_TAG_BOOLEAN: {
          const bit = yield* this.readUint8();
          if (bit !== 0 && bit !== 1) {
            return yield* Effect.fail(
              new PayloadDecodeError({
                message: `Invalid BOOLEAN byte value: ${bit}`,
              }),
            );
          }
          return bit;
        }
        default:
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: `Unknown SQL value tag: ${tag}`,
            }),
          );
      }
    });
  }

  ensureExhausted(): Effect.Effect<void, PayloadDecodeError> {
    if (this.offset !== this.bytes.byteLength) {
      return Effect.fail(
        new PayloadDecodeError({
          message: `Trailing ${this.bytes.byteLength - this.offset} unread bytes in WAL payload`,
        }),
      );
    }
    return Effect.void;
  }
}

const writeRow = (
  writer: BinaryWriter,
  row: RowRecord,
  schema?: TableSchema,
): void => {
  const columnTypeMap = new Map<string, ColumnType>();
  if (schema !== undefined) {
    for (const column of schema.columns) {
      columnTypeMap.set(column.name, column.type);
    }
  }
  const entries = Object.entries(row);
  writer.writeUint32(entries.length);
  for (const [columnName, value] of entries) {
    writer.writeString(columnName);
    writer.writeSqlValue(value, columnTypeMap.get(columnName));
  }
};

const readRow = (
  reader: BinaryReader,
): Effect.Effect<RowRecord, PayloadDecodeError> =>
  Effect.gen(function* () {
    const count = yield* reader.readUint32();
    const row: RowRecord = {};
    for (let index = 0; index < count; index += 1) {
      const columnName = yield* reader.readString();
      row[columnName] = yield* reader.readSqlValue();
    }
    return row;
  });

export const encodeRowPayload = (
  row: RowRecord,
  schema?: TableSchema,
): Uint8Array => {
  const writer = new BinaryWriter();
  writeRow(writer, row, schema);
  return writer.finish();
};

export const decodeRowPayload = (
  bytes: Uint8Array,
): Effect.Effect<RowRecord, PayloadDecodeError> =>
  Effect.gen(function* () {
    const reader = new BinaryReader(bytes);
    const row = yield* readRow(reader);
    yield* reader.ensureExhausted();
    return row;
  });

export const encodeWalRecordFrame = (
  record: WalRecord,
  schema?: TableSchema,
): WalFrame => {
  const writer = new BinaryWriter();
  writer.writeUint64(record.txId);

  switch (record.kind) {
    case "SCHEMA": {
      writer.writeString(record.schema.name);
      writer.writeString(record.schema.primaryKey);
      writer.writeUint32(record.schema.columns.length);
      for (const column of record.schema.columns) {
        writer.writeString(column.name);
        writer.writeUint8(COLUMN_TYPE_TO_CODE[column.type]);
        writer.writeUint8(column.nullable ? 1 : 0);
      }
      writer.writeUint32(record.schema.indexes.length);
      for (const indexColumn of record.schema.indexes) {
        writer.writeString(indexColumn);
      }
      return {
        opType: WalOpType.Schema,
        payload: writer.finish(),
      };
    }
    case "INSERT": {
      writer.writeString(record.tableName);
      writeRow(writer, record.row, schema);
      return {
        opType: WalOpType.Insert,
        payload: writer.finish(),
      };
    }
    case "UPDATE": {
      writer.writeString(record.tableName);
      writeRow(writer, record.row, schema);
      return {
        opType: WalOpType.Update,
        payload: writer.finish(),
      };
    }
    case "DELETE": {
      writer.writeString(record.tableName);
      writer.writeSqlValue(record.primaryKey);
      return {
        opType: WalOpType.Delete,
        payload: writer.finish(),
      };
    }
    case "COMMIT":
      return {
        opType: WalOpType.Commit,
        payload: writer.finish(),
      };
    case "CREATE_INDEX": {
      writer.writeString(record.tableName);
      writer.writeString(record.index.name);
      writer.writeUint8(record.index.unique ? 1 : 0);
      writer.writeUint32(record.index.columns.length);
      for (const colName of record.index.columns) {
        writer.writeString(colName);
      }
      return {
        opType: WalOpType.CreateIndex,
        payload: writer.finish(),
      };
    }
    case "DROP_INDEX": {
      writer.writeString(record.tableName);
      writer.writeString(record.indexName);
      return {
        opType: WalOpType.DropIndex,
        payload: writer.finish(),
      };
    }
    case "DROP_TABLE": {
      writer.writeString(record.tableName);
      return {
        opType: WalOpType.DropTable,
        payload: writer.finish(),
      };
    }
  }
};

export const decodeWalRecordFrame = (
  frame: WalFrame,
): Effect.Effect<WalRecord, PayloadDecodeError> =>
  Effect.gen(function* () {
    const reader = new BinaryReader(frame.payload);
    const txId = yield* reader.readUint64();

    switch (frame.opType) {
      case WalOpType.Schema: {
        const name = yield* reader.readString();
        const primaryKey = yield* reader.readString();
        const columnCount = yield* reader.readUint32();
        const columns: Array<ColumnDefinition> = [];
        for (let index = 0; index < columnCount; index += 1) {
          const columnName = yield* reader.readString();
          const typeCode = yield* reader.readUint8();
          const columnType = CODE_TO_COLUMN_TYPE[typeCode];
          if (columnType === undefined) {
            return yield* Effect.fail(
              new PayloadDecodeError({
                message: `Unknown column type code: ${typeCode}`,
              }),
            );
          }
          const nullableByte = yield* reader.readUint8();
          if (nullableByte !== 0 && nullableByte !== 1) {
            return yield* Effect.fail(
              new PayloadDecodeError({
                message: `Invalid nullable flag byte: ${nullableByte}`,
              }),
            );
          }
          columns.push({
            name: columnName,
            type: columnType,
            nullable: nullableByte === 1,
          });
        }
        const indexCount = yield* reader.readUint32();
        const indexes: Array<string> = [];
        for (let index = 0; index < indexCount; index += 1) {
          indexes.push(yield* reader.readString());
        }
        yield* reader.ensureExhausted();
        return {
          kind: "SCHEMA",
          txId,
          schema: {
            name,
            primaryKey,
            columns,
            indexes,
          },
        };
      }
      case WalOpType.Insert: {
        const tableName = yield* reader.readString();
        const row = yield* readRow(reader);
        yield* reader.ensureExhausted();
        return {
          kind: "INSERT",
          txId,
          tableName,
          row,
        };
      }
      case WalOpType.Update: {
        const tableName = yield* reader.readString();
        const row = yield* readRow(reader);
        yield* reader.ensureExhausted();
        return {
          kind: "UPDATE",
          txId,
          tableName,
          row,
        };
      }
      case WalOpType.Delete: {
        const tableName = yield* reader.readString();
        const rawPrimaryKey = yield* reader.readSqlValue();
        if (
          typeof rawPrimaryKey !== "bigint" &&
          typeof rawPrimaryKey !== "string"
        ) {
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: "DELETE primary key must be INTEGER or TEXT",
            }),
          );
        }
        yield* reader.ensureExhausted();
        return {
          kind: "DELETE",
          txId,
          tableName,
          primaryKey: rawPrimaryKey,
        };
      }
      case WalOpType.Commit: {
        yield* reader.ensureExhausted();
        return {
          kind: "COMMIT",
          txId,
        };
      }
      case WalOpType.CreateIndex: {
        const tableName = yield* reader.readString();
        const name = yield* reader.readString();
        const uniqueByte = yield* reader.readUint8();
        if (uniqueByte !== 0 && uniqueByte !== 1) {
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: `Invalid unique flag byte: ${uniqueByte}`,
            }),
          );
        }
        const columnCount = yield* reader.readUint32();
        const columns: Array<string> = [];
        for (let index = 0; index < columnCount; index += 1) {
          columns.push(yield* reader.readString());
        }
        yield* reader.ensureExhausted();
        return {
          kind: "CREATE_INDEX",
          txId,
          tableName,
          index: {
            name,
            columns,
            unique: uniqueByte === 1,
          },
        };
      }
      case WalOpType.DropIndex: {
        const tableName = yield* reader.readString();
        const indexName = yield* reader.readString();
        yield* reader.ensureExhausted();
        return {
          kind: "DROP_INDEX",
          txId,
          tableName,
          indexName,
        };
      }
      case WalOpType.DropTable: {
        const tableName = yield* reader.readString();
        yield* reader.ensureExhausted();
        return {
          kind: "DROP_TABLE",
          txId,
          tableName,
        };
      }
      case WalOpType.Snapshot: {
        return yield* Effect.fail(
          new PayloadDecodeError({
            message: "SNAPSHOT frames must be decoded with decodeSnapshotFrame",
          }),
        );
      }
    }
  });
