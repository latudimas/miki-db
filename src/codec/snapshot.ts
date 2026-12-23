import { Effect } from "effect";
import type {
  ColumnDefinition,
  ColumnType,
  IndexDefinition,
  RowRecord,
  TableSchema,
} from "../schema/types";
import {
  WalOpType,
  decodeFrameAt,
  encodeFrame,
  type WalFrameError,
} from "./frame";
import {
  PayloadDecodeError,
  decodeRowPayload,
  encodeRowPayload,
} from "./payload";

export interface SnapshotTableEntry {
  readonly schema: TableSchema;
  readonly indexes: ReadonlyArray<IndexDefinition>;
  readonly rows: ReadonlyArray<RowRecord>;
}

export interface DatabaseSnapshot {
  readonly checkpointTxId: bigint;
  readonly tables: ReadonlyArray<SnapshotTableEntry>;
}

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

class SnapshotWriter {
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

  writeBytes(bytes: Uint8Array): void {
    this.writeUint32(bytes.byteLength);
    this.push(bytes.slice());
  }

  writeString(text: string): void {
    this.writeBytes(textEncoder.encode(text));
  }

  finish(): Uint8Array {
    const output = new Uint8Array(this.totalLength);
    let offset = 0;
    for (const chunk of this.chunks) {
      output.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return output;
  }

  private push(chunk: Uint8Array): void {
    this.chunks.push(chunk);
    this.totalLength += chunk.byteLength;
  }
}

class SnapshotReader {
  private offset = 0;
  private readonly view: DataView;

  constructor(private readonly bytes: Uint8Array) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  ensureAvailable(byteCount: number): Effect.Effect<void, PayloadDecodeError> {
    if (this.offset + byteCount > this.bytes.byteLength) {
      return Effect.fail(
        new PayloadDecodeError({
          message: `Unexpected end of snapshot payload at offset ${this.offset}`,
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

  ensureExhausted(): Effect.Effect<void, PayloadDecodeError> {
    if (this.offset !== this.bytes.byteLength) {
      return Effect.fail(
        new PayloadDecodeError({
          message: `Trailing ${this.bytes.byteLength - this.offset} unread bytes in snapshot payload`,
        }),
      );
    }
    return Effect.void;
  }
}

export const encodeSnapshotFrame = (snapshot: DatabaseSnapshot): Uint8Array => {
  const writer = new SnapshotWriter();
  writer.writeUint64(snapshot.checkpointTxId);
  writer.writeUint32(snapshot.tables.length);

  for (const entry of snapshot.tables) {
    writer.writeString(entry.schema.name);
    writer.writeString(entry.schema.primaryKey);
    writer.writeUint32(entry.schema.columns.length);
    for (const column of entry.schema.columns) {
      writer.writeString(column.name);
      writer.writeUint8(COLUMN_TYPE_TO_CODE[column.type]);
      writer.writeUint8(column.nullable ? 1 : 0);
    }
    writer.writeUint32(entry.schema.indexes.length);
    for (const inlineIdx of entry.schema.indexes) {
      writer.writeString(inlineIdx);
    }

    writer.writeUint32(entry.indexes.length);
    for (const indexDef of entry.indexes) {
      writer.writeString(indexDef.name);
      writer.writeUint8(indexDef.unique ? 1 : 0);
      writer.writeUint32(indexDef.columns.length);
      for (const colName of indexDef.columns) {
        writer.writeString(colName);
      }
    }

    writer.writeUint32(entry.rows.length);
    for (const row of entry.rows) {
      writer.writeBytes(encodeRowPayload(row, entry.schema));
    }
  }

  return encodeFrame({
    opType: WalOpType.Snapshot,
    payload: writer.finish(),
  });
};

export const decodeSnapshotFrame = (
  bytes: Uint8Array,
): Effect.Effect<DatabaseSnapshot, WalFrameError | PayloadDecodeError> =>
  Effect.gen(function* () {
    const decoded = yield* decodeFrameAt(bytes, 0);
    if (decoded.nextOffset !== bytes.byteLength) {
      return yield* Effect.fail(
        new PayloadDecodeError({
          message: `Snapshot file contains trailing ${bytes.byteLength - decoded.nextOffset} bytes`,
        }),
      );
    }
    if (decoded.frame.opType !== WalOpType.Snapshot) {
      return yield* Effect.fail(
        new PayloadDecodeError({
          message: `Expected SNAPSHOT frame opType (${WalOpType.Snapshot}), found ${decoded.frame.opType}`,
        }),
      );
    }

    const reader = new SnapshotReader(decoded.frame.payload);
    const checkpointTxId = yield* reader.readUint64();
    const tableCount = yield* reader.readUint32();
    const tables: Array<SnapshotTableEntry> = [];

    for (let t = 0; t < tableCount; t += 1) {
      const name = yield* reader.readString();
      const primaryKey = yield* reader.readString();
      const colCount = yield* reader.readUint32();
      const columns: Array<ColumnDefinition> = [];

      for (let c = 0; c < colCount; c += 1) {
        const colName = yield* reader.readString();
        const typeCode = yield* reader.readUint8();
        const colType = CODE_TO_COLUMN_TYPE[typeCode];
        if (colType === undefined) {
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: `Unknown snapshot column type code: ${typeCode}`,
            }),
          );
        }
        const nullableByte = yield* reader.readUint8();
        if (nullableByte !== 0 && nullableByte !== 1) {
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: `Invalid snapshot nullable byte: ${nullableByte}`,
            }),
          );
        }
        columns.push({
          name: colName,
          type: colType,
          nullable: nullableByte === 1,
        });
      }

      const inlineIdxCount = yield* reader.readUint32();
      const inlineIndexes: Array<string> = [];
      for (let i = 0; i < inlineIdxCount; i += 1) {
        inlineIndexes.push(yield* reader.readString());
      }

      const indexDefCount = yield* reader.readUint32();
      const indexes: Array<IndexDefinition> = [];
      for (let i = 0; i < indexDefCount; i += 1) {
        const idxName = yield* reader.readString();
        const uniqueByte = yield* reader.readUint8();
        if (uniqueByte !== 0 && uniqueByte !== 1) {
          return yield* Effect.fail(
            new PayloadDecodeError({
              message: `Invalid snapshot index unique byte: ${uniqueByte}`,
            }),
          );
        }
        const idxColCount = yield* reader.readUint32();
        const idxCols: Array<string> = [];
        for (let k = 0; k < idxColCount; k += 1) {
          idxCols.push(yield* reader.readString());
        }
        indexes.push({
          name: idxName,
          unique: uniqueByte === 1,
          columns: idxCols,
        });
      }

      const rowCount = yield* reader.readUint32();
      const rows: Array<RowRecord> = [];
      for (let r = 0; r < rowCount; r += 1) {
        const rowBytes = yield* reader.readBytes();
        rows.push(yield* decodeRowPayload(rowBytes));
      }

      tables.push({
        schema: {
          name,
          primaryKey,
          columns,
          indexes: inlineIndexes,
        },
        indexes,
        rows,
      });
    }

    yield* reader.ensureExhausted();
    return {
      checkpointTxId,
      tables,
    };
  });
