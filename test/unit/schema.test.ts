import { Effect, Exit } from "effect";
import { describe, expect, it } from "vitest";
import { decodeFrameAt, encodeFrame } from "../../src/codec/frame";
import {
  decodeWalRecordFrame,
  encodeWalRecordFrame,
  type WalRecord,
} from "../../src/codec/payload";
import {
  INT64_MAX,
  INT64_MIN,
  booleanToSql,
  sqlToBoolean,
  type TableSchema,
} from "../../src/schema/types";
import {
  integerFromSafeNumber,
  validateRow,
  validateTableSchema,
} from "../../src/schema/validator";
import { SchemaService, SchemaServiceLive } from "../../src/schema/service";

const productsSchema: TableSchema = {
  name: "products",
  primaryKey: "id",
  columns: [
    { name: "id", type: "INTEGER", nullable: false },
    { name: "sku", type: "TEXT", nullable: false },
    { name: "price_cents", type: "INTEGER", nullable: false },
    { name: "tax_rate", type: "REAL", nullable: true },
    { name: "active", type: "BOOLEAN", nullable: false },
    { name: "thumbnail", type: "BLOB", nullable: true },
  ],
  indexes: ["sku", "active"],
};

describe("schema primitives and validation", () => {
  it("validates D1/SQLite-compatible primitives and clones BLOBs defensively", async () => {
    const schema = await Effect.runPromise(validateTableSchema(productsSchema));
    expect(schema).toEqual(productsSchema);

    const priceCents = await Effect.runPromise(integerFromSafeNumber(1950));
    expect(priceCents).toBe(1950n);
    expect(booleanToSql(true)).toBe(1);
    expect(booleanToSql(false)).toBe(0);
    expect(sqlToBoolean(1)).toBe(true);
    expect(sqlToBoolean(0)).toBe(false);

    const rawBlob = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
    const validated = await Effect.runPromise(
      validateRow(schema, {
        id: 1n,
        sku: "COFFEE-01",
        price_cents: priceCents,
        tax_rate: 0.11,
        active: booleanToSql(true),
        thumbnail: rawBlob,
      }),
    );

    rawBlob[0] = 0x00;
    expect(validated.thumbnail).toEqual(new Uint8Array([0xde, 0xad, 0xbe, 0xef]));
  });

  it("rejects floating-point numbers for INTEGER columns and non-0/1 values for BOOLEAN", async () => {
    const floatCentsExit = await Effect.runPromiseExit(
      integerFromSafeNumber(19.99),
    );
    expect(Exit.isFailure(floatCentsExit)).toBe(true);

    const numberAsIntegerExit = await Effect.runPromiseExit(
      validateRow(productsSchema, {
        id: 1n,
        sku: "BAD-INT",
        price_cents: 1500,
        tax_rate: null,
        active: 1,
        thumbnail: null,
      }),
    );
    expect(Exit.isFailure(numberAsIntegerExit)).toBe(true);

    const overflowInt64Exit = await Effect.runPromiseExit(
      validateRow(productsSchema, {
        id: INT64_MAX + 1n,
        sku: "OVERFLOW",
        price_cents: 100n,
        tax_rate: null,
        active: 1,
        thumbnail: null,
      }),
    );
    expect(Exit.isFailure(overflowInt64Exit)).toBe(true);

    const invalidBooleanExit = await Effect.runPromiseExit(
      validateRow(productsSchema, {
        id: 2n,
        sku: "BAD-BOOL",
        price_cents: 100n,
        tax_rate: null,
        active: 2 as unknown as 0 | 1,
        thumbnail: null,
      }),
    );
    expect(Exit.isFailure(invalidBooleanExit)).toBe(true);

    const nanRealExit = await Effect.runPromiseExit(
      validateRow(productsSchema, {
        id: 3n,
        sku: "BAD-REAL",
        price_cents: 100n,
        tax_rate: Number.NaN,
        active: 0,
        thumbnail: null,
      }),
    );
    expect(Exit.isFailure(nanRealExit)).toBe(true);
  });

  it("rejects invalid table schemas", async () => {
    const nullablePkExit = await Effect.runPromiseExit(
      validateTableSchema({
        name: "bad_pk",
        primaryKey: "id",
        columns: [{ name: "id", type: "INTEGER", nullable: true }],
        indexes: [],
      }),
    );
    expect(Exit.isFailure(nullablePkExit)).toBe(true);

    const blobIndexExit = await Effect.runPromiseExit(
      validateTableSchema({
        name: "bad_idx",
        primaryKey: "id",
        columns: [
          { name: "id", type: "TEXT", nullable: false },
          { name: "raw", type: "BLOB", nullable: true },
        ],
        indexes: ["raw"],
      }),
    );
    expect(Exit.isFailure(blobIndexExit)).toBe(true);
  });

  it("round-trips binary WAL payload frames for all record kinds and SQL types", async () => {
    const records: ReadonlyArray<WalRecord> = [
      { kind: "SCHEMA", txId: 1n, schema: productsSchema },
      {
        kind: "INSERT",
        txId: 2n,
        tableName: "products",
        row: {
          id: INT64_MIN,
          sku: "MIN-INT64",
          price_cents: INT64_MAX,
          tax_rate: 0.085,
          active: 1,
          thumbnail: new Uint8Array([1, 2, 3]),
        },
      },
      {
        kind: "UPDATE",
        txId: 3n,
        tableName: "products",
        row: {
          id: INT64_MIN,
          sku: "MIN-INT64",
          price_cents: 25000n,
          tax_rate: null,
          active: 0,
          thumbnail: null,
        },
      },
      {
        kind: "DELETE",
        txId: 4n,
        tableName: "products",
        primaryKey: INT64_MIN,
      },
      { kind: "COMMIT", txId: 4n },
    ];

    for (const record of records) {
      const walFrame = encodeWalRecordFrame(record, productsSchema);
      const encodedBytes = encodeFrame(walFrame);
      const decodedFrame = await Effect.runPromise(
        decodeFrameAt(encodedBytes, 0),
      );
      const decodedRecord = await Effect.runPromise(
        decodeWalRecordFrame(decodedFrame.frame),
      );
      expect(decodedRecord).toEqual(record);
    }
  });

  it("exposes schema validation via Effect SchemaService layer", async () => {
    const validated = await Effect.runPromise(
      Effect.gen(function* () {
        const schemaService = yield* SchemaService;
        const table = yield* schemaService.validateTableSchema(productsSchema);
        return yield* schemaService.validateRow(table, {
          id: 7n,
          sku: "SVC-01",
          price_cents: 12000n,
          tax_rate: null,
          active: 1,
          thumbnail: null,
        });
      }).pipe(Effect.provide(SchemaServiceLive)),
    );
    expect(validated.id).toBe(7n);
    expect(validated.sku).toBe("SVC-01");
  });
});
