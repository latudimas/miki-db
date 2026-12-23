import { Effect, Exit } from "effect";
import { describe, expect, it } from "vitest";
import { crc32 } from "../../src/codec/crc32";
import {
  WAL_HEADER_BYTE_LENGTH,
  WAL_MAGIC_VERSION,
  WalOpType,
  decodeFrameAt,
  encodeFrame,
  scanValidFrames,
  type WalFrame,
} from "../../src/codec/frame";

const utf8 = (text: string): Uint8Array => new TextEncoder().encode(text);

const concatAll = (chunks: ReadonlyArray<Uint8Array>): Uint8Array => {
  const total = chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
};

describe("crc32", () => {
  it("matches standard IEEE 802.3 test vectors", () => {
    expect(crc32(new Uint8Array(0))).toBe(0x00000000);
    expect(crc32(utf8("123456789"))).toBe(0xcbf43926);
    expect(crc32(utf8("miki-db"))).toBe(crc32(utf8("miki-db")));
  });

  it("changes checksum when a single bit is flipped", () => {
    const original = new Uint8Array([0x01, 0x23, 0x45, 0x67, 0x89, 0xab]);
    const flipped = original.slice();
    flipped[3] = flipped[3]! ^ 0x04;
    expect(crc32(flipped)).not.toBe(crc32(original));
  });
});

describe("WAL binary frame codec", () => {
  it("encodes and decodes all five WAL op types with ADR-0002 header layout", async () => {
    const samples: ReadonlyArray<WalFrame> = [
      { opType: WalOpType.Schema, payload: utf8("products") },
      { opType: WalOpType.Insert, payload: new Uint8Array([1, 2, 3, 4]) },
      { opType: WalOpType.Update, payload: new Uint8Array([9, 8, 7]) },
      { opType: WalOpType.Delete, payload: new Uint8Array([42]) },
      { opType: WalOpType.Commit, payload: new Uint8Array(0) },
    ];

    for (const sample of samples) {
      const encoded = encodeFrame(sample);
      expect(encoded.byteLength).toBe(
        WAL_HEADER_BYTE_LENGTH + sample.payload.byteLength,
      );

      const view = new DataView(
        encoded.buffer,
        encoded.byteOffset,
        encoded.byteLength,
      );
      expect(view.getUint32(0, false)).toBe(WAL_MAGIC_VERSION);
      expect(view.getUint32(4, false)).toBe(sample.payload.byteLength);
      expect(encoded[12]).toBe(sample.opType);

      const decoded = await Effect.runPromise(decodeFrameAt(encoded, 0));
      expect(decoded.nextOffset).toBe(encoded.byteLength);
      expect(decoded.frame.opType).toBe(sample.opType);
      expect(decoded.frame.payload).toEqual(sample.payload);
    }
  });

  it("detects partial header and partial payload frames", async () => {
    const encoded = encodeFrame({
      opType: WalOpType.Insert,
      payload: utf8("pos-checkout-item"),
    });

    const shortHeaderExit = await Effect.runPromiseExit(
      decodeFrameAt(encoded.subarray(0, WAL_HEADER_BYTE_LENGTH - 1), 0),
    );
    expect(Exit.isFailure(shortHeaderExit)).toBe(true);
    if (Exit.isFailure(shortHeaderExit)) {
      const error = shortHeaderExit.cause.reasons[0];
      expect(error?._tag).toBe("Fail");
      if (error?._tag === "Fail") {
        expect(error.error._tag).toBe("PartialFrameError");
      }
    }

    const shortPayloadExit = await Effect.runPromiseExit(
      decodeFrameAt(encoded.subarray(0, encoded.byteLength - 3), 0),
    );
    expect(Exit.isFailure(shortPayloadExit)).toBe(true);
    if (Exit.isFailure(shortPayloadExit)) {
      const error = shortPayloadExit.cause.reasons[0];
      expect(error?._tag).toBe("Fail");
      if (error?._tag === "Fail") {
        expect(error.error._tag).toBe("PartialFrameError");
      }
    }
  });

  it("detects flipped bits in payload, op_type, and magic header", async () => {
    const encoded = encodeFrame({
      opType: WalOpType.Update,
      payload: utf8("price-cents-15000"),
    });

    const flippedPayload = encoded.slice();
    flippedPayload[WAL_HEADER_BYTE_LENGTH + 2] =
      flippedPayload[WAL_HEADER_BYTE_LENGTH + 2]! ^ 0x80;
    const payloadExit = await Effect.runPromiseExit(
      decodeFrameAt(flippedPayload, 0),
    );
    expect(Exit.isFailure(payloadExit)).toBe(true);
    if (Exit.isFailure(payloadExit)) {
      const reason = payloadExit.cause.reasons[0];
      expect(reason?._tag === "Fail" && reason.error._tag).toBe(
        "CrcMismatchError",
      );
    }

    const flippedOp = encoded.slice();
    flippedOp[12] = WalOpType.Delete;
    const opExit = await Effect.runPromiseExit(decodeFrameAt(flippedOp, 0));
    expect(Exit.isFailure(opExit)).toBe(true);
    if (Exit.isFailure(opExit)) {
      const reason = opExit.cause.reasons[0];
      expect(reason?._tag === "Fail" && reason.error._tag).toBe(
        "CrcMismatchError",
      );
    }

    const badMagic = encoded.slice();
    badMagic[0] = 0x00;
    const magicExit = await Effect.runPromiseExit(decodeFrameAt(badMagic, 0));
    expect(Exit.isFailure(magicExit)).toBe(true);
    if (Exit.isFailure(magicExit)) {
      const reason = magicExit.cause.reasons[0];
      expect(reason?._tag === "Fail" && reason.error._tag).toBe(
        "InvalidMagicError",
      );
    }
  });

  it("scans valid prefix and identifies exact truncation offset on partial or corrupted tail", () => {
    const first = encodeFrame({
      opType: WalOpType.Insert,
      payload: utf8("row-1"),
    });
    const second = encodeFrame({
      opType: WalOpType.Commit,
      payload: new Uint8Array([0, 0, 0, 1]),
    });
    const third = encodeFrame({
      opType: WalOpType.Insert,
      payload: utf8("row-2-truncated"),
    });

    const partialTailLog = concatAll([
      first,
      second,
      third.subarray(0, third.byteLength - 4),
    ]);
    const partialScan = scanValidFrames(partialTailLog);
    expect(partialScan.frames).toHaveLength(2);
    expect(partialScan.validByteLength).toBe(
      first.byteLength + second.byteLength,
    );
    expect(partialScan.truncatedAtOffset).toBe(
      first.byteLength + second.byteLength,
    );
    expect(partialScan.error?._tag).toBe("PartialFrameError");

    const corruptedThird = third.slice();
    corruptedThird[WAL_HEADER_BYTE_LENGTH + 1] =
      corruptedThird[WAL_HEADER_BYTE_LENGTH + 1]! ^ 0x10;
    const corruptedLog = concatAll([first, second, corruptedThird]);
    const corruptedScan = scanValidFrames(corruptedLog);
    expect(corruptedScan.frames).toHaveLength(2);
    expect(corruptedScan.validByteLength).toBe(
      first.byteLength + second.byteLength,
    );
    expect(corruptedScan.error?._tag).toBe("CrcMismatchError");
  });
});
