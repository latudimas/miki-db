import { Data, Effect } from "effect";
import { crc32 } from "./crc32";

export const WAL_MAGIC_VERSION = 0x4d4b0001;
export const WAL_HEADER_BYTE_LENGTH = 13;

export const WalOpType = {
  Insert: 0x01,
  Update: 0x02,
  Delete: 0x03,
  Commit: 0x04,
  Schema: 0x05,
  CreateIndex: 0x06,
  DropIndex: 0x07,
  Snapshot: 0x08,
  DropTable: 0x09,
} as const;

export type WalOpTypeCode = (typeof WalOpType)[keyof typeof WalOpType];

export interface WalFrame {
  readonly opType: WalOpTypeCode;
  readonly payload: Uint8Array;
}

export interface DecodedWalFrame {
  readonly frame: WalFrame;
  readonly nextOffset: number;
}

export class InvalidMagicError extends Data.TaggedError("InvalidMagicError")<{
  readonly offset: number;
  readonly expected: number;
  readonly actual: number;
}> {}

export class InvalidOpTypeError extends Data.TaggedError("InvalidOpTypeError")<{
  readonly offset: number;
  readonly opType: number;
}> {}

export class PartialFrameError extends Data.TaggedError("PartialFrameError")<{
  readonly offset: number;
  readonly expectedBytes: number;
  readonly actualBytes: number;
}> {}

export class CrcMismatchError extends Data.TaggedError("CrcMismatchError")<{
  readonly offset: number;
  readonly expectedCrc: number;
  readonly actualCrc: number;
}> {}

export type WalFrameError =
  | InvalidMagicError
  | InvalidOpTypeError
  | PartialFrameError
  | CrcMismatchError;

export interface WalScanResult {
  readonly frames: ReadonlyArray<WalFrame>;
  readonly validByteLength: number;
  readonly truncatedAtOffset: number | null;
  readonly error: WalFrameError | null;
}

const isValidOpType = (value: number): value is WalOpTypeCode =>
  value === WalOpType.Insert ||
  value === WalOpType.Update ||
  value === WalOpType.Delete ||
  value === WalOpType.Commit ||
  value === WalOpType.Schema ||
  value === WalOpType.CreateIndex ||
  value === WalOpType.DropIndex ||
  value === WalOpType.Snapshot ||
  value === WalOpType.DropTable;

export const encodeFrame = (frame: WalFrame): Uint8Array => {
  const payloadLength = frame.payload.byteLength;
  const totalLength = WAL_HEADER_BYTE_LENGTH + payloadLength;
  const buffer = new Uint8Array(totalLength);
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);

  buffer[12] = frame.opType;
  buffer.set(frame.payload, WAL_HEADER_BYTE_LENGTH);

  const checksumInput = buffer.subarray(12);
  const checksum = crc32(checksumInput);

  view.setUint32(0, WAL_MAGIC_VERSION, false);
  view.setUint32(4, payloadLength, false);
  view.setUint32(8, checksum, false);

  return buffer;
};

export const decodeFrameAt = (
  bytes: Uint8Array,
  offset: number,
): Effect.Effect<DecodedWalFrame, WalFrameError> => {
  const remaining = bytes.byteLength - offset;
  if (remaining < WAL_HEADER_BYTE_LENGTH) {
    return Effect.fail(
      new PartialFrameError({
        offset,
        expectedBytes: WAL_HEADER_BYTE_LENGTH,
        actualBytes: remaining,
      }),
    );
  }

  const view = new DataView(bytes.buffer, bytes.byteOffset + offset, remaining);
  const magic = view.getUint32(0, false);
  if (magic !== WAL_MAGIC_VERSION) {
    return Effect.fail(
      new InvalidMagicError({
        offset,
        expected: WAL_MAGIC_VERSION,
        actual: magic,
      }),
    );
  }

  const payloadLength = view.getUint32(4, false);
  const expectedCrc = view.getUint32(8, false);
  const totalFrameLength = WAL_HEADER_BYTE_LENGTH + payloadLength;

  if (remaining < totalFrameLength) {
    return Effect.fail(
      new PartialFrameError({
        offset,
        expectedBytes: totalFrameLength,
        actualBytes: remaining,
      }),
    );
  }

  const checksumSlice = bytes.subarray(offset + 12, offset + totalFrameLength);
  const actualCrc = crc32(checksumSlice);
  if (actualCrc !== expectedCrc) {
    return Effect.fail(
      new CrcMismatchError({
        offset,
        expectedCrc,
        actualCrc,
      }),
    );
  }

  const rawOpType = bytes[offset + 12]!;
  if (!isValidOpType(rawOpType)) {
    return Effect.fail(
      new InvalidOpTypeError({
        offset,
        opType: rawOpType,
      }),
    );
  }

  const payload = bytes.slice(
    offset + WAL_HEADER_BYTE_LENGTH,
    offset + totalFrameLength,
  );

  return Effect.succeed({
    frame: {
      opType: rawOpType,
      payload,
    },
    nextOffset: offset + totalFrameLength,
  });
};

export const scanValidFrames = (bytes: Uint8Array): WalScanResult => {
  const frames: Array<WalFrame> = [];
  let offset = 0;

  while (offset < bytes.byteLength) {
    const remaining = bytes.byteLength - offset;
    if (remaining < WAL_HEADER_BYTE_LENGTH) {
      return {
        frames,
        validByteLength: offset,
        truncatedAtOffset: offset,
        error: new PartialFrameError({
          offset,
          expectedBytes: WAL_HEADER_BYTE_LENGTH,
          actualBytes: remaining,
        }),
      };
    }

    const view = new DataView(bytes.buffer, bytes.byteOffset + offset, remaining);
    const magic = view.getUint32(0, false);
    if (magic !== WAL_MAGIC_VERSION) {
      return {
        frames,
        validByteLength: offset,
        truncatedAtOffset: offset,
        error: new InvalidMagicError({
          offset,
          expected: WAL_MAGIC_VERSION,
          actual: magic,
        }),
      };
    }

    const payloadLength = view.getUint32(4, false);
    const expectedCrc = view.getUint32(8, false);
    const totalFrameLength = WAL_HEADER_BYTE_LENGTH + payloadLength;

    if (remaining < totalFrameLength) {
      return {
        frames,
        validByteLength: offset,
        truncatedAtOffset: offset,
        error: new PartialFrameError({
          offset,
          expectedBytes: totalFrameLength,
          actualBytes: remaining,
        }),
      };
    }

    const checksumSlice = bytes.subarray(offset + 12, offset + totalFrameLength);
    const actualCrc = crc32(checksumSlice);
    if (actualCrc !== expectedCrc) {
      return {
        frames,
        validByteLength: offset,
        truncatedAtOffset: offset,
        error: new CrcMismatchError({
          offset,
          expectedCrc,
          actualCrc,
        }),
      };
    }

    const rawOpType = bytes[offset + 12]!;
    if (!isValidOpType(rawOpType)) {
      return {
        frames,
        validByteLength: offset,
        truncatedAtOffset: offset,
        error: new InvalidOpTypeError({
          offset,
          opType: rawOpType,
        }),
      };
    }

    frames.push({
      opType: rawOpType,
      payload: bytes.slice(
        offset + WAL_HEADER_BYTE_LENGTH,
        offset + totalFrameLength,
      ),
    });
    offset += totalFrameLength;
  }

  return {
    frames,
    validByteLength: offset,
    truncatedAtOffset: null,
    error: null,
  };
};
