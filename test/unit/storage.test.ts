import { Effect, Exit } from "effect";
import { describe, expect, it } from "vitest";
import {
  WalOpType,
  encodeFrame,
  scanValidFrames,
} from "../../src/codec/frame";
import { StorageAdapter } from "../../src/storage/adapter";
import { makeInMemoryStorage } from "../../src/storage/memory";

describe("InMemoryStorageAdapter", () => {
  it("supports append, flush, read, size, and truncate through StorageAdapter service", async () => {
    const handle = makeInMemoryStorage();
    const frameA = encodeFrame({
      opType: WalOpType.Insert,
      payload: new Uint8Array([10, 20, 30]),
    });
    const frameB = encodeFrame({
      opType: WalOpType.Commit,
      payload: new Uint8Array([1]),
    });

    const program = Effect.gen(function* () {
      const storage = yield* StorageAdapter;
      expect(yield* storage.size()).toBe(0);

      const afterFirst = yield* storage.append(frameA);
      expect(afterFirst).toBe(frameA.byteLength);
      expect(handle.getDurableBytes().byteLength).toBe(0);
      expect(handle.getPendingBytes().byteLength).toBe(frameA.byteLength);

      yield* storage.flush();
      expect(handle.getDurableBytes()).toEqual(frameA);
      expect(handle.getPendingBytes().byteLength).toBe(0);

      yield* storage.append(frameB);
      yield* storage.flush();
      const totalSize = yield* storage.size();
      expect(totalSize).toBe(frameA.byteLength + frameB.byteLength);

      const readBack = yield* storage.read(0, totalSize);
      expect(readBack.subarray(0, frameA.byteLength)).toEqual(frameA);
      expect(readBack.subarray(frameA.byteLength)).toEqual(frameB);

      yield* storage.truncate(frameA.byteLength);
      expect(yield* storage.size()).toBe(frameA.byteLength);
      expect(handle.getDurableBytes()).toEqual(frameA);
    });

    await Effect.runPromise(Effect.provide(program, handle.layer));
  });

  it("drops unflushed bytes on clean crash and truncates partial tail after mid-flush crash", async () => {
    const handle = makeInMemoryStorage();
    const committedFrame = encodeFrame({
      opType: WalOpType.Commit,
      payload: new Uint8Array([1, 2, 3, 4]),
    });
    const pendingFrame = encodeFrame({
      opType: WalOpType.Insert,
      payload: new Uint8Array([5, 6, 7, 8, 9, 10]),
    });

    await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* StorageAdapter;
        yield* storage.append(committedFrame);
        yield* storage.flush();
        yield* storage.append(pendingFrame);
      }).pipe(Effect.provide(handle.layer)),
    );

    handle.simulateCleanCrash();
    expect(handle.getDurableBytes()).toEqual(committedFrame);
    expect(handle.getPendingBytes().byteLength).toBe(0);

    await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* StorageAdapter;
        yield* storage.append(pendingFrame);
      }).pipe(Effect.provide(handle.layer)),
    );

    handle.simulatePartialFlushCrash(7);
    expect(handle.getDurableBytes().byteLength).toBe(
      committedFrame.byteLength + 7,
    );

    const recoveredBytes = await Effect.runPromise(
      Effect.gen(function* () {
        const storage = yield* StorageAdapter;
        const total = yield* storage.size();
        const bytes = yield* storage.read(0, total);
        const scan = scanValidFrames(bytes);
        expect(scan.frames).toHaveLength(1);
        expect(scan.validByteLength).toBe(committedFrame.byteLength);
        expect(scan.error?._tag).toBe("PartialFrameError");
        yield* storage.truncate(scan.validByteLength);
        return yield* storage.read(0, yield* storage.size());
      }).pipe(Effect.provide(handle.layer)),
    );

    expect(recoveredBytes).toEqual(committedFrame);
  });

  it("returns explicit StorageError on invalid offsets and truncate bounds", async () => {
    const handle = makeInMemoryStorage(new Uint8Array([1, 2, 3]));

    const badReadExit = await Effect.runPromiseExit(
      handle.adapter.read(10, 2),
    );
    expect(Exit.isFailure(badReadExit)).toBe(true);

    const badTruncateExit = await Effect.runPromiseExit(
      handle.adapter.truncate(10),
    );
    expect(Exit.isFailure(badTruncateExit)).toBe(true);

    const negativeReadExit = await Effect.runPromiseExit(
      handle.adapter.read(-1, 2),
    );
    expect(Exit.isFailure(negativeReadExit)).toBe(true);
  });
});
