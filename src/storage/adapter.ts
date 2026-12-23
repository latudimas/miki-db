import { Context, Data, type Effect } from "effect";

export type CheckpointSlot = "A" | "B";

export type StorageOperation =
  | "read"
  | "append"
  | "flush"
  | "truncate"
  | "size"
  | "readCheckpoint"
  | "writeCheckpoint";

export class StorageError extends Data.TaggedError("StorageError")<{
  readonly operation: StorageOperation;
  readonly message: string;
  readonly cause?: unknown;
}> {}

export interface StorageAdapterShape {
  readonly read: (
    offset: number,
    length: number,
  ) => Effect.Effect<Uint8Array, StorageError>;
  readonly append: (data: Uint8Array) => Effect.Effect<number, StorageError>;
  readonly flush: () => Effect.Effect<void, StorageError>;
  readonly truncate: (length: number) => Effect.Effect<void, StorageError>;
  readonly size: () => Effect.Effect<number, StorageError>;
  readonly readCheckpoint: (
    slot: CheckpointSlot,
  ) => Effect.Effect<Uint8Array, StorageError>;
  readonly writeCheckpoint: (
    slot: CheckpointSlot,
    data: Uint8Array,
  ) => Effect.Effect<void, StorageError>;
}

export class StorageAdapter extends Context.Service<
  StorageAdapter,
  StorageAdapterShape
>()("miki-db/StorageAdapter") {}
