import { Data } from "effect";

export class OutboxRecordNotFoundError extends Data.TaggedError(
  "OutboxRecordNotFoundError",
)<{
  readonly seq: bigint;
}> {}
