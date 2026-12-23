import { Context, Data, Effect, Layer, Semaphore } from "effect";

export type LockMode = "exclusive" | "shared";

export class LockError extends Data.TaggedError("LockError")<{
  readonly lockName: string;
  readonly message: string;
  readonly cause?: unknown;
}> {}

export interface WebLockLike {
  readonly name: string;
  readonly mode: string;
}

export interface WebLockManagerLike {
  request<T>(
    name: string,
    options: { readonly mode: LockMode },
    callback: (lock: WebLockLike | null) => Promise<T>,
  ): Promise<T>;
}

export interface LockLease {
  readonly lockName: string;
  readonly mode: LockMode;
  readonly release: () => Effect.Effect<void>;
}

export interface WriteLockShape {
  readonly acquire: (
    lockName: string,
    mode?: LockMode,
  ) => Effect.Effect<LockLease, LockError>;
  readonly withExclusiveLock: <A, E, R>(
    lockName: string,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | LockError, R>;
  readonly withSharedLock: <A, E, R>(
    lockName: string,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | LockError, R>;
}

export class WriteLock extends Context.Service<WriteLock, WriteLockShape>()(
  "miki-db/WriteLock",
) {}

const resolveNavigatorLockManager = (
  provided?: WebLockManagerLike,
): WebLockManagerLike | undefined => {
  if (provided !== undefined) {
    return provided;
  }
  if (typeof navigator !== "undefined" && "locks" in navigator) {
    return navigator.locks as unknown as WebLockManagerLike;
  }
  return undefined;
};

export const makeNavigatorWriteLock = (
  providedManager?: WebLockManagerLike,
): WriteLockShape => {
  const acquire = (
    lockName: string,
    mode: LockMode = "exclusive",
  ): Effect.Effect<LockLease, LockError> =>
    Effect.suspend(() => {
      const manager = resolveNavigatorLockManager(providedManager);
      if (manager === undefined || typeof manager.request !== "function") {
        return Effect.fail(
          new LockError({
            lockName,
            message: "Web Locks API (navigator.locks) is unavailable",
          }),
        );
      }

      return Effect.tryPromise({
        try: () =>
          new Promise<LockLease>((resolveAcquire, rejectAcquire) => {
            let released = false;
            let resolveRelease = (): void => {};
            const releasePromise = new Promise<void>((resolve) => {
              resolveRelease = resolve;
            });

            const release = (): Effect.Effect<void> =>
              Effect.sync(() => {
                if (!released) {
                  released = true;
                  resolveRelease();
                }
              });

            manager
              .request(lockName, { mode }, async () => {
                resolveAcquire({
                  lockName,
                  mode,
                  release,
                });
                await releasePromise;
              })
              .catch((cause) => {
                rejectAcquire(cause);
              });
          }),
        catch: (cause) =>
          new LockError({
            lockName,
            message:
              cause instanceof Error
                ? cause.message
                : `Failed to acquire lock '${lockName}'`,
            cause,
          }),
      });
    });

  return {
    acquire,
    withExclusiveLock: (lockName, effect) =>
      Effect.acquireUseRelease(
        acquire(lockName, "exclusive"),
        () => effect,
        (lease) => lease.release(),
      ),
    withSharedLock: (lockName, effect) =>
      Effect.acquireUseRelease(
        acquire(lockName, "shared"),
        () => effect,
        (lease) => lease.release(),
      ),
  };
};

export const makeInMemoryWriteLock = (): WriteLockShape => {
  const semaphores = new Map<string, Semaphore.Semaphore>();

  const getSemaphore = (lockName: string): Semaphore.Semaphore => {
    let sem = semaphores.get(lockName);
    if (sem === undefined) {
      sem = Semaphore.makeUnsafe(1);
      semaphores.set(lockName, sem);
    }
    return sem;
  };

  const acquire = (
    lockName: string,
    mode: LockMode = "exclusive",
  ): Effect.Effect<LockLease, LockError> =>
    Effect.gen(function* () {
      const semaphore = getSemaphore(lockName);
      yield* semaphore.take(1);
      let released = false;
      return {
        lockName,
        mode,
        release: () =>
          Effect.suspend(() => {
            if (released) {
              return Effect.void;
            }
            released = true;
            return Effect.asVoid(semaphore.release(1));
          }),
      };
    });

  return {
    acquire,
    withExclusiveLock: (lockName, effect) =>
      Effect.acquireUseRelease(
        acquire(lockName, "exclusive"),
        () => effect,
        (lease) => lease.release(),
      ),
    withSharedLock: (lockName, effect) =>
      Effect.acquireUseRelease(
        acquire(lockName, "shared"),
        () => effect,
        (lease) => lease.release(),
      ),
  };
};

export const NavigatorWriteLockLive: Layer.Layer<WriteLock> = Layer.succeed(
  WriteLock,
  makeNavigatorWriteLock(),
);

export const InMemoryWriteLockLive: Layer.Layer<WriteLock> = Layer.sync(
  WriteLock,
  makeInMemoryWriteLock,
);
