# ADR 0003: Effect-TS Layer Architecture

## Status
Accepted

## Context
Storage failures (`QuotaExceededError`, lock contention, corrupted WAL tail) and write concurrency must be handled deterministically.

## Decision
Structure the core as composable Effect-TS services (`StorageAdapter`, `Engine`, `Schema`, `Outbox`) using `Context.Tag` / `Layer` and explicit tagged errors. Serialize writes via a single `Effect.Semaphore(1)` / queue inside the Worker, paired with `navigator.locks` for multi-tab safety.

## Consequences
- All failure modes are modeled explicitly in the type system rather than thrown as untyped exceptions.
- Core engine, WAL replay, and transaction logic can be tested deterministically in Node using an `InMemoryStorageAdapter` without requiring a browser runtime.
- Clean separation between pure engine logic and browser-specific OPFS / Worker adapters.
