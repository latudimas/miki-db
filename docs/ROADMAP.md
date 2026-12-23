# Miki DB MVP Roadmap

Check off tasks as they pass verification. Each phase includes a short **What You'll Learn** note so you can follow the database internals step by step.

## Phase 0 — Bootstrap & Toolchain
*Goal: Reproducible Nix + Node 26 + pnpm 12 + TypeScript 7 + Quint 0.33 environment.*
- [x] Add `flake.nix`, `.npmrc` (`save-exact=true`), `package.json`, `tsconfig.json`
- [x] Verify `nix develop`, `node -v` (26.x), `pnpm -v` (12.x), `quint --version` (0.33.x)
- [x] Configure Vitest (Node unit runner + browser config stub)
- [x] Add `README.md`, `AGENTS.md`, and `docs/adr/0001–0005.md`

## Phase 1 — Formal Verification in Quint (BEFORE Coding!)
*What you'll learn: Modeling crash recovery, atomic commits, and outbox guarantees as state machines.*
- [x] **1.1** Write `specs/wal.qnt`: model append, flush, power-loss partial frame, CRC32 check, and tail truncation on replay.
  - Invariant: `validPrefixPreserved` (no committed frame is ever lost or corrupted on recovery).
- [x] **1.2** Write `specs/tx.qnt`: model single-writer queue, buffered mutations, `COMMIT` (write+flush then apply in-memory), and `ROLLBACK` (discard buffer).
  - Invariant: `atomicVisibility` (readers never observe partial uncommitted writes).
- [x] **1.3** Write `specs/outbox.qnt`: model atomic append to `_outbox` inside user transaction + tombstone soft-deletes.
  - Invariant: `outboxMatchesCommitted` (every committed syncable mutation has exactly one outbox record).
- [x] **1.4** Pass `quint typecheck` and `quint run` (10,000+ steps) for all three specs.

## Phase 2 — Binary Codec & Storage Adapter
*What you'll learn: How databases turn JS objects into checksummed bytes on disk.*
- [x] **2.1** Implement pure-TS CRC32 checksum helper (`src/codec/crc32.ts`)
- [x] **2.2** Implement WAL frame encoder/decoder (`src/codec/frame.ts`) matching ADR-0002
- [x] **2.3** Define `StorageAdapter` Effect service (`read`, `append`, `flush`, `truncate`, `size`)
- [x] **2.4** Implement `InMemoryStorageAdapter` for fast deterministic Node tests
- [x] **2.5** Write unit tests for partial frames, flipped bits (CRC mismatch), and tail truncation

## Phase 3 — Schema & Core Engine (In-Memory + WAL Replay)
*What you'll learn: Schema validation, primary/secondary indexing, and deterministic crash recovery.*
- [x] **3.1** Define D1/SQLite-compatible primitives (`INTEGER`/`bigint`, `TEXT`, `REAL`, `BLOB`, `BOOLEAN` as `0`/`1`) and schema validation (`src/schema/`)
- [x] **3.2** Implement in-memory `Map` table store and secondary hash indexes (`src/engine/`)
- [x] **3.3** Implement single-writer transaction manager with `Effect.Semaphore(1)` (`BEGIN`, buffered writes, `COMMIT`, `ROLLBACK`)
- [x] **3.4** Implement startup WAL replay and corrupted-tail truncation matching `specs/wal.qnt` and `specs/tx.qnt`
- [x] **3.5** Write unit tests covering crash recovery, rollback isolation, and index consistency

## Phase 4 — Dual Query API (Shared AST, Builder & SQL Parser)
*What you'll learn: Designing a minimal query AST shared between a fluent TypeScript builder and a hand-written SQL parser.*
- [x] **4.1** Define the shared minimal AST (`CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, `SELECT` with `WHERE`, `ORDER BY`, `LIMIT`/`OFFSET`) in `src/query/`
- [x] **4.2** Implement the Effect-TS type-safe query builder emitting the shared AST
- [x] **4.3** Implement a tiny zero-dependency SQL lexer and recursive-descent parser emitting the same AST
- [x] **4.4** Implement the AST query executor using secondary indexes where applicable
- [x] **4.5** Write parity tests proving builder queries and SQL strings produce identical ASTs and results

## Phase 5 — Transactional Outbox
*What you'll learn: Guaranteeing atomic outbox capture and tombstone soft-deletes inside database transactions.*
- [x] **5.1** Implement `_outbox` system table and automatic mutation capture inside user transactions (`src/outbox/`)
- [x] **5.2** Implement tombstone soft-delete tracking and idempotent outbox record IDs matching `specs/outbox.qnt`
- [~] **5.3** *(Skipped — out of scope for Miki DB; D1 sync / remote sync orchestration belongs in `payu`)*
- [x] **5.4** Write unit tests verifying outbox atomicity on commit/rollback and crash recovery

## Phase 6 — OPFS Storage Adapter, Web Worker & Browser Verification
*What you'll learn: Running synchronous binary I/O in browsers via OPFS inside a Web Worker with multi-tab locking.*
- [x] **6.1** Implement `OPFSStorageAdapter` using `createSyncAccessHandle()` inside a Web Worker (`src/storage/`)
- [x] **6.2** Add multi-tab write coordination via `navigator.locks`
- [x] **6.3** Implement browser integration tests in `test/browser/` verifying persistence across reloads and simulated crashes
- [x] **6.4** Verify zero `node:*` / `bun:*` imports in `src/` and pass `pnpm test:browser`
