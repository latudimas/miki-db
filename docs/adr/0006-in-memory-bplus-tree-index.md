# ADR 0006: In-Memory B+Tree Secondary Indexes & Dynamic Index DDL

## Status
Accepted

## Context
Miki DB MVP (ADR 0001) used in-memory JavaScript `Map` hash indexes for secondary lookups. While hash maps give O(1) exact `=` lookups, they cannot accelerate range predicates (`<`, `<=`, `>`, `>=`), composite prefix lookups, or sorted `ORDER BY ... LIMIT` queries without scanning and sorting the entire table. Additionally, indexes could only be declared at `CREATE TABLE` time and lacked `UNIQUE` enforcement.

## Decision
1. Implement a pure-TypeScript, zero-dependency in-memory **B+Tree** (`src/engine/btree.ts`) with linked leaf nodes (`next`/`prev`) supporting:
   - Strictly ordered typed composite tuple keys (`INTEGER` `bigint`, `TEXT`, `REAL`, `BOOLEAN`, `NULL` with SQLite null-first ordering).
   - Duplicate keys stored cleanly via composite `(indexedColumns..., primaryKey)` ordering (or unique enforcement rejecting duplicate indexed tuples).
   - O(log N) exact lookups, O(log N + K) forward and reverse range scans, composite prefix scans, and index-ordered `ORDER BY` + `LIMIT`/`OFFSET` streaming.
2. Introduce a new B+Tree-backed `BTreeTableStore` (`src/engine/btree-table-store.ts`) while keeping the original hash-based `TableStore` (`src/engine/table-store.ts`) preserved and marked `// deprecated`.
3. Extend the binary WAL (`op_type` `0x06` `CREATE_INDEX` and `0x07` `DROP_INDEX`) and shared query AST / SQL parser / Effect builder to support WAL-persisted `CREATE [UNIQUE] INDEX` and `DROP INDEX` (single and composite columns) with transactional backfill and crash replay.
4. Formally model and verify the B+Tree invariants (sorted keys, height balance, leaf-chain integrity, and range-scan equivalence against a linear oracle) in `specs/btree.qnt` before implementation.

## Consequences
- Range queries, composite prefix predicates, and `ORDER BY ... LIMIT` queries run in O(log N + K) without full-table scans or full sorts.
- `UNIQUE` secondary indexes are enforced transactionally with automatic rollback on violation.
- Dynamic index creation and removal survive restarts via deterministic WAL replay.
- Keeping the B+Tree in-memory preserves Miki DB's simple append-only WAL format and zero-Wasm architecture while deferring 4 KB disk paging.
