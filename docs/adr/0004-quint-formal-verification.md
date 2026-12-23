# ADR 0004: Quint Formal Verification Before Implementation

## Status
Accepted

## Context
Writing ACID transactions, crash recovery, and outbox sync from scratch carries a high risk of subtle data-loss or consistency bugs.

## Decision
Model and verify three state machines in Quint (`specs/wal.qnt`, `specs/tx.qnt`, `specs/outbox.qnt`) before writing their TypeScript implementations. Every spec must pass `quint typecheck` and `quint run` invariants covering partial writes, rollback atomicity, and outbox consistency.

## Consequences
- Design-level flaws in crash recovery, transaction isolation, and outbox atomicity are caught before writing production TypeScript code.
- The Quint specs serve as executable documentation and a reference oracle for unit and property-based tests.
