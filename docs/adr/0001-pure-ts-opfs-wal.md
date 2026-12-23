# ADR 0001: Pure-TypeScript Engine with OPFS Append-Only WAL

## Status
Accepted

## Context
We want a local-first, SQL-family browser database without a `.wasm` wrapper, usable in POS apps like `payu` that sync with Cloudflare D1.

## Decision
Build Miki DB in pure TypeScript + Effect-TS using an append-only Write-Ahead Log (WAL) persisted via OPFS `createSyncAccessHandle()` inside a Web Worker, with in-memory `Map` tables and secondary hash indexes. Defer B+Tree disk paging to post-MVP.

## Consequences
- Zero Wasm boundary overhead: data stays in JS typed arrays and objects from storage to UI.
- No `COOP`/`COEP` headers required (unlike `SharedArrayBuffer`-based Wasm SQLite builds).
- Simple crash recovery by truncating any corrupted or partial WAL tail on replay.
- Straightforward debugging in standard browser DevTools.
- Trade-off: the active dataset must fit comfortably in RAM (well-suited for single-store POS catalogs and active ledgers).
