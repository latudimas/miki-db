# Miki DB

A pure-TypeScript, zero-Wasm, browser-native relational database engine built with **Effect-TS** and backed by an append-only binary **WAL** on **OPFS** (Origin Private File System).

Designed for local-first web apps (first proof-of-concept: **payu** POS syncing to Cloudflare D1) while remaining portable across any browser or JS runtime.

## Why?
- **Zero Wasm boundary tax:** Data stays in JS typed arrays/objects from storage to UI.
- **No `COOP`/`COEP` ceremony:** Uses OPFS `createSyncAccessHandle()` inside a Web Worker.
- **Formally verified core:** State machines for WAL crash recovery, atomic transactions, and the transactional outbox are specified and model-checked in **Quint** (`specs/*.qnt`) before implementation.
- **Dual API, one AST:** Write type-safe queries with the Effect-TS query builder or run SQL strings through a tiny lexer/parser—both compile to the same AST.

## Development Environment
Requires [Nix](https://nixos.org/) with flakes enabled (pinned to Node.js 26 LTS, pnpm 12, TypeScript 7, Quint 0.33):

    nix develop
    pnpm install

## Key Commands

    pnpm quint:check
    quint run specs/wal.qnt --invariant=validPrefixPreserved
    quint run specs/tx.qnt --invariant=atomicVisibility
    quint run specs/outbox.qnt --invariant=outboxMatchesCommitted
    pnpm typecheck
    pnpm test
    pnpm test:browser

## Roadmap
See [`docs/ROADMAP.md`](./docs/ROADMAP.md) for the phased MVP checklist and learning notes.
