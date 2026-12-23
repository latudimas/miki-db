# AGENTS.md

Instructions for AI coding agents working on **Miki DB** (`miki-db`).

## Non-Negotiable Rules
1. **Plan & Verify Before Coding:** Never implement Phase 2–6 storage/tx/outbox logic until the corresponding Quint spec in `specs/*.qnt` passes `quint typecheck` and `quint run` with all invariants holding.
2. **Strict Version Pinning:** Use `save-exact=true`. Never add caret (`^`) or tilde (`~`) ranges in `package.json`.
3. **Runtime Portability:** Zero `node:*` or `bun:*` imports inside `src/`. Stick strictly to standard Web APIs (`Uint8Array`, `DataView`, `TextEncoder`, `TextDecoder`, `crypto`, `navigator.locks`). Node/Playwright APIs belong only in `test/` and external adapters.
4. **Effect-TS Architecture:** Decouple side effects with `Context.Tag` and `Layer` (`StorageAdapter`, `Engine`, `Schema`, `Outbox`). Return explicit typed errors—never throw raw strings or swallow errors silently.
5. **Currency & Numeric Safety:** Never represent `INTEGER` / money columns with floating-point `number` math; support `bigint` / safe integer cents and `0`/`1` booleans for SQLite/D1 parity.
6. **Flat, Minimal Structure:** Do not over-abstract or introduce premature B+Trees, `JOIN`s, or multi-megabyte dependencies. Stick to the MVP scope in `docs/ROADMAP.md`.
7. **Always Update Progress:** After completing and verifying a task, check it off in `docs/ROADMAP.md`.
8. **No Codebase Comments:** Do not write comments (`//`, `/* ... */`, JSDoc) anywhere in `src/`, `test/`, or config code. Express intent exclusively through clear naming, explicit types, and small focused functions to avoid ambiguity or stale, misleading comments for future agents. Comments are permitted in `specs/*.qnt` for formal verification and checking purposes.

## Verification Checklist
- Run `pnpm quint:check` and `quint run` after any spec change.
- Run `pnpm typecheck` and `pnpm test` after any `src/` change.
- Run `pnpm test:browser` when touching OPFS or Web Worker adapters.
