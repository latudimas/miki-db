# ADR 0005: Dual Query API with Shared AST

## Status
Accepted

## Context
Application code (like `payu`) benefits from type-safe builders, while open-source users, migrations, and Cloudflare D1 sync benefit from SQL strings.

## Decision
Define a single minimal AST supporting `CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, and `SELECT` (`WHERE` with `=`, `!=`, `<`, `>`, `AND`, `OR`, `ORDER BY`, `LIMIT`/`OFFSET`). Both the Effect-TS query builder and a tiny SQL lexer/parser emit this same AST.

## Consequences
- Only one query execution path to maintain, optimize, and test.
- Programmatic builder calls and SQL string queries are guaranteed to behave identically.
- Keeps the parser small and dependency-free while covering the MVP query surface.
