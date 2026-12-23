# ADR 0002: Binary WAL Frame Format

## Status
Accepted

## Context
JSON logs are verbose and slow to checksum; full SQLite 4 KB physical page frames are unnecessary for an MVP logical engine.

## Decision
Frame every WAL record using `DataView` / `Uint8Array`:

```text
[4B magic/version][4B payload_length][4B CRC32][1B op_type][...payload]
```

Where `op_type` is:
- `0x01` — `INSERT`
- `0x02` — `UPDATE`
- `0x03` — `DELETE`
- `0x04` — `COMMIT`
- `0x05` — `SCHEMA`

## Consequences
- Compact binary storage with zero external codec dependencies.
- Fast CRC32 validation on startup replay.
- Safe, deterministic tail truncation after mid-write power loss or tab crash.
