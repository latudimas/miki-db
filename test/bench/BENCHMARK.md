# Table Store Benchmark: HashMap vs. B+Tree

Comparison between the deprecated hash-indexed `TableStore` (`src/engine/table-store.ts`) and the B+Tree-indexed `BTreeTableStore` (`src/engine/btree-table-store.ts`).

## Test Setup

- **Benchmark file:** `test/bench/table-store.bench.test.ts`
- **Command:** `pnpm bench` (`vitest run --project bench`)
- **Environment:** Node.js `v26.15.1` (Nix devShell, `aarch64-darwin`)
- **Dataset:** `10,000` seeded rows (`id`, `sku`, `category`, `price_cents`, `active`) with 3 single-column indexes (`sku`, `category`, `price_cents`) plus 1 composite index (`idx_cat_price` on `(category, price_cents)`) on `BTreeTableStore`
- **Correctness check:** Every query workload asserts exact row equivalence between both stores before timing.

## Results (10,000 Rows)

| Workload | HashMap `TableStore` (deprecated) | B+Tree `BTreeTableStore` | Comparison |
| :--- | ---: | ---: | :--- |
| **Bulk INSERT** (1,000 rows, 3 indexes) | `2,910.9 µs` | `3,684.4 µs` | `1.27x` slower |
| **Exact PK lookup** (`getByPrimaryKey`) | `1.3 µs` | `1.3 µs` | `1.01x` faster (tied) |
| **Exact Secondary lookup** (`findByIndex("sku")`) | `1.1 µs` | `2.4 µs` | `2.17x` slower |
| **Range scan** (`price_cents BETWEEN 45000 AND 46000`) | `2,427.2 µs` | `29.5 µs` | **`82.30x` faster** |
| **Sorted Top-20** (`ORDER BY price_cents DESC LIMIT 20`) | `4,253.9 µs` | `7.4 µs` | **`578.58x` faster** |
| **Composite Top-20** (`category='coffee' AND price_cents>=40000 ORDER BY price_cents DESC LIMIT 20`) | `774.0 µs` | `8.0 µs` | **`96.73x` faster** |
| **Single-row UPDATE** (indexed `price_cents`) | `16.4 µs` | `5.7 µs` | **`2.87x` faster** |

## Summary

- **Point lookups & bulk writes:** Primary-key lookups stay tied at `~1.3 µs` because `BTreeTableStore` retains an O(1) primary `Map`. Exact secondary equality trades `~1.3 µs` (`O(log N)` vs `O(1)`), and bulk inserts add `~27%` overhead from B+Tree node splits.
- **Range, composite, and sorted pagination:** Walking doubly-linked B+Tree leaf nodes eliminates full-table scans and full-array sorting, yielding **82×–578×** speedups on 10,000 rows (with the gap widening further as row count grows).
- **Indexed updates:** Updating an indexed numeric column is **2.87× faster** on `BTreeTableStore` because it avoids string-encoding index keys and pruning empty `Set` buckets on every write.
