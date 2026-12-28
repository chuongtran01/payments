# Database indexes

An index is a sorted copy of a few columns, each entry pointing at its row. Postgres can jump into it at a value and read forward, instead of reading the whole table. The right index depends on the query: which columns it matches, in which order it reads them, and what it returns.

## Reading a plan

`EXPLAIN (ANALYZE, BUFFERS)` runs the query and shows what Postgres did, not what it guessed.

| In the plan | Means |
| --- | --- |
| `Seq Scan` · `Index Scan` · `Index Only Scan` | read the whole table · follow an index to each row · answer from the index alone |
| `Bitmap Heap Scan` | collect matches from an index first, then visit the table's pages in order |
| `actual time` · `rows` · `loops` | milliseconds to the first row and the last · rows per loop · how many times it ran |
| `Rows Removed by Filter` | rows read for nothing: the index didn't narrow them down |
| `Heap Fetches` | in an index-only scan, rows it still checked in the table, on pages changed since the last VACUUM |
| `Buffers: shared hit` · `read` | 8 KB pages found in Postgres's cache · pages it had to fetch: the real cost of a query |

With `loops=3`, multiply `rows` by 3: a parallel scan shows each worker's average.

## Designing an index

- **Equality first, then range, then order.** `account_id = ?`, then `created_at` between two dates, then `ORDER BY created_at, id`. The index on `(account_id, created_at, id)` jumps to one wallet at one date, and reads its rows already sorted.
- **`INCLUDE`, to cover.** Extra columns in the index's leaves, which can't be searched on but come back with each entry. With `direction` and `amount` there, sums never visit the table.
- **Partial, when only some rows matter.** `WHERE published_at IS NULL`: the outbox's index holds only events still to publish, so it stays tiny forever.
- **Every index has a price.** Disk, memory, and a little more work on every `INSERT`. `entries` has four now.
- **`CREATE INDEX CONCURRENTLY`.** Two passes over the table instead of a lock on it, so writes carry on. It's slower, and never runs inside a transaction: its migration file holds that one statement. If it fails, it leaves an `INVALID` index to drop before trying again.

## Indexes on entries

| Index | For |
| --- | --- |
| `entries_pkey` on `(id)` | each entry |
| `entries_transaction_id_idx` on `(transaction_id)` | a transaction's entries |
| `entries_account_id_id_idx` on `(account_id, id)` | an account's entries, in the order they were posted |
| `entries_account_id_created_at_idx` on `(account_id, created_at, id) INCLUDE (direction, amount)` | statements, and balances before a date |

## Statements, before and after

A statement asks for two things: the balance before its first day, and its entries a page of 500 at a time, keyed on `(created_at, id)`. With 2 years of history, a shop with 105,120 entries, asking for October:

| Query | Before: `(account_id, id)` | After: `(account_id, created_at, id)` |
| --- | --- | --- |
| Opening balance | Bitmap Heap Scan: all 105,120 entries, 12,775 removed by filter, 12,980 table pages · 27 ms | Index Only Scan: 92,345 entries, 0 heap fetches, 761 index pages · 19 ms |
| First page | Parallel Bitmap Heap Scan of all 105,120, then a sort of October's 4,464 · 13 ms | Index Scan: 500 rows in order, then the `LIMIT` stops it · 3.7 ms |

The page now costs the same for any month, however much history there is. The balance still adds up every earlier entry, only from far fewer pages; to stop it growing with history, it would start from a stored balance at a month's end.

## Trying it

```sh
# 2 years of deposits, every 2 minutes, a fifth of them to the wallet in $S
docker compose exec -T postgres psql -U payments -d wallet -v ON_ERROR_STOP=1 -v wallet=$S < loadtest/history.sql

# the statement's two query plans
docker compose exec -T postgres psql -U payments -d wallet -v wallet=$S < loadtest/statement.sql

# the slowest queries on average, from pg_stat_statements
make slow-queries
```
