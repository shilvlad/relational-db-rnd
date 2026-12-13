# RDB kernel — first relational vertical slice

A reusable C++20 static library and a line-oriented SQL CLI, independent of the earlier benchmark binaries. Linux only. This is a research baseline, not a production database. Build:

```sh
cmake -S kernel -B /tmp/rdb-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/rdb-build -j
ctest --test-dir /tmp/rdb-build --output-on-failure
mkdir -p /tmp/rdb-demo
/tmp/rdb-build/rdb-cli /tmp/rdb-demo
```

One statement per line, optional trailing semicolon. Example:

```sql
CREATE TABLE accounts (id BIGINT PRIMARY KEY, value BIGINT);
BEGIN;
INSERT INTO accounts VALUES (1, 100);
INSERT INTO accounts VALUES (2, 200);
UPDATE accounts SET value = 150 WHERE id = 1;
SELECT * FROM accounts;
COMMIT;
DELETE FROM accounts WHERE id = 2;
SHOW TABLES;
SELECT * FROM accounts WHERE id = 1;
```

Supported SQL subset: exact fixed schema shown above, unquoted case-insensitive ASCII identifiers, signed 64-bit integer literals, INSERT single row, SELECT * with optional primary-key equality, UPDATE value literal by primary key, DELETE by primary key, SHOW TABLES, BEGIN/COMMIT/ROLLBACK. Autocommit by default. SELECT scans are sorted by numeric ID. No NULL, expressions, joins, DROP/ALTER, arbitrary schemas, secondary indexes, network protocol or query optimizer. A statement error does not automatically abort an explicit transaction; failed COMMIT closes it. EOF rolls back an open transaction. CLI returns nonzero if any command fails. Database directory must already exist and be durably created; optional --checkpoint-every N (0 disables). Do not use valuable data.

## Layering

- rdb/engine.hpp: reusable Engine/Transaction API; arbitrary string keys (1..128 bytes), optional signed BIGINT, write/erase/read/prefix scan, read-your-own-writes, explicit/RAII rollback, snapshot isolation and first-committer-wins.
- rdb/sql.hpp: transactionally stored catalog c:table, row keys r:table:id; uniqueness checked on insert, concurrent duplicate insert resolved at commit. Catalog and rows share a WAL transaction. The ordered in-memory map serves primary-key lookup and range scan; no disk B-tree. Low-level API is not namespace-restricted, so callers must not corrupt SQL reserved namespaces.
- rdb-cli: local single-session shell. Multiple sessions within the same process supported via library. Exclusive file lock prevents another writer process.

Dynamic insert/delete use MVCC tombstones. GC retains the visible predecessor for the oldest active snapshot; can remove a tombstone only when no older snapshot needs it. Scan overlays local writes/deletes. For this single scalar payload, deliberately use full value versions rather than hybrid K32 checkpoints for wide rows; performance comparison and multi-column integration remain open. No new performance claims. Global state latch and single batch writer; no predicate validation or serializability. At most 65,536 live keys (catalog included) and 65,536 writes per transaction; commit may reject conflicts or capacity; historic tombstones may exceed live-key count. I/O failure is fail-stop.

## Durability v4

Incompatible with v1-v3 experimental formats; no migration. Each checkpoint/WAL frame has a 32-byte little-endian header: magic u32 (image 0x34424452 / WAL 0x34584e54), version u32=4, LSN u64, entry count u32, payload bytes u32, reserved u32=0, CRC32C u32 (first 28 bytes). Entries sorted by key, each key length u16, present flag u8, reserved u8, signed value encoded as u64 bit pattern (zero for tombstone), raw key bytes. Trailing CRC32C covers header+payload. Checkpoint contains only current live entries. Bounds and header CRC checked before allocation, full frame verified before replay; incomplete last frame ignored/truncated, complete corrupt frame rejected. LSN contiguous for WAL. Before publication the writer validates entire write sets and batch overlaps, writes and fsyncs, installs versions, publishes LSN, then ACKs. On reopen fsync recovered suffix before serving. Rotation writes checkpoint.tmp, fsync, rename, fsync directory, reopen append; pinned snapshots remain in memory. Process SIGKILL tests do not establish physical power-loss durability. No replication, backups, page-based persistence or recovery of old snapshots across restart.

Tests: CTest dynamic keys, old snapshots across delete/reinsert/rotation, local writes and scans, catalog rollback/visibility, concurrent duplicate PK, signed bounds, concurrent overlapping write sets and repeatable scans, exact recovered per-key totals. Python independent decoder and real CLI crash at nine WAL/checkpoint boundaries, exclusive open, corruption and all prefix cuts of a final WAL frame. TSan and ASan/UBSan CTest. Future: general schema/typed rows, durable secondary indexes, SQL parser expansion, performance comparisons and physical storage tests.
