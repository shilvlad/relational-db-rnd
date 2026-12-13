# RDB kernel — typed relational rows

Reusable C++20 static library and a line-oriented SQL CLI, Linux only. Research baseline, not a production database. Build:

```sh
cmake -S kernel -B /tmp/rdb-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/rdb-build -j
ctest --test-dir /tmp/rdb-build --output-on-failure
mkdir -p /tmp/rdb-typed-demo
/tmp/rdb-build/rdb-cli /tmp/rdb-typed-demo
```

Use a fresh database directory; v5 is incompatible with v4 and earlier formats. One statement per line, optional trailing semicolon.

```sql
CREATE TABLE users (uid BIGINT PRIMARY KEY, name TEXT NOT NULL, age INTEGER, enabled BOOLEAN, note TEXT);
BEGIN;
INSERT INTO users (uid, name, age, enabled) VALUES (1, 'Alice', 32, true);
INSERT INTO users VALUES (2, 'O''Brien', NULL, false, 'new');
UPDATE users SET enabled = true, note = 'active' WHERE uid = 2;
SELECT name, enabled, note FROM users;
COMMIT;
DESCRIBE users;
DELETE FROM users WHERE uid = 1;
SHOW TABLES;
```

## SQL contract

1..32 columns, unquoted ASCII identifiers up to 63 characters, case-insensitive identifiers/keywords, exactly one inline INTEGER or BIGINT PRIMARY KEY (implies NOT NULL), other columns nullable unless NOT NULL. INTEGER has signed 32-bit range; BIGINT signed 64-bit; BOOLEAN true/false only; TEXT byte strings in single quotes with doubled apostrophe; SQL NULL distinct from empty string and text 'NULL'. TEXT output is quoted and escapes control bytes. No character set/collation validation. INTEGER stored in 8 bytes like BIGINT for now. Row/blob total encoded size <=4096 bytes; catalog shares this bound. No implicit conversions, default expressions, table-level/composite keys or PK updates. INSERT one row with optional explicit column list (omitted nullable values NULL), SELECT * or column projection with optional primary-key equality, UPDATE multiple literal assignments by PK, DELETE by PK, DESCRIBE, SHOW TABLES, BEGIN/COMMIT/ROLLBACK. Scans sorted by numeric PK for deterministic display, not SQL ORDER BY semantics. No joins, predicates other than PK equality, ALTER/DROP, secondary indexes, network protocol or query optimizer.

Autocommit by default; statement errors do not automatically abort explicit transactions, failed COMMIT closes it; EOF rolls back open transactions. CLI returns nonzero if any command fails. Existing durably created database directory required; optional --checkpoint-every N (0 disables). Do not use valuable data.

## Layering and storage

- rdb/engine.hpp: reusable Engine/Transaction API; string keys (1..128 bytes), optional binary blobs (0..4096 bytes), write_blob/read_blob/scan_blob, tombstones, read-your-own-writes, explicit/RAII rollback, snapshot isolation and first-committer-wins. Scalar read/write/scan wrappers preserve signed int64 API using eight little-endian bytes; use a consistent API per key namespace.
- rdb/sql.hpp: transactionally stored schema descriptor c:table, whole encoded typed row r:table:decimal_id. Schema v1: version u8, column count u8, each name length u8, name bytes, type u8 (1 BIGINT, 2 INTEGER, 3 BOOLEAN, 4 TEXT), flags u8 (bit0 PK, bit1 NOT NULL). Row v1: version u8, each column presence u8, present integer 8 LE bytes, boolean 1 byte, text length u16 + bytes. Null has no payload. Encoded PK must match row key on read. No per-column keys. Catalog and rows can be created in one transaction. Duplicate concurrent PK insert conflicts at commit. Low-level callers must not corrupt SQL reserved namespaces.
- rdb-cli: local single-session shell; multiple in-process sessions supported. Exclusive file lock prevents second writer process.

Full-blob MVCC versions deliberately retained as control baseline; hybrid K32 delta implementation not yet ported to typed rows. Ordered in-memory map is primary lookup and prefix scan, not disk index. Global state latch, single batch writer; no predicate validation or serializability. At most 65,536 live keys (including catalog) and 65,536 writes/transaction; historical versions and batches not subject to a global memory budget. Commit may reject capacity or conflict. I/O/allocation failures fail-stop.

## Durability v5

32-byte little-endian frame header: magic u32 (image 0x35424452 / WAL 0x35584e54), version u32=5, LSN u64, entry count u32, payload bytes u32, reserved u32=0, CRC32C u32 (first 28 bytes). Entries sorted by key: key length u16, present flag u8, reserved u8, value length u32, key bytes, value bytes. Tombstone flag=0 and length=0; present empty blob allowed. Trailing CRC32C covers header+payload. Checkpoint contains only current live entries. Bounds and header CRC checked before allocation; frame cap derived from key/value/count limits (~265 MiB), no streaming decode yet. Full frame verified before replay; incomplete last frame ignored/truncated, complete corrupt frame rejected. LSN contiguous for WAL. Writer validates write sets, appends and fsyncs before installing/publishing versions and ACK. On reopen fsync recovered suffix before serving. Rotation: checkpoint.tmp, fsync, rename, fsync directory, reopen append; pinned snapshots remain in memory. Process SIGKILL tests do not establish physical power-loss durability. No backup, replication, page store or snapshot recovery across restart.

Tests: existing scalar and SQL regression suite, typed constraints and integer boundaries, nullable/empty text, apostrophes, projection, concurrent update conflict, old typed snapshots, DDL rollback, binary values, restart. Independent Python decoder checks typed bytes, SQL crash at nine WAL/checkpoint boundaries, exclusive open, corruption and prefix cuts. TSan and ASan/UBSan CTest. Future: secondary indexes and predicate execution; compare full-row vs hybrid deltas on wide typed rows with real measurements; background page-based checkpoint and physical storage tests.
