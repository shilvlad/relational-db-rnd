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

1..32 columns, unquoted ASCII identifiers up to 63 characters, case-insensitive identifiers/keywords, exactly one inline INTEGER or BIGINT PRIMARY KEY (implies NOT NULL), other columns nullable unless NOT NULL. INTEGER has signed 32-bit range; BIGINT signed 64-bit; BOOLEAN true/false only; TEXT byte strings in single quotes with doubled apostrophe; SQL NULL distinct from empty string and text 'NULL'. TEXT output is quoted and escapes control bytes. No character set/collation validation. INTEGER stored in 8 bytes like BIGINT for now. Row/blob total encoded size <=4096 bytes; catalog shares this bound. No implicit conversions, default expressions, table-level/composite keys or PK updates. INSERT one or multiple VALUES tuples with optional explicit column list (omitted nullable values NULL), SELECT * or column projection with optional predicates, UPDATE multiple literal assignments and DELETE with required WHERE, DESCRIBE, SHOW TABLES, BEGIN/COMMIT/ROLLBACK. Scans sorted by numeric PK for deterministic display, not SQL ORDER BY semantics. See the later sections for JOIN, indexes, DROP, and experimental client protocol; no ALTER or cost-based optimizer.

Autocommit by default; statement errors do not automatically abort explicit transactions, failed COMMIT closes it; EOF rolls back open transactions. CLI returns nonzero if any command fails. Existing durably created database directory required; optional --checkpoint-every N (0 disables). Do not use valuable data.

## Layering and storage

- rdb/engine.hpp: reusable Engine/Transaction API; string keys (1..128 bytes), optional binary blobs (0..4096 bytes), write_blob/read_blob/scan_blob, tombstones, read-your-own-writes, explicit/RAII rollback, snapshot isolation and first-committer-wins. Scalar read/write/scan wrappers preserve signed int64 API using eight little-endian bytes; use a consistent API per key namespace.
- rdb/sql.hpp: transactionally stored schema descriptor c:table, whole encoded typed row r:table:decimal_id. Schema v1: version u8, column count u8, each name length u8, name bytes, type u8 (1 BIGINT, 2 INTEGER, 3 BOOLEAN, 4 TEXT), flags u8 (bit0 PK, bit1 NOT NULL). Schema v2 additionally stores a length-prefixed index name per column (zero length if none); v1 remains readable. Row v1: version u8, each column presence u8, present integer 8 LE bytes, boolean 1 byte, text length u16 + bytes. Null has no payload. Encoded PK must match row key on read. No per-column keys. Catalog and rows can be created in one transaction. Duplicate concurrent PK insert conflicts at commit. Low-level callers must not corrupt SQL reserved namespaces.
- rdb-cli: local single-session shell; multiple in-process sessions supported. Exclusive file lock prevents second writer process.

Full-blob MVCC versions deliberately retained as control baseline; hybrid K32 delta implementation not yet ported to typed rows. Ordered in-memory map implements primary lookup and secondary equality prefix scans, not disk B-tree. Global state latch, single batch writer; no predicate validation or serializability. At most 65,536 live keys (including catalog) and 65,536 writes/transaction; historical versions and batches not subject to a global memory budget. Commit may reject capacity or conflict. I/O/allocation failures fail-stop.

## Durability v5

32-byte little-endian frame header: magic u32 (image 0x35424452 / WAL 0x35584e54), version u32=5, LSN u64, entry count u32, payload bytes u32, reserved u32=0, CRC32C u32 (first 28 bytes). Entries sorted by key: key length u16, present flag u8, reserved u8, value length u32, key bytes, value bytes. Tombstone flag=0 and length=0; present empty blob allowed. Trailing CRC32C covers header+payload. Checkpoint contains only current live entries. Bounds and header CRC checked before allocation; frame cap derived from key/value/count limits (~265 MiB), no streaming decode yet. Full frame verified before replay; incomplete last frame ignored/truncated, complete corrupt frame rejected. LSN contiguous for WAL. Writer validates write sets, appends and fsyncs before installing/publishing versions and ACK. On reopen fsync recovered suffix before serving. Rotation: checkpoint.tmp, fsync, rename, fsync directory, reopen append; pinned snapshots remain in memory. Process SIGKILL tests do not establish physical power-loss durability. No backup, replication, page store or snapshot recovery across restart.

Tests: existing scalar and SQL regression suite, typed constraints and integer boundaries, nullable/empty text, apostrophes, projection, concurrent update conflict, old typed snapshots, DDL rollback, binary values, restart. Independent Python decoder checks typed bytes, SQL crash at nine WAL/checkpoint boundaries, exclusive open, corruption and prefix cuts. TSan and ASan/UBSan CTest. Future: composite/range indexes, aggregates, sorting, cost-based planning; compare full-row vs hybrid deltas on wide typed rows with real measurements; background page-based checkpoint and physical storage tests.

## Secondary indexes and query execution

```sql
CREATE INDEX users_age ON users (age);
EXPLAIN SELECT uid, name FROM users WHERE age = 32 AND enabled = true;
SELECT uid, name FROM users WHERE age >= 18 AND enabled = true;
UPDATE users SET enabled = false WHERE age IS NULL;
DELETE FROM users WHERE name = 'Alice';
SHOW INDEXES FROM users;
```

WHERE supports AND conjunctions of column/literal comparisons (=, !=, <>, <, <=, >, >=) and IS NULL / IS NOT NULL. NULL comparisons are unknown and excluded. No OR, expressions, subqueries, casts, joins or collation support; TEXT comparison is lexicographic bytes. UPDATE/DELETE operate on all matching snapshot rows and stage the entire statement before applying it to private write set. UPDATE/DELETE require WHERE. Single-column nonunique indexes on non-PK INTEGER/BIGINT/BOOLEAN (including NULL), one per column, globally unique index names. TEXT filters use full scan. Secondary indexes use x:index_name:typed_value:decimal_pk keys and present empty blobs; global name registry n:index_name points to table. Row and index changes share one WAL frame, including tombstones. Index entries count toward the existing 65,536 live-key/write-set caps. DROP INDEX removes the descriptor, name registry and physical index entries atomically. WAL remains v5; see advanced ordered indexes below for the current CREATE INDEX behavior.

CREATE INDEX builds from snapshot plus own writes; validates row prefix (including newer tombstones and earlier accepted batch writes) at commit. Every DML validates exact catalog key against its snapshot; concurrent index creation and stale DML therefore cannot both commit in an order that misses index entries. Same transaction may create index and modify rows. DDL may abort under concurrent writes and must be retried; no online build/backfill. These guards are opt-in and do not provide general serializability. Low-level engine clients must respect namespaces and SQL invariants. No DDL-induced per-table write lock for ordinary DML. Prefix validation scans the range at commit; conservative correctness baseline.

EXPLAIN SELECT reports Empty Result, Primary Key Lookup, Index Scan using name, or Full Scan. Fixed rules prioritize PK equality, then first usable secondary equality/IS NULL, otherwise full scan. Residual filters always evaluated; comparison/range predicates are not range-index optimized. No statistics, optimizer costs or performance claims. Index scans and base rows use same snapshot, including private writes; stale/dangling entries raise errors. Tests cover equal results before/after build, DDL/DML conflict in both orders, delete during build, multiple indexes, NULL, rollback, old snapshots, index reinsert, recovery, and nine additional SIGKILL boundaries with independent index key oracle.

## Query execution v4: aggregation, grouping, ordering and runtime metrics

```sql
SELECT age, COUNT(*) AS n, AVG(age) AS mean FROM users GROUP BY age ORDER BY n DESC, age ASC NULLS LAST LIMIT 10 OFFSET 0;
SELECT COUNT(*), SUM(age), MIN(age), MAX(age) FROM users WHERE enabled = true;
EXPLAIN ANALYZE SELECT COUNT(*) FROM users WHERE age = 32;
```

SELECT supports column aliases via AS, COUNT(*) and COUNT(column), SUM/AVG on INTEGER or BIGINT, MIN/MAX on supported types, GROUP BY one or more columns, ORDER BY projected column labels or aliases (ASC/DESC, NULLS FIRST/LAST), nonnegative integer LIMIT/OFFSET. NULL values form a single group; aggregates other than COUNT(*) ignore NULL, COUNT on empty input returns zero, other aggregates return NULL. Without GROUP BY an aggregate query returns one row even on empty input; grouped empty input has no groups. Nonaggregated projected columns must appear in GROUP BY. SUM uses signed 128-bit exact accumulation and decimal output; AVG sorts by exact rational value and displays six decimals, rounded half away from zero. This uses the GCC/Clang __int128 extension on Linux; not PostgreSQL NUMERIC compatibility. MIN/MAX compare supported types with bytewise text ordering. Sorting defaults to NULLS LAST ascending, FIRST descending; stable ties retain input order (not a general SQL guarantee). No DISTINCT, HAVING, expressions, ORDER BY nonprojected columns or JOIN. Compatible ordered index scans can avoid materializing all rows (see below). Aggregation, sorting, and pagination materialize intermediate rows in RAM.

EXPLAIN reports access path plus Aggregate/Sort/Limit operators as applicable. EXPLAIN ANALYZE executes the SELECT on the current snapshot and reports visible base rows visited, visible index entries read, matched rows, rows before limit, returned rows and execution_ns. Timer covers scan through result materialization/pagination, excludes parsing, schema lookup, result formatting and commit; counters do not count physical pages, tombstones examined inside engine, or low-level instructions. No costs, wall-clock SLO claims or production performance claims. Regression tests compare exact aggregate results and visit counts before/after indexing, snapshot/local writes, empty inputs, signed bounds and sorting. WAL v5 unchanged.

## Advanced ordered indexes (schema v3)

```sql
CREATE INDEX users_age_enabled ON users (age, enabled);
EXPLAIN ANALYZE SELECT uid, age, enabled FROM users WHERE age = 32 AND enabled IS NOT NULL ORDER BY enabled, uid LIMIT 10 OFFSET 5;
```

New CREATE INDEX creates a nonunique ordered index over 1..4 distinct non-PK INTEGER/BIGINT/BOOLEAN columns, up to 16 new indexes per table. Schema v3 adds ordered descriptors; v1/v2 remain readable and legacy x: equality index entries remain maintained. Existing WAL v5 unchanged. New y: keys contain index name, then 9 bytes per indexed field (nonnull marker 0 + signed value sign-bit-flipped big endian; NULL marker 1 + zero padding), then 8-byte similarly encoded signed primary key. This gives bytewise ascending numeric order, NULLS LAST, and deterministic PK tie-break. Global index registry unchanged. No migration of old x: keys required; create a new ordered index if needed. Older SQL layers cannot read schema v3. TEXT indexes not implemented.

Planner uses equality/IS NULL constraints on a left prefix and intersects comparison/IS NOT NULL bounds on first varying indexed field; residual filters always applied. No skip scan or index intersection; heuristic prefers longer usable prefix (equality score 2, range 1); PK equality retains priority. New half-open range cursor merges base snapshot versions and private writes/tombstones in both directions, returning bounded pages without materializing the full index. Range index scan reads corresponding base row and verifies exact index key. Same atomic DDL/DML guard and WAL protocol.

For nongrouped SELECT, ORDER BY may use the remaining index columns after equality prefix, optionally followed by PK, in matching all-ASC or all-DESC direction and compatible NULL ordering. In this case sort is omitted, cursor stops after LIMIT+OFFSET matching rows (residual filters may require extra reads); LIMIT 0 reads nothing. Otherwise sort/materialize as before. EXPLAIN shows Index Range Scan, Index Order ASC/DESC; ANALYZE reports visible rows visited and index entries, and limit_pushdown=true when used. With early stop rows_matched/rows_before_limit describe only consumed matches, not total qualifying cardinality. Index entries skipped internally due to MVCC invisibility aren't counted. No cost-based choice, disk B-tree, TEXT indexes, covering index, or claim of speedup. Legacy single-column entries still support equality only. Tests compare results before/after indexing on signed extremes, contradictory ranges, NULL, residual predicates, ordering/limits, snapshots and recovery; separate legacy fixture. Crash decoder independently validates binary ordered index keys.

## Two-table JOIN executor

```sql
SELECT c.id AS customer, COUNT(o.id) AS orders, SUM(o.amount) AS total FROM customers AS c LEFT JOIN orders AS o ON c.id = o.customer GROUP BY c.id ORDER BY customer;
EXPLAIN ANALYZE SELECT c.id, o.amount FROM customers AS c JOIN orders AS o ON c.id = o.customer USING hash;
```

One two-table INNER JOIN (JOIN synonym) or LEFT [OUTER] JOIN, a single column equality ON connecting opposite inputs. AS table aliases, qualified column references, unqualified names only when unambiguous. Same-type keys or INTEGER/BIGINT pairs. NULL never matches NULL; duplicate matches preserved; left unmatched rows null-extended before WHERE, including IS NULL on right PK. Projection, filters, aggregation, grouping and sorting operate on joined rows. Both inputs read the same transaction snapshot including local changes. No right/full/cross join, chained joins, ON expressions or multiple ON predicates. WHERE remains literal comparisons joined by AND. No predicate pushdown, build-side swap or cost-based optimizer.

Default uses Index Nested Loop if the right key has PK, legacy equality index or ordered index beginning with that column; otherwise Hash Join. Experimental nonstandard USING nested|index|hash after ON forces algorithm (index requires a usable right index). Nested loop materializes both inputs and compares all nonnull-left keys with right rows; hash builds on right nonnull keys, probes left; index probes right with existing snapshot-aware access paths. All preserve deterministic left-PK/right-PK traversal before explicit sort. EXPLAIN ANALYZE additionally reports left_rows, right_rows_visited (includes repeat visits on index probes), join_comparisons (nested only), join_probes (hash/index only), joined_rows (before WHERE). No claim that these counters directly measure CPU work or throughput. Output capped at 65,536 joined rows before WHERE, 20 million nested comparisons, and approximate 128 MiB of materialized matching row payload; these are protective limits, not a global memory budget. No disk spill or streaming. Existing WAL v5 unchanged. Tests compare all three methods, nulls/duplicates, left join postfilter, aggregates, type mismatch/ambiguous columns, snapshot/local writes and restart. Dedicated benchmark against PostgreSQL remains the next research milestone.

## Atomic multi-row INSERT and DROP

```sql
CREATE TABLE demo (id BIGINT PRIMARY KEY, n INTEGER NOT NULL, label TEXT);
CREATE INDEX demo_n ON demo (n);
INSERT INTO demo (id, n, label) VALUES (1, 10, 'first'), (2, 20, NULL), (3, 10, 'third');
SELECT id FROM demo WHERE n = 10 ORDER BY id;
DROP INDEX demo_n;
DROP TABLE demo;
```

All tuples are parsed and checked (including NOT NULL, type/size, duplicate PK within the batch or transaction snapshot) before statement changes are installed. One autocommit batch is one durable transaction; explicit transactions retain their existing semantics. Index entries accompany each row. CLI tag INSERT N; wire tag INSERT 0 N. A conflict at commit rejects the whole transaction. The 65,536-key/write-set caps and 65,536-byte SQL statement cap still apply. No INSERT SELECT, COPY, RETURNING, ON CONFLICT or defaults.

DROP INDEX handles legacy equality and ordered index descriptors; DROP TABLE removes its catalog, all its rows and indexes, including the global name entries. They operate inside the current transaction, use row-prefix guards and write conflict validation, and may conservatively abort with concurrent DML. Existing DML guards reject writes planned against a dropped catalog. Pinned snapshots continue to read old catalog/row/index versions until released; names can be reused after commit. No ALTER, IF EXISTS, cascade, dependencies or online drop yet; full index/row scans and staging can be expensive. WAL v5 unchanged. Tests check rollback, conflicts, historical snapshots, name reuse, exact physical key removal, and SIGKILL/reopen at each WAL/checkpoint boundary. These are process-failure tests, not physical power-loss tests.

The loopback-only experimental rdb-server accepts --port 0 (OS assigns port and prints it), --checkpoint-every N (0 disables), --idle-timeout-sec N (default 60, range 1..3600). Timeout bounds stalled individual reads/writes; no total frame or query deadline. Open transactions roll back on disconnect. Auth/TLS and PostgreSQL catalog-compatible drivers remain unsupported.

## PostgreSQL v3 extended query (experimental)

The loopback-only server supports Parse, Bind, Describe (statement and portal), Execute, Close, Flush and Sync. Named/unnamed statements are per connection. Parse caches lexical tokens and infers parameter types from column/literal contexts. Additionally, immutable compiled plans resolve projection/assignment/insert columns and parameter operands for single-table primary-key equality SELECT (without grouping, sort, LIMIT/OFFSET), UPDATE/DELETE with exactly one primary-key equality and INSERT VALUES (including batches). Each Execute compares the exact serialized catalog in its own transaction snapshot before using the plan. A changed/missing descriptor or unsupported shape uses the generic token cache, including SELECT metadata validation. The cached DML path uses the same row encoding, index updates, catalog write guards and commit path. Plans are not refreshed on mismatch so pinned snapshots can still use their original descriptor. The server option `--prepared-plan-cache 0` forces generic execution for ablation (default 1). Parameters are values, never SQL string substitution. SELECT result shape is checked against the prepared metadata before scanning. Supported placeholder positions: INSERT VALUES, UPDATE SET, comparison predicates and non-null LIMIT/OFFSET. Repeated positional parameters and NULL are supported subject to schema constraints. Type inference and conversions are deliberately narrower than PostgreSQL: BIGINT (20), INTEGER (23), BOOLEAN (16), TEXT (25), VARCHAR (1043 as text). Text and binary parameters; text results and binary int4/int8/bool/text results. Binary NUMERIC result (e.g. SUM/AVG), casts, expressions outside the existing SQL grammar and partial portal retrieval (Execute maxRows != 0) are rejected.

Multiple Execute messages in one implicit extended cycle share one transaction and snapshot; **Sync commits/rolls back before ReadyForQuery**. CommandComplete before Sync does not establish durability. Errors discard messages until Sync; failed explicit transactions require rollback (COMMIT when failed rolls back). Disconnect before Sync rolls back. Named statements survive Sync; portals are cleared at transaction end or error. Re-bind a completed portal to execute again (named portals must be closed first). Simple Query invalidates the unnamed statement/portal. Caps: 32 prepared statements and 32 portals per connection, 128-byte names, 16 KiB SQL and 4096 tokens per prepared statement, 256 parameters, 4096 bytes/parameter and 64 KiB frame body. No multi-statement Parse, SQL PREPARE/EXECUTE syntax, empty prepared statements, savepoints, full PostgreSQL transaction grammar, cursor suspension, cancellation, auth/TLS or catalog emulation. Not production-ready.

Tests cover exact protocol framing, typed/text/binary/NULL values, quotes and adversarial text, named statement metadata, schema change, failed Bind, implicit/explicit rollback, two-client commit conflict at Sync, disconnect/reopen, real libpq PQexecParams/PQprepare/PQdescribePrepared/PQexecPrepared. The libpq smoke is skipped if the shared library is absent; the write-path CI installs libpq.

To compare compiled execution with the generic prepared path without changing libpq, TCP, fixture, seed, WAL or checkpoint policy:

```bash
python3 benchmarks/postgresql/wire.py --rdb-server build/kernel/rdb-server --cache-ablation --rows 512 --ops 100 --trials 3 --out results/rdb-plan-ablation
```

The ratio is cache/generic, not RDB/PostgreSQL. Each arm uses a fresh database and verifies SQL results, affected-row tags, final state and restart state. Hosted or shared-runner timings are exploratory, not dedicated hardware measurements.
