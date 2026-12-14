# MVP-03 — opt-in sharded durable kernel

First integration candidate, not shard-per-core execution. Options.shards=1 (default) retains the single ordered map and global state latch; 2..64 hash-partition keys into independent ordered maps with local shared/exclusive mutexes. Direct point reads hold only the target shard latch. Writer remains unique: validate writes and catalog guards against snapshot and accepted batch; write/fsync WAL v5; install all versions; publish one LSN under the state latch; ACK. Existing snapshots cannot observe unpublished versions. Snapshot registration and publication stay global. GC samples oldest active snapshot before sweeping shards; new snapshots cannot predate that horizon. Single writer alone mutates maps, including checkpoint and validation; readers hold shared shard locks. No per-core pinning, actor ownership or distributed commit.

Prefix scans visit every shard at the transaction snapshot, then overlay private writes. Ordered ranges use bounded ordered merge, retaining at most limit rows overall, but may read up to limit visible non-overridden rows per shard. This costs more than one-map early termination; hash partitioning is not necessarily good for range-heavy workloads. Existing on-disk format unchanged; shard count can change at restart. Checkpoint and recovery rebuild maps from the same sorted key/value stream. DDL guards scan all shards. Full SQL regression, pinned snapshots, ordered range overlay, cross-shard guards, concurrent committed deltas and 1↔8 reopen tests; deterministic crash suite for both layouts. No change to SI or durability.

```bash
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
ctest --test-dir build/kernel --output-on-failure
python3 benchmarks/shards/run.py --binary build/kernel/rdb-shard-bench --shards 1,4,8 --clients 1,4,8 --pairs 512,4096 --writes 0,20 --ranges 0,100 --ops 128 --trials 2 --out results/shards
```

Native API, closed-loop, identical trace and durability; per transaction reads paired counters (invariant), optional ordered range checks, or updates pair; count only acknowledged writes; verify exact final state and reopen with different shard count. Group commit 16/no artificial delay, checkpoint 256. Setup and verification excluded from timer; operation p99 includes begin/end and conflicts; wall TPS includes thread join, not setup/reopen. The read-only range flag selects the fraction by ordinal modulo 100, not an independent random trace. All data in memory, no SQL/protocol overhead in this comparison. Same process CPU affinity, no exclusive cores or explicit thread pinning. Hosted CI pilot is not architecture acceptance. Next: improve range merge, isolate global snapshot/GC/WAL contention, compare queue scheduling separately, then dedicated host and SQL benchmark with identical options.

## K-way merge experiment

Options.range_merge selects bounded (default, previous algorithm) or heap; CLI --range-merge bounded|heap. One shard retains the existing direct range implementation. For multiple shards, heap holds shared latches in ascending shard order for the statement, constructs one visible non-overridden cursor per shard, and merges using a priority queue and a separate ordered private-write cursor. Tombstones and private overrides are skipped; values (including empty blobs) copied only for emitted rows. Reverse ordering uses reverse iterators. At most O(shards) cursor/heap metadata plus output; O(log shards) heap work per emitted stored row, plus initial seeks and invisible/overridden entries. Compared with bounded algorithm's up to limit candidates per shard, heap stops globally at LIMIT. Locks remain held until the statement completes; long scans may delay the single writer and global publication. No state latch acquired while holding shard latches. This is a deliberate control, not a production default; short lock/page cursor variants and range partitioning are follow-up candidates. WAL, SI, shard hashing unchanged.

Full SQL suite in three configurations: one shard, eight bounded, eight heap. Additional independent ordered-map oracle: 320 ranges x 2 directions x 6 limits x 2 historical/private snapshots = 7680 comparisons per configuration; empty values, binary keys, tombstones, insert/update/delete overlays, invalid bounds, pinned snapshots, concurrent writes/GC and repeatable ordered ranges. Existing crash suite repeated in heap mode.

```bash
./build/kernel/rdb-cli /tmp/rdb-demo --shards 8 --range-merge heap
python3 benchmarks/shards/range.py --binary build/kernel/rdb-shard-bench --shards 4,8 --clients 1,8 --pairs 4096 --span 512 --writes 0,20 --limits 2,16,128 --ops 256 --trials 3 --out results/range-merge
```

All read transactions perform the existing pair point reads plus wide interval range, alternating direction. Up to 1024 candidate rows, LIMIT 2/16/128, same write/point trace and durability. 144 matched runs, verify exact range key order, pair equality and final/reopened state. Report median successful wall TPS and all-operation p99 across 3 short trials. Native API only; no physical-core reservation or production SLO claim. Prior shard comparison invocation remains compatible.


## Ten kernel iterations — controlled ablation

The candidate options are independent and opt-in. Defaults remain one shard, bounded merge, full GC and original synchronization. Existing WAL v5 format and SI semantics are unchanged.

1. Paged K-way merge: buffer at most range_page visible rows per shard, release its shared latch after refill; resume strictly after/before the last copied key. Snapshot registration pins history. No iterator escapes the latch. The number of invisible/overridden rows examined per refill is not bounded.
2. Bytewise range partitioning: supply shards-1 strictly increasing nonempty split keys (max 128 bytes), hex encoded on CLI. Equal keys belong to the higher partition. Routing is runtime-only; restart can change layout. Manual boundaries can create skew, and SQL internal keys are not a table-aware partition scheme.
3. Partition pruning: half-open range/prefix scans and prefix guards visit only intersecting partitions. Prefix successor is unsigned bytewise (including trailing FF and unbounded cases).
4. Dirty GC: queue a key once when it has historical versions or a tombstone. Retain the oldest version needed by the registered horizon and every later version; requeue pinned survivors.
5. Bounded GC: rotate at most gc_budget queued keys per shard per write batch. Zero means unlimited. Budget counts keys, not versions/time. GC runs after batches, so idle periods or a held old snapshot can leave backlog. No hard memory bound. .diagnostics exposes cumulative visits, removed versions, sweep ns, and pending keys at last sweep.
6. Short publication: for multiple shards install all future-LSN versions under their local latches outside state; publish once under state after the durable WAL sync. Snapshot acquisition cannot see a partly published batch. Single shard retains the original latch.
7. Separate snapshot registry: register under shared state then registry, release under registry alone; GC samples horizon under state then registry. State-to-registry order never reversed.
8. Short writer: validation and checkpoint capture run without the global state latch; safe only while the single coordinator remains the sole storage mutator. These phases do not overlap installation or GC. Not suitable unchanged for multi-writer architecture.
9. Targeted ACK: per-request CV notifies under queue mutex before a submitting thread can destroy its request. ACK still follows fsync and publication.
10. Integration and ablation: seven CTest configurations, binary boundary/prefix and old-snapshot GC oracle, existing crash suite repeated with optimized hash and range layouts, randomized 12-profile native comparison. No automatic promotion of a faster candidate.

```bash
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
ctest --test-dir build/kernel --output-on-failure
python3 benchmarks/shards/ablation.py --binary build/kernel/rdb-shard-bench --out results/kernel-ablation
# Example experimental hash layout (existing DB directory):
./build/kernel/rdb-cli /tmp/rdb-demo --shards 8 --range-merge paged --range-page 16 --gc dirty --gc-budget 8 --short-publish 1 --split-snapshots 1 --short-writer 1 --targeted-ack 1
# Manual 2-way partition at binary key r:
./build/kernel/rdb-cli /tmp/rdb-demo --shards 2 --split-key-hex 723a
```

Ablation: bounded/base, heap/base, paged/base; heap plus partition, dirty, budget, publish, snapshots, writer or ack; paged plus all with hash or manual uniform benchmark partitioning. Eight shards, 8192 rows, 1/8 clients, 0/20% writes, LIMIT 16/128, span up to 1024 rows, two randomized trials = 192 runs. Identical native workload trace per matched case, independent snapshot and restart checks. Report successful TPS, all/read/write p99 (zero if class absent), aborts, WAL and GC diagnostics. GC stats sampled across asynchronous post-ACK sweeps and may include setup tail or omit final sweep; compare as approximate counters, not precise time attribution. Short hosted-runner measurements are screening only. No CPU ownership/pinning, background checkpoint or cross-shard durable coordinator redesign in this batch.
