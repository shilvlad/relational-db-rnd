# EXP-002 v4 — concurrent snapshot isolation baseline

Compare full-row version chains and fixed K=32 hybrid with current row + undo + sparse after-image checkpoints. Both implementations have the same sharded shared_mutex latches, a global publication mutex, active-snapshot registry and first-committer-wins validation. The representation is a 32-column uint64 row with only the balance field mutable; undo records therefore have an implicit field (16 bytes), unlike v1-v3 (24 bytes). No comparison of absolute timing or logical-byte ratios across versions.

## Correctness
- Snapshot registration and commit timestamp publication share a mutex. Snapshots are RAII noncopyable tokens. Reads acquire a shared shard latch and copy data out; no raw version pointers escape.
- Two-key commit obtains publication lock then shard latches in increasing order; both keys validated against snapshot before any mutation. Publish timestamp after both writes. A conflicting transaction aborts entirely.
- GC samples the oldest registered snapshot under publication, releases it, then reclaims under each shard's exclusive latch. New snapshots cannot predate that horizon. No shard latch -> publication lock ordering. Allocation failure is fail-stop, no persistent recovery.
- Single-writer concurrent exact timestamp oracle, pinned initial snapshot, first-committer-wins conflict, disjoint write sets, final GC. Benchmark checks each pair's conserved balance at every read snapshot, immutable payloads, and final per-key deltas of committed writes.
- Snapshot isolation for modeled two-key write sets, NOT serializability (write skew possible for disjoint write sets), NOT full SQL transactional semantics. No WAL, MVCC visibility across processes, deletes, indexes or crash safety. Global publication serializes writers; this is not yet a shard-per-core engine.

## Run
```sh
python3 experiments/exp002/v4/run.py --keys 1024 --shards 1,8 --writers 1,2,4 --readers 2 --ops 20000 --holds 1,128 --hot 0,50 --trials 3 --out results/exp002-v4
```
Fixed attempts per writer, pair reads per reader, one reader snapshot held for hold reads. 50% hot targets pair 0. No automatic retries. Background collector sleeps gc_us after each full scan. Both models receive same per-thread random key/direction sequences but commit ordering and abort counts vary by scheduling; cannot require identical committed histories. Record successful commits/s, pair reads/s and abort fraction separately; combined useful_sec counts two kinds of completed work, not SQL TPS. Commit/read p99 sampled every 16 operations; commit timing includes begin/read/commit/snapshot destruction, pair read timing excludes snapshot registration and includes payload check. GC p99 includes latch waiting and sweep, does not directly measure user-visible pauses. Peak logical bytes count only current and version records, not latches/deque overhead. RSS process high-water includes all allocations. Final logical history must reclaim to current rows. CI timing is exploratory, unpinned, no warmup; dedicated hardware and identical CPU budgets needed.

Next: shorten publication critical section using a timestamp frontier, more general multi-key SI and conflict tests, compare worker-owned execution with shared latches on equivalent transactional semantics; no architecture decision until measurements. EXP-003 will compare OCC/queue policies with identical isolation.
