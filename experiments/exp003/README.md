# EXP-003 — concurrent commit publication and conflict admission

Question: can parallel installation of disjoint write sets and conflict-aware admission improve useful throughput and tails without weakening snapshot isolation? All variants use the EXP-002 fixed K=32 hybrid storage representation and the same two-key transfer workload.

| Policy | Commit publication | Admission |
|---|---|---|
| serialized | global mutex held across validation and installation | optimistic |
| optimistic | shard latches, short global ticket reservation and completion, contiguous visibility frontier | optimistic |
| queued | same frontier | FIFO ticket gate per known pair, before snapshot registration |
| adaptive | same frontier | pair-local conflict score, queue when score >=4, probe every 16th attempt |

Adaptive score is capped at 16, increased by 4 on optimistic abort, decremented by 1 on optimistic success. Queued transactions do not update score; probes can conflict with queued operations. This is a fixed heuristic, not a proven optimal controller. Queue knows the complete pair before the transaction begins; general dynamically discovered/overlapping write sets are not implemented. Gates use atomic wait/notify, not a dedicated executor. All modes validate first-committer-wins after acquiring ordered shard latches. Queued mode should have zero conflicts for this disjoint-pair workload. No retries; aborted attempts are counted.

## Frontier correctness
Reserve commit timestamp under publication mutex *after* obtaining write latches and validating. Install both versions while holding latches, mark ticket complete under publication mutex, advance published timestamp only across consecutive completed tickets. Release all shard latches before waiting for own ticket to become visible. New snapshots use only published prefix. Versions installed beyond prefix are invisible at older snapshots; first-committer-wins checks latest installed version, including reserved but not yet published commits, which may cause conservative aborts. GC samples oldest registered snapshot or published prefix, releases publication lock before acquiring shard latches. Different modes never mix lock ordering inside a single engine. Allocation failure is fail-stop. Frontier still has a global mutex, condition variable and head-of-line blocking; not lock-free or shard-per-core. Deterministic test deliberately pauses ticket 1 while ticket 2 installs, verifies ticket 2 is invisible and cannot return success until prefix advances. Also retain SI conflict, exact concurrent timestamp oracle, pinned snapshots, reclamation and per-key committed transfer accounting.

## Run
```sh
python3 experiments/exp003/run.py --keys 1024 --shards 1,8 --writers 1,2,4,8 --readers 2 --ops 20000 --holds 128 --hot 0,50,100 --trials 3 --out results/exp003-pilot
```

Record commits/s, pair reads/s, abort fraction, p99 commit/abort/read, queued attempts, probes, maximum outstanding tickets, out-of-order completions, logical bytes, RSS, GC scan latency. Timings are end-to-end fixed attempts and reads, no warmup or equal offered-load control. Commit latency includes admission waiting and snapshot lifetime; read latency excludes begin; GC p99 includes latch wait. Same seeded key/direction sequences but scheduling and committed histories differ. Compare within each profile, not between different workload mixes. CI pilot is exploratory, unpinned; no performance decision without dedicated host, sustained load, overlapping write sets and general SI validation. No serializability, WAL, crash recovery or durable TPS. Next evaluate global metadata contention and owner execution separately.
