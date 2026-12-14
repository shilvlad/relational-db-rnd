# EXP-001 v5 — multi-row local and cross-shard execution

MVP-03 screening, not production transaction engine. Extend v4 single-key counters to fixed disjoint groups of 2/4/8 cache-line aligned rows. Even group IDs are local to one shard; odd groups distribute rows round-robin over owners. Each transaction reads all versions and checks equality; writes increment all versions atomically. Cross fraction selects odd groups, hot fraction selects group 0 or 1. Independent final per-row oracle from accepted writes and exact per-group version history/real-time ordering. Same global trace hash across modes. Fixed groups do not exercise overlapping arbitrary write sets or dynamic routing; no SI/MVCC, WAL, rollback, durability or SQL. No transactional conflict aborts, only ingress rejection.

- direct: W+C caller threads execute directly, acquire sorted unique stripe locks for all rows.
- routed: W owner threads plus C generators; all operations route to first row's shard via bounded SPSC channels, same locks as direct. Cross operations touch other shards while locks are held; this is not a distributed actor commit protocol.
- owner: same routed architecture but no row locks, only allowed at cross=0. Exclusive ownership is the correctness condition.
- hybrid: local transactions route to owner, cross transactions execute directly on generating thread. Both paths use identical sorted locks to coordinate safely. No adaptive heuristic, no lock-free local path when cross is allowed.

Same W+C thread budget and optional fixed CPU mask pinning; each shard allocated separately and initialized on its owner thread before barrier. Direct uses first W caller threads for first touch. Without pinning, placement uncontrolled. Direct and inline hybrid cross preserve overdue trace requests; queued paths reject at capacity 64. One operation per publication; no batching. Scheduled latency includes backlog, report accepted p99 alongside rejection fraction and in-window delivery, local/cross p99 separately. Absent-class p99 empty in summary. Screen >=99% of offered completed in arrival window and accepted p99 <=1ms in every repeat. Not measured saturation or proof of a winning architecture. CPU ns/completed covers barrier through drain including idle polling. Raw/summary/environment artifacts.

```bash
python3 experiments/exp001/v5/run.py --workers 1,2,4 --groups 4096 --width 2,8 --cross 0,25,100 --hot 0,50 --writes 20 --rates 100000,500000 --duration-ms 50 --trials 2 --out results/v5-pilot
# On dedicated host; choose topology-aware CPU mask, not literal IDs blindly.
taskset -c 0-31 python3 experiments/exp001/v5/run.py --workers 1,2,4,8,16 --groups 4096,65536 --width 2,4,8 --cross 0,25,100 --hot 0,50 --writes 20,100 --rates 100000,500000,1000000 --duration-ms 1000 --trials 5 --pin --out results/v5-host
```

Large matrix: run subsets first; total thread count is twice workers; trace cap 5 million. Dedicated physical core/NUMA results required before choosing a model. Next: arbitrary overlapping write sets and conflict-aware transactions, including durable cross-shard atomicity (MVP-05/06). No changes to SQL kernel or WAL.
