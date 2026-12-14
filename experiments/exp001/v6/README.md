# EXP-001 v6 — overlapping transactions and adaptive routing

MVP-03 screening / bridge to MVP-05. Replace disjoint fixed groups from v5 with random overlapping sets of 2/4/8 distinct row keys. Each read-only transaction reads all selected rows; write transaction increments all selected rows by 1. Monotonic counter is both payload and version (no wrap at bounded trace sizes). Cross operations guarantee at least two shards; local operations use one shard. Hot probability forces first key 0. Shift mode changes hot probability from h to 100-h halfway through the offered trace (not exact wall-clock if backlog). Read and write set coincide for write transactions; no arbitrary SQL semantics, MVCC, SI, WAL or durability. Strictly serializable successful transactions in this model; conflict is a terminal aborted attempt, no retry. In-memory ordered stripe locks, not distributed commit.

## Policies

- direct_lock: W+C caller threads acquire all sorted unique stripe locks, read and optionally increment.
- direct_occ: same caller threads, individually read rows under stripes, release, acquire full sorted stripe set, validate all versions, abort on mismatch, otherwise commit. Read-only transactions validate too.
- routed_lock / routed_occ: W owner threads + C producers, SPSC queue per producer/owner pair, route via first key; same concurrency rules as direct policies, reject on full.
- adaptive: W owners + C producers. Per-first-key-shard score 0..16, initial 0, OCC abort +4, successful OCC -1 (relaxed atomic saturating CAS). Score <4 or every 17th offered ordinal uses direct OCC. Otherwise local operations route to owner with pessimistic locks if their SPSC occupancy < half capacity; cross operations and queue-pressure fallback execute directly with locks. No rejected ingress in adaptive. No retries. Probe success decays score; locked outcomes do not update it. This is deliberately simple, not an optimal policy. Producer threads do the direct work, so it may underuse owner CPUs. Score aggregates different keys and cross-shard contention by first shard. No distinct routing-only vs learning-only ablation yet.

Every successful operation obtains a global serial witness ticket while all its stripes are held, before mutation; this adds common atomic contention to the measured path. Replay tickets after execution, verify every observed read against independent counters, real-time precedence, exact per-key final state and no effects from aborted/rejected operations. All modes use the same deterministic offered key/write/deadline trace digest and total thread count. Per-shard first touch and optional pinning as v5. No architecture decision on these instrumented measurements. Ticket-free performance mode requires separate validation and is not included.

## Measurements

Fixed-rate deadlines, overdue inline operations drained; bounded routed queues can reject. Record committed, conflict-aborted and ingress-rejected separately, successful in-window TPS, completion TPS including drain, accepted p99 (including conflicts), successful/aborted and local/cross successful latency, CPU ns/commit, first/second-half route and abort counts, path shares. Screen >=99% of offered committed within arrival window AND accepted p99 <=1ms in every repeat; conflicts count as unsuccessful. Short hosted CI only. No comparing p99 without considering aborts, rejected operations and offered load. No sustained throughput claims.

```bash
python3 experiments/exp001/v6/run.py --workers 1,2,4 --keys 4096 --width 2,8 --cross 0,25,100 --hot 0,90 --writes 50 --rates 100000,500000 --duration-ms 50 --trials 2 --out results/v6-pilot
python3 experiments/exp001/v6/run.py --workers 2,4 --keys 4096 --width 8 --cross 0,25 --hot 0,100 --writes 100 --rates 500000 --duration-ms 100 --trials 2 --shift --out results/v6-shift
```

For dedicated Linux, vary CPU masks with --pin, workers up to 16 for 32 total threads, keys and rate; trace cap 2 million operations due to per-operation oracle memory. Use repeated subsets and sufficient RAM. Raw/summary/environment artifacts; no physical-core reservation by runner. Next isolate routing vs conflict control and test arbitrary read/write sets, durable MVCC and cross-shard commit (MVP-05/06). No changes to SQL kernel or WAL.
