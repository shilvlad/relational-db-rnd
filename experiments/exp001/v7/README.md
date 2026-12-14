# EXP-001 v7 — routing and concurrency ablation

Same overlapping monotonic multi-row counters as v6, same fixed-rate trace, ordered stripe locks, no retries or durability. Retain all five v6 controls. Three new independent controls:

- key_cc: direct execution on W+C callers; per-key scores choose OCC or pessimistic locking. Any selected key with score >=4 selects locks, except periodic OCC probe. Only keys whose versions mismatch get +4 on abort; successful OCC decrements participating keys by 1. Scores saturate 0..16.
- queue_lock: pessimistic only, route local operations if producer-owner queue occupancy below half; otherwise inline (cross always inline). Isolates queue routing from OCC adaptation.
- key_adaptive: key_cc selection combined with v6 local queue routing for pessimistic transactions. Same W owners + C producers as queue_lock and v6 adaptive. Inline OCC/lock may underutilize owners.

Comparisons key_cc vs direct_lock/direct_occ, queue_lock vs direct_lock/routed_lock, key_adaptive vs adaptive and queue_lock isolate candidate mechanisms; changing direct vs routed also changes allocation of the same thread budget, not only IPC. Per-key learning cost is part of timing. Fixed 17th offered-ordinal probe, no claim of optimality.

## Independent history validation without global RMW

--witness 1 uses v6 global ticket; --witness 0 removes it entirely from successful transaction path. After timing, build read/write dependency graph from observed monotonic versions. For each key require contiguous versions and unique writer per version. Reads of v follow writer v-1 and precede writer v; consecutive writers ordered. Topologically traverse, propagate earliest feasible serialization time from invocation/dispatch timestamps through dependencies, reject cycles or any time exceeding operation completion. For this bounded counter model this constructs an order consistent with observed values and actual attempt-to-finish intervals (not scheduled arrivals). Compare final row values with reconstructed version counts; aborts/rejections have no ticket or permitted state effects. Positive and negative controls test cycle rejection and real-time violation. Ticket mode retains independent serial replay. Graph validation is outside timed region; trace cap lowered to 500k for memory. Recording observed values and timestamps still costs time. No claim about general SQL serializability or crash safety.

## Run

```bash
python3 experiments/exp001/v7/run.py --workers 2,4 --keys 4096 --width 8 --cross 0,25,100 --hot 0,90 --writes 50 --rates 100000,500000 --duration-ms 50 --trials 2 --out results/v7
```

Use --modes to select subsets, --witness 0,1 for matched instrumentation comparison, --shift for mid-trace hot probability change, --pin on dedicated hardware. Screen same as v6: every repeat >=99% of offered successfully committed within arrival window and accepted p99 <=1ms. Report aborts and queue rejections separately. 50–100ms hosted CI exploratory, not steady-state capacity. Trace cap limits rate*duration; future streaming trace/oracle needed for sustained runs. No kernel changes. Dedicated topology-aware validation, durable MVCC and cross-shard transaction work remain.
