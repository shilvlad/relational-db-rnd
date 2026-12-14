"""Deterministic per-client traces; no private production traffic required."""
import random


def trace(pairs, clients, ops, seed, workload, writes, phase=0):
    if not (16 <= pairs <= 16000 and 1 <= clients <= 64 and 16 <= ops <= 100000
            and 0 <= writes <= 100 and phase in (0, 1)):
        raise ValueError("trace bounds")
    if workload not in ("uniform", "cluster", "moving", "singleton"):
        raise ValueError("workload")
    for c in range(clients):
        rng = random.Random(seed + c)
        for ordinal in range(ops):
            hot = rng.randrange(100) < 90
            if hot and workload == "singleton":
                pair = 0
            elif hot and workload in ("cluster", "moving"):
                width = max(1, pairs // 8)
                base = pairs - width if workload == "moving" and phase else 0
                pair = base + rng.randrange(width)
            else:
                pair = rng.randrange(pairs)
            yield c, ordinal, pair, int(rng.randrange(100) < writes)


def interval(pair, pairs, span, limit, ordinal):
    end = min(pairs, pair + span)
    take = min(limit, end - pair)
    return (end - take, end) if ordinal % 2 else (pair, pair + take)
