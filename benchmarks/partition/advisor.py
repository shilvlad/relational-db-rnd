"""Offline contiguous partition advisor. No live routing or automatic migration."""
from bisect import bisect_right, bisect_left
from workload import interval


def balanced(n, shards):
    if not 1 <= shards <= n:
        raise ValueError("shard count")
    return [i*n//shards for i in range(1, shards)]


def weights(rows, pairs, span, limit):
    # Model units: point pair read=1, pair update=4 extra, returned pair=1.
    # Difference array adds output-range work in O(trace + pairs).
    w = [0]*pairs
    diff = [0]*(pairs+1)
    for _, ordinal, pair, write in rows:
        w[pair] += 1 + 4*write
        if not write:
            lo, hi = interval(pair, pairs, span, limit, ordinal)
            diff[lo] += 1
            diff[hi] -= 1
    running = 0
    for i in range(pairs):
        running += diff[i]
        w[i] += running
    return w


def minimax(w, shards):
    """Exact min maximum modeled load over nonempty contiguous partitions."""
    if not 1 <= shards <= len(w) or any(x < 0 for x in w):
        raise ValueError("weights/shards")
    def needed(cap):
        used, load = 1, 0
        for x in w:
            if load+x > cap:
                used, load = used+1, 0
            load += x
        return used
    lo, hi = max(max(w), (sum(w)+shards-1)//shards), sum(w)
    while lo < hi:
        mid = (lo+hi)//2
        if needed(mid) <= shards:
            hi = mid
        else:
            lo = mid+1
    # Reconstruct from the right, forcing enough nonempty left segments.
    cuts, load, remaining = [], 0, shards
    for i in range(len(w)-1, -1, -1):
        if remaining > 1 and (load+w[i] > lo or i+1 < remaining):
            cuts.append(i+1)
            remaining -= 1
            load = 0
        load += w[i]
    result = sorted(cuts)
    if len(result) != shards-1 or max(loads(w, result)) != lo:
        raise RuntimeError("partition reconstruction")
    return result


def loads(w, cuts):
    if sorted(set(cuts)) != list(cuts) or any(not 0 < c < len(w) for c in cuts):
        raise ValueError("invalid cuts")
    edges = [0, *cuts, len(w)]
    return [sum(w[a:b]) for a,b in zip(edges, edges[1:])]


def score(w, cuts):
    v = loads(w, cuts)
    return {"loads": v, "max_load": max(v), "mean_load": sum(v)/len(v),
            "imbalance": max(v)*len(v)/sum(v) if sum(v) else 1.0,
            "singleton_floor": max(w), "largest_partition_pairs": max(b-a for a,b in zip([0,*cuts],[*cuts,len(w)]))}


def moved_pairs(n, old, new):
    return sum(bisect_right(old,i) != bisect_right(new,i) for i in range(n))


def recommend(w, old, min_gain=0.10, max_move=0.35):
    candidate = minimax(w, len(old)+1)
    before, after = max(loads(w, old)), max(loads(w, candidate))
    gain = (before-after)/before if before else 0
    movement = moved_pairs(len(w), old, candidate)/len(w)
    accept = gain >= min_gain and movement <= max_move
    return (candidate if accept else list(old)), {"candidate":candidate,
        "predicted_gain":gain,"moved_fraction":movement,"accepted":accept,
        "reason":"eligible" if accept else "low_gain" if gain < min_gain else "movement_budget"}


def fanout(rows, cuts, pairs, span):
    # Full logical scan bounds, not actual pages touched after LIMIT pruning.
    counts = [bisect_left(cuts,min(pairs,pair+span))-bisect_right(cuts,pair)+1
              for _,_,pair,write in rows if not write]
    return sum(counts)/len(counts) if counts else None


def cli_flags(cuts):
    return [item for cut in cuts for item in ("--split-key-hex",f"k:{100000+2*cut}".encode().hex())]
