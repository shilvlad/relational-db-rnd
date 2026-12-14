#!/usr/bin/env python3
"""Single-factor and combined durable kernel comparison. Each case uses a fresh database."""
import argparse,csv,itertools,json,os,pathlib,platform,random,statistics,subprocess,tempfile
P=pathlib.Path
PROFILES=[("bounded","base"),("heap","base"),("paged","base"),("heap","partition"),("heap","dirty"),("heap","budget"),("heap","publish"),("heap","snapshots"),("heap","writer"),("heap","ack"),("paged","all"),("paged","all-partition")]
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--binary",type=P,required=True);p.add_argument("--out",type=P,required=True);p.add_argument("--data-dir",type=P)
    p.add_argument("--shards",type=int,default=8);p.add_argument("--clients",type=ints,default=[1,8]);p.add_argument("--pairs",type=int,default=4096);p.add_argument("--span",type=int,default=512);p.add_argument("--limits",type=ints,default=[16,128]);p.add_argument("--writes",type=ints,default=[0,20]);p.add_argument("--ops",type=int,default=128);p.add_argument("--trials",type=int,default=2)
    a=p.parse_args()
    if not (2<=a.shards<=64 and 16<=a.pairs<=16000 and a.shards<=a.pairs and 16<=a.ops<=100000 and 1<=a.trials<=30 and a.clients and all(1<=c<=64 for c in a.clients) and a.writes and all(0<=w<=100 for w in a.writes) and a.limits and all(2<=l<=2048 and l%2==0 and l//2<=a.span<=a.pairs for l in a.limits)):p.error("dimensions")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()}
    env.update(commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),lscpu=subprocess.check_output(["lscpu"],text=True),profiles=PROFILES,scope="native closed-loop durable transactions; pair reads plus range; GC diagnostics sampled asynchronously, not exact interval boundaries")
    for f in ("/sys/fs/cgroup/cpu.max","/sys/fs/cgroup/memory.max"):
        try:env[f]=P(f).read_text().strip()
        except OSError:env[f]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    dims=["merge","profile","clients","writes","limit","trial"]
    metrics=["committed","aborted","write_commits","elapsed_ns","p99_ns","wal_bytes","wal_syncs","trace_digest","gc_visits","gc_ns","gc_pending","read_p99_ns","write_p99_ns"]
    rows=[];digests={}
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=dims+metrics+["tps"]);writer.writeheader()
        for trial in range(a.trials):
            cases=list(itertools.product(PROFILES,a.clients,a.writes,a.limits))
            random.Random(20261214+trial).shuffle(cases)
            for (merge,profile),c,w,l in cases:
                with tempfile.TemporaryDirectory(prefix="kernel-matrix-",dir=a.data_dir) as d:
                    cmd=[str(a.binary.resolve()),d,*map(str,[a.shards,c,a.pairs,a.ops,w,100,20261214+trial]),merge,str(l),str(a.span),profile]
                    vals=list(map(int,subprocess.check_output(cmd,text=True,timeout=120).strip().split(",")))
                r=dict(zip(metrics,vals))
                if len(vals)!=len(metrics) or r["committed"]+r["aborted"]!=c*a.ops or r["write_commits"]>r["committed"] or not r["elapsed_ns"]:raise RuntimeError("accounting")
                if digests.setdefault((trial,c,w),r["trace_digest"])!=r["trace_digest"]:raise RuntimeError("trace mismatch")
                r.update(dict(zip(dims,[merge,profile,c,w,l,trial])));r["tps"]=r["committed"]*1e9/r["elapsed_ns"]
                writer.writerow(r);f.flush();rows.append(r)
    with (a.out/"summary.csv").open("w",newline="") as f:
        cols=dims[:-1]+["tps","tps_vs_heap","p99_us","read_p99_us","write_p99_us","abort_pct","gc_visits","gc_ms","gc_pending"]
        writer=csv.writer(f);writer.writerow(cols)
        for (merge,profile),c,w,l in itertools.product(PROFILES,a.clients,a.writes,a.limits):
            def group(m,p):return [r for r in rows if [r[k] for k in dims[:-1]]==[m,p,c,w,l]]
            g=group(merge,profile);base=group("heap","base")
            med=lambda k:statistics.median(r[k] for r in g)
            tps=med("tps");ratio=tps/statistics.median(r["tps"] for r in base)
            result=[merge,profile,c,w,l,tps,ratio,med("p99_ns")/1000,med("read_p99_ns")/1000,med("write_p99_ns")/1000,100*med("aborted")/(c*a.ops),med("gc_visits"),med("gc_ns")/1e6,med("gc_pending")]
            writer.writerow(result)
            print(f"CASE {merge}/{profile} clients={c} writes={w} limit={l} tps={tps:.0f} ratio={ratio:.3f} p99_us={result[7]:.2f} read_p99_us={result[8]:.2f} write_p99_us={result[9]:.2f} abort={result[10]:.3f} gc_visits={result[11]:.0f} gc_ms={result[12]:.3f} pending={result[13]:.0f}",flush=True)
    print(f"PASS {len(rows)} runs {sum(r['committed'] for r in rows)} successful {sum(r['aborted'] for r in rows)} aborted; snapshot, ordered range and reopen oracle",flush=True)
if __name__=="__main__":main()
