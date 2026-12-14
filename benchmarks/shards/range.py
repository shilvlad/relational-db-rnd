#!/usr/bin/env python3
"""Compare bounded and heap range merging under identical durable workloads."""
import argparse,csv,itertools,json,os,pathlib,platform,random,statistics,subprocess,tempfile
P=pathlib.Path
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--binary",required=True,type=P);p.add_argument("--out",required=True,type=P);p.add_argument("--data-dir",type=P)
    p.add_argument("--shards",type=ints,default=[4,8]);p.add_argument("--clients",type=ints,default=[1,8]);p.add_argument("--pairs",type=int,default=4096);p.add_argument("--span",type=int,default=512)
    p.add_argument("--writes",type=ints,default=[0,20]);p.add_argument("--limits",type=ints,default=[2,16,128]);p.add_argument("--ops",type=int,default=256);p.add_argument("--trials",type=int,default=3)
    a=p.parse_args()
    if not (16<=a.pairs<=16000 and 16<=a.ops<=100000 and 1<=a.trials<=30 and all(2<=s<=64 for s in a.shards) and all(1<=c<=64 for c in a.clients) and all(0<=w<=100 for w in a.writes) and all(2<=l<=2048 and l%2==0 and l//2<=a.span<=a.pairs for l in a.limits)):p.error("invalid dimensions")
    if any(not v or len(v)!=len(set(v)) for v in [a.shards,a.clients,a.writes,a.limits]):p.error("empty or duplicate dimensions")
    if a.out.exists() and any(a.out.iterdir()):p.error("output not empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()}
    env.update(commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),lscpu=subprocess.check_output(["lscpu"],text=True),scope="native API, closed-loop, alternating ASC/DESC, all reads are ranges plus pair point reads, same WAL/GC/checkpoint")
    for f in ("/sys/fs/cgroup/cpu.max","/sys/fs/cgroup/memory.max"):
        try:env[f]=P(f).read_text().strip()
        except OSError:env[f]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    fields=["mode","shards","clients","writes","limit","trial","committed","aborted","write_commits","elapsed_ns","p99_ns","wal_bytes","wal_syncs","trace_digest","tps"]
    rows=[];digests={}
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader()
        for trial in range(a.trials):
            cases=list(itertools.product(a.shards,a.clients,a.writes,a.limits))
            random.Random(20261214+trial).shuffle(cases)
            for s,c,w,l in cases:
                modes=["bounded","heap"];random.Random(20261214+trial+s+c+w+l).shuffle(modes)
                for mode in modes:
                    with tempfile.TemporaryDirectory(prefix="range-bench-",dir=a.data_dir) as d:
                        cmd=[str(a.binary.resolve()),d,*map(str,[s,c,a.pairs,a.ops,w,100,20261214+trial]),mode,str(l),str(a.span)]
                        out=subprocess.check_output(cmd,text=True,timeout=120)
                    committed,aborted,writes,elapsed,p99,wal,syncs,digest=map(int,out.strip().split(","))
                    if committed+aborted!=c*a.ops or not elapsed or writes>committed:raise RuntimeError("accounting")
                    if digests.setdefault((trial,c,w),digest)!=digest:raise RuntimeError("trace mismatch")
                    row=dict(zip(fields,[mode,s,c,w,l,trial,committed,aborted,writes,elapsed,p99,wal,syncs,digest,committed*1e9/elapsed]))
                    writer.writerow(row);f.flush();rows.append(row)
    with (a.out/"summary.csv").open("w",newline="") as f:
        cols=["shards","clients","writes","limit","bounded_tps","heap_tps","tps_ratio","bounded_p99_ns","heap_p99_ns","p99_ratio","bounded_abort_pct","heap_abort_pct"]
        writer=csv.writer(f);writer.writerow(cols)
        for s,c,w,l in itertools.product(a.shards,a.clients,a.writes,a.limits):
            def med(mode,metric):
                return statistics.median(x[metric] for x in rows if [x[k] for k in fields[:5]]==[mode,s,c,w,l])
            b,h=med("bounded","tps"),med("heap","tps")
            bp,hp=med("bounded","p99_ns"),med("heap","p99_ns")
            ba,ha=[100*med(m,"aborted")/(c*a.ops) for m in ("bounded","heap")]
            writer.writerow([s,c,w,l,b,h,h/b,bp,hp,hp/bp,ba,ha])
            print(f"CASE shards={s} clients={c} writes={w} limit={l} bounded_tps={b:.0f} heap_tps={h:.0f} ratio={h/b:.3f} p99_us={bp/1000:.2f}/{hp/1000:.2f} abort={ba:.2f}/{ha:.2f}",flush=True)
    print(f"PASS {len(rows)} runs {sum(x['committed'] for x in rows)} successful, {sum(x['aborted'] for x in rows)} aborted; exact range and restart oracle",flush=True)
if __name__=="__main__":main()
