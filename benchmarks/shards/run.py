#!/usr/bin/env python3
"""Compare durable native baseline and hash-sharded storage."""
import argparse,csv,itertools,json,os,pathlib,platform,random,statistics,subprocess,tempfile
P=pathlib.Path
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--binary",required=True,type=P);p.add_argument("--out",required=True,type=P)
    p.add_argument("--data-dir",type=P);p.add_argument("--shards",type=ints,default=[1,4,8]);p.add_argument("--clients",type=ints,default=[1,4,8]);p.add_argument("--pairs",type=ints,default=[512,4096]);p.add_argument("--writes",type=ints,default=[0,20]);p.add_argument("--ranges",type=ints,default=[0,100]);p.add_argument("--ops",type=int,default=128);p.add_argument("--trials",type=int,default=2)
    a=p.parse_args()
    if a.trials<1 or a.ops<16 or any(not v or len(set(v))!=len(v) for v in [a.shards,a.clients,a.pairs,a.writes,a.ranges]):p.error("invalid matrix")
    if a.out.exists() and any(a.out.iterdir()):p.error("output not empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()}
    env.update(commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),lscpu=subprocess.check_output(["lscpu"],text=True))
    for f in ("/sys/fs/cgroup/cpu.max","/sys/fs/cgroup/memory.max"):
        try:env[f]=P(f).read_text().strip()
        except OSError:env[f]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    fields=["shards","clients","pairs","write_pct","range_pct","trial","committed","aborted","write_commits","elapsed_ns","p99_ns","wal_bytes","wal_syncs","trace_digest","tps"]
    rows=[];digests={}
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader()
        for trial in range(a.trials):
            cases=list(itertools.product(a.shards,a.clients,a.pairs,a.writes,a.ranges))
            random.Random(20261214+trial).shuffle(cases)
            for s,c,k,w,r in cases:
                with tempfile.TemporaryDirectory(prefix="shard-bench-",dir=a.data_dir) as d:
                    out=subprocess.check_output([str(a.binary.resolve()),d,*map(str,[s,c,k,a.ops,w,r,20261214+trial])],text=True,timeout=120)
                committed,aborted,writes,elapsed,p99,wal,syncs,digest=map(int,out.strip().split(","))
                if committed+aborted!=c*a.ops or not elapsed or writes>committed:raise RuntimeError("accounting")
                if digests.setdefault((trial,c,k,w,r),digest)!=digest:raise RuntimeError("trace mismatch")
                row=dict(zip(fields,[s,c,k,w,r,trial,committed,aborted,writes,elapsed,p99,wal,syncs,digest,committed*1e9/elapsed]))
                writer.writerow(row);f.flush();rows.append(row)
    with (a.out/"summary.csv").open("w",newline="") as f:
        cols=fields[:5]+["tps_median","p99_ns_median","abort_pct_median","tps_vs_one"]
        writer=csv.writer(f);writer.writerow(cols)
        for s,c,k,w,r in itertools.product(a.shards,a.clients,a.pairs,a.writes,a.ranges):
            selected=[x for x in rows if [x[f] for f in fields[:5]]==[s,c,k,w,r]]
            baseline=[x for x in rows if [x[f] for f in fields[:5]]==[1,c,k,w,r]]
            tps=statistics.median(x["tps"] for x in selected);p99=statistics.median(x["p99_ns"] for x in selected)
            abort=statistics.median(100*x["aborted"]/(c*a.ops) for x in selected)
            ratio=tps/statistics.median(x["tps"] for x in baseline) if baseline else None
            writer.writerow([s,c,k,w,r,tps,p99,abort,ratio])
            print(f"CASE shards={s} clients={c} pairs={k} writes={w} ranges={r} tps={tps:.0f} p99_us={p99/1000:.2f} abort={abort:.2f} ratio={ratio if ratio is not None else 'NA'}",flush=True)
    print(f"PASS {len(rows)} runs {sum(x['committed'] for x in rows)} successful, {sum(x['aborted'] for x in rows)} aborted; exact snapshot and restart oracle",flush=True)
if __name__=="__main__":main()
