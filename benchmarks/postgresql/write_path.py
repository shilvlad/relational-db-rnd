#!/usr/bin/env python3
"""Compare durable write maintenance modes using matched concurrent SQL traces."""
import argparse,csv,itertools,json,os,pathlib,platform,random,statistics,subprocess,tempfile
P=pathlib.Path
PROFILES=("baseline","dirty","background","combined","no-checkpoint")
def ints(s):return [int(x) for x in s.split(",")]
def percentile(values,q):return sorted(values)[max(0,(len(values)*q+99)//100-1)] if values else 0
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=P);p.add_argument("--out",required=True,type=P);p.add_argument("--data-dir",type=P)
    p.add_argument("--clients",type=ints,default=[1,8,16]);p.add_argument("--writes",type=ints,default=[20,100]);p.add_argument("--hot",type=ints,default=[0]);p.add_argument("--keys",type=int,default=2048);p.add_argument("--ops",type=int,default=512);p.add_argument("--trials",type=int,default=3)
    a=p.parse_args()
    if not (a.clients and all(1<=n<=64 for n in a.clients) and a.writes and all(0<=n<=100 for n in a.writes+a.hot) and a.hot and 2<=a.keys<=16384 and a.keys%2==0 and 16<=a.ops<=100000 and 1<=a.trials<=30):p.error("dimensions")
    if any(len(v)!=len(set(v)) for v in (a.clients,a.writes,a.hot)):p.error("duplicate dimensions")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()}
    env.update(commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),lscpu=subprocess.check_output(["lscpu"],text=True),scope="native SQL; durable commits; profile counters asynchronous post-ACK maintenance; no-checkpoint is attribution control only")
    for path in ("/sys/fs/cgroup/cpu.max","/sys/fs/cgroup/memory.max"):
        try:env[path]=P(path).read_text().strip()
        except OSError:env[path]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    dimensions=["clients","write_pct","hot_pct","trial","profile"]
    fields=dimensions+["attempts","committed","write_commits","tps","p99_us","write_p99_us","abort_pct","wal_bytes","wal_syncs","commits_per_sync","checkpoints","checkpoint_bytes","cpu_us","peak_rss_kib"]
    rows=[];digests={}
    with (a.out/"raw.csv").open("w",newline="") as raw,(a.out/"trials.csv").open("w",newline="") as trials:
        rw=csv.writer(raw);rw.writerow(dimensions+["client","operation","latency_ns","write","ok"])
        sw=None
        for trial in range(a.trials):
            cases=list(itertools.product(a.clients,a.writes,a.hot,PROFILES));random.Random(20261215+trial).shuffle(cases)
            for c,w,h,profile in cases:
                with tempfile.TemporaryDirectory(prefix="write-path-",dir=a.data_dir) as d:
                    subenv=os.environ.copy();subenv.pop("RDB_FAULT",None);subenv.pop("RDB_CHECKPOINT_TEST_GATE",None);subenv["RDB_BENCH_PROFILE"]=profile
                    cmd=[str(a.binary.resolve()),"rdb",d,"rdb_conc_profile",*map(str,[c,a.ops,a.keys,h,w,20261215+trial,16,0])]
                    out=subprocess.check_output(cmd,text=True,env=subenv,timeout=300)
                    with (P(d)/"commit-profile.csv").open() as f:ph={k:int(v) for k,v in next(csv.DictReader(f)).items()}
                lines=out.splitlines();meta=lines[0].split(",")
                if len(meta)!=9 or meta[0]!="META":raise RuntimeError("metadata")
                wall,wal,syncs,cpbytes,cps,pgwal,cpu,rss=map(int,meta[1:])
                samples=[tuple(map(int,l.split(","))) for l in lines[1:]]
                if len(samples)!=c*a.ops or [(x[0],x[1]) for x in samples]!=list(itertools.product(range(c),range(a.ops))) or any(x[2]<=0 or x[3] not in (0,1) or x[4] not in (0,1) or (not x[3] and not x[4]) for x in samples):raise RuntimeError("sample oracle")
                sig=[x[3] for x in samples]
                if digests.setdefault((trial,c,w,h),sig)!=sig:raise RuntimeError("unmatched trace")
                n=len(samples);commits=sum(x[4] for x in samples);writes=sum(x[3]*x[4] for x in samples);wa=sum(x[3] for x in samples)
                if not wall or syncs>writes or (writes and not syncs):raise RuntimeError("WAL accounting")
                row=dict(zip(fields,[c,w,h,trial,profile,n,commits,writes,commits*1e9/wall,percentile([x[2] for x in samples],99)/1000,percentile([x[2] for x in samples if x[3] and x[4]],99)/1000,100*(wa-writes)/wa if wa else 0,wal,syncs,writes/syncs if syncs else 0,cps,cpbytes,cpu,rss]))|ph
                if sw is None:sw=csv.DictWriter(trials,fieldnames=list(row));sw.writeheader()
                sw.writerow(row);trials.flush();rw.writerows([[c,w,h,trial,profile,*x] for x in samples]);raw.flush();rows.append(row)
    summary=[]
    for c,w,h,profile in itertools.product(a.clients,a.writes,a.hot,PROFILES):
        def selected(p):return [r for r in rows if (r["clients"],r["write_pct"],r["hot_pct"],r["profile"])==(c,w,h,p)]
        g=selected(profile);base=selected("baseline");med=lambda key:statistics.median(r[key] for r in g)
        result={"clients":c,"write_pct":w,"hot_pct":h,"profile":profile,"tps":med("tps"),"ratio":med("tps")/statistics.median(r["tps"] for r in base),"p99_us":med("p99_us"),"write_p99_us":med("write_p99_us"),"abort_pct":med("abort_pct"),"commits_per_sync":med("commits_per_sync")}
        for key in ("validation_ns","encode_ns","write_ns","sync_ns","install_ns","ack_ns","checkpoint_ns","background_checkpoint_ns","gc_ns"):
            result[key.replace("_ns","_ms")]=med(key)/1e6
        result["queue_us_per_request"]=statistics.median(r["queue_ns"]/max(1,r["requests"])/1000 for r in g)
        result["gc_visits"]=med("gc_visits");result["gc_pending"]=med("gc_pending")
        summary.append(result)
        print(f"CASE clients={c} writes={w} hot={h} profile={profile} TPS={result['tps']:.1f} ratio={result['ratio']:.3f} p99_us={result['p99_us']:.1f} write_p99_us={result['write_p99_us']:.1f} commits/fsync={result['commits_per_sync']:.2f} sync_ms={result['sync_ms']:.2f} gc_ms={result['gc_ms']:.2f} checkpoint_ms={result['checkpoint_ms']:.2f}",flush=True)
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(summary[0]));writer.writeheader();writer.writerows(summary)
    print(f"PASS {len(rows)} runs {sum(r['attempts'] for r in rows)} attempts {sum(r['committed'] for r in rows)} commits; snapshot/delta/restart oracle",flush=True)
if __name__=="__main__":main()
