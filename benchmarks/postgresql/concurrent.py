#!/usr/bin/env python3
"""Concurrent closed-loop durable SQL transactions; native RDB vs local libpq."""
import argparse,csv,itertools,json,math,os,pathlib,platform,random,statistics,subprocess,tempfile,uuid
from run import percentile,pg_cleanup
P=pathlib.Path
def ints(s):return [int(v) for v in s.split(",")]
def command(*args):return subprocess.check_output(args,text=True,timeout=30).strip()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=P);p.add_argument("--out",required=True,type=P)
    p.add_argument("--clients",type=ints,default=[1,2,4,8,16,32]);p.add_argument("--hot",type=ints,default=[0,50])
    p.add_argument("--writes",type=ints,default=[20,100]);p.add_argument("--keys",type=int,default=512)
    p.add_argument("--ops",type=int,default=128);p.add_argument("--trials",type=int,default=3)
    p.add_argument("--delay-us",type=ints,default=[0,100]);p.add_argument("--seed",type=int,default=20261213)
    p.add_argument("--data-dir",type=P);a=p.parse_args()
    if not (a.clients and all(1<=n<=64 for n in a.clients) and all(0<=n<=100 for n in a.hot+a.writes) and all(0<=n<=1000000 for n in a.delay_us) and 2<=a.keys<=16384 and a.keys%2==0 and 16<=a.ops<=100000 and 1<=a.trials<=30):p.error("invalid dimensions")
    if any(len(x)!=len(set(x)) for x in (a.clients,a.hot,a.writes,a.delay_us)):p.error("duplicate dimensions")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={"commit":command("git","rev-parse","HEAD"),"platform":platform.platform(),"affinity":sorted(os.sched_getaffinity(0)),"parameters":vars(a)|{"binary":str(a.binary),"out":str(a.out),"data_dir":str(a.data_dir) if a.data_dir else None},"scope":"RDB embedded SQL session vs libpq server SQL, closed loop, no retries; PG process CPU/RSS excludes server","pg_host":os.environ.get("PGHOST","local default")}
    env["pg_settings"]=command("psql","-X","-A","-t","-c","SELECT name || '=' || setting FROM pg_settings WHERE name IN ('server_version','fsync','full_page_writes','synchronous_commit','max_connections','shared_buffers','data_directory','wal_level','checkpoint_timeout','max_wal_size') ORDER BY name")
    for args,name in [(["lscpu"],"lscpu"),(["findmnt","-T",str(a.data_dir or tempfile.gettempdir())],"rdb_mount")]:
        try:env[name]=command(*args)
        except (OSError,subprocess.SubprocessError):env[name]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    dimensions=["clients","hot_pct","write_pct","trial","engine","delay_us"]
    fields=["attempts","committed","write_attempts","write_commits","read_commits","aborts","wall_ns","attempts_sec","commits_sec","write_commits_sec","write_abort_pct","p50_ns","p95_ns","p99_ns","write_commit_p99_ns","read_p99_ns","abort_p99_ns","wal_bytes","wal_syncs","checkpoint_bytes","checkpoints","pg_wal_bytes","driver_cpu_us","driver_peak_rss_kib"]
    summaries=[];raw_count=0;total_commits=0;total_aborts=0
    with (a.out/"raw.csv").open("w",newline="") as raw,(a.out/"summary.csv").open("w",newline="") as summary:
        rw=csv.writer(raw);rw.writerow(dimensions+["client","operation","latency_ns","write","ok"])
        sw=csv.DictWriter(summary,fieldnames=dimensions+fields);sw.writeheader()
        for trial in range(a.trials):
            cases=list(itertools.product(a.clients,a.hot,a.writes));random.Random(a.seed+trial).shuffle(cases)
            for clients,hot,wp in cases:
                configs=[("pg",0)]+[("rdb",d) for d in a.delay_us];random.Random(a.seed+trial+clients+hot+wp).shuffle(configs)
                trace=None
                for engine,delay in configs:
                    schema="rdb_conc_"+uuid.uuid4().hex
                    with tempfile.TemporaryDirectory(dir=a.data_dir,prefix="rdb-conc-") as directory:
                        if engine=="pg":subprocess.run(["psql","-X","-q","-v","ON_ERROR_STOP=1","-c",f"CREATE SCHEMA {schema}"],check=True,capture_output=True,timeout=30)
                        try:
                            cmd=[str(a.binary.resolve()),engine,directory,schema,*map(str,[clients,a.ops,a.keys,hot,wp,a.seed+trial,16,delay])]
                            out=subprocess.check_output(cmd,text=True,timeout=300)
                        finally:
                            if engine=="pg":pg_cleanup(schema)
                    lines=out.splitlines();m=lines[0].split(",")
                    if len(m)!=9 or m[0]!="META":raise RuntimeError("invalid driver metadata")
                    wall,wal,syncs,cpbytes,cps,pgwal,cpu,rss=map(int,m[1:])
                    samples=[tuple(map(int,l.split(","))) for l in lines[1:]]
                    if len(samples)!=clients*a.ops or [(x[0],x[1]) for x in samples]!=list(itertools.product(range(clients),range(a.ops))) or any(x[2]<=0 or x[3] not in (0,1) or x[4] not in (0,1) or (not x[3] and not x[4]) for x in samples):raise RuntimeError("invalid samples")
                    signature=[x[3] for x in samples]
                    if trace is None:trace=signature
                    elif signature!=trace:raise RuntimeError("unmatched trace")
                    n=len(samples);commits=sum(x[4] for x in samples);wa=sum(x[3] for x in samples);wc=sum(x[3]*x[4] for x in samples)
                    if engine=="rdb" and (syncs>wc or (wc and not syncs) or (not wc and wal)):raise RuntimeError("WAL accounting")
                    dim=[clients,hot,wp,trial,engine,delay];rw.writerows([dim+list(x) for x in samples]);raw.flush()
                    lat=[x[2] for x in samples];p99=lambda v:percentile(v,.99) if v else ""
                    row=dict(zip(dimensions,dim))|dict(zip(fields,[n,commits,wa,wc,commits-wc,n-commits,wall,n*1e9/wall,commits*1e9/wall,wc*1e9/wall,100*(wa-wc)/wa if wa else 0,percentile(lat,.5),percentile(lat,.95),percentile(lat,.99),p99([x[2] for x in samples if x[3] and x[4]]),p99([x[2] for x in samples if not x[3]]),p99([x[2] for x in samples if not x[4]]),wal,syncs,cpbytes,cps,pgwal,cpu,rss]))
                    sw.writerow(row);summary.flush();summaries.append(row);raw_count+=n;total_commits+=commits;total_aborts+=n-commits
    with (a.out/"comparison.csv").open("w",newline="") as f:
        cols=["clients","hot_pct","write_pct","delay_us","rdb_commits_sec","pg_commits_sec","ratio","rdb_write_abort_pct","pg_write_abort_pct","rdb_p99_ns","pg_p99_ns"]
        w=csv.writer(f);w.writerow(cols)
        for c,h,wp,d in itertools.product(a.clients,a.hot,a.writes,a.delay_us):
            r=[x for x in summaries if (x["clients"],x["hot_pct"],x["write_pct"],x["engine"],x["delay_us"])==(c,h,wp,"rdb",d)]
            g=[x for x in summaries if (x["clients"],x["hot_pct"],x["write_pct"],x["engine"])==(c,h,wp,"pg")]
            med=lambda rows,k:statistics.median(x[k] for x in rows)
            a1=med(r,"commits_sec");a2=med(g,"commits_sec")
            vals=[c,h,wp,d,a1,a2,a1/a2,med(r,"write_abort_pct"),med(g,"write_abort_pct"),med(r,"p99_ns"),med(g,"p99_ns")];w.writerow(vals)
            print(f"CASE clients={c} hot={h} writes={wp} delay={d} RDB={a1:.1f} PG={a2:.1f} ratio={a1/a2:.3f} abort={vals[7]:.2f}/{vals[8]:.2f} p99_us={vals[9]/1000:.1f}/{vals[10]/1000:.1f}",flush=True)
    print(f"PASS {len(summaries)} runs; {raw_count} attempts; {total_commits} committed (read+write); {total_aborts} aborted; snapshot/delta/restart oracle",flush=True)
if __name__=="__main__":main()
