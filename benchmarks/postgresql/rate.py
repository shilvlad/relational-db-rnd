#!/usr/bin/env python3
"""Rate-controlled durable SQL transactions; embedded/socket RDB vs local libpq."""
import argparse,csv,itertools,json,math,os,pathlib,platform,random,statistics,subprocess,tempfile,uuid
from run import percentile,pg_cleanup
P=pathlib.Path
def ints(s):return [int(v) for v in s.split(",")]
def command(*args):return subprocess.check_output(args,text=True,timeout=30).strip()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=P);p.add_argument("--out",required=True,type=P)
    p.add_argument("--clients",type=ints,default=[8,16]);p.add_argument("--hot",type=ints,default=[0,50])
    p.add_argument("--writes",type=ints,default=[20,100]);p.add_argument("--keys",type=int,default=512)
    p.add_argument("--duration",type=int,default=10);p.add_argument("--rates",type=ints,default=[2000,8000]);p.add_argument("--trials",type=int,default=3)
    p.add_argument("--pg-pid",type=int,required=True,help="Local dedicated postmaster PID; must have same CPU mask")
    p.add_argument("--delay-us",type=ints,default=[0]);p.add_argument("--seed",type=int,default=20261213)
    p.add_argument("--data-dir",type=P);a=p.parse_args()
    if not (a.clients and all(1<=n<=64 for n in a.clients) and all(0<=n<=100 for n in a.hot+a.writes) and all(0<=n<=1000000 for n in a.delay_us) and 2<=a.keys<=16384 and a.keys%2==0 and 1<=a.duration<=120 and all(c<=rate<=100000 and rate*a.duration%c==0 and 16<=rate*a.duration//c<=100000 for c in a.clients for rate in a.rates) and 1<=a.trials<=30):p.error("invalid dimensions")
    if any(len(x)!=len(set(x)) for x in (a.clients,a.hot,a.writes,a.delay_us,a.rates)):p.error("duplicate dimensions")
    mask=os.sched_getaffinity(0)
    if os.sched_getaffinity(a.pg_pid)!=mask:p.error("postmaster and driver affinity must match")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={"commit":command("git","rev-parse","HEAD"),"platform":platform.platform(),"affinity":sorted(os.sched_getaffinity(0)),"parameters":vars(a)|{"binary":str(a.binary),"out":str(a.out),"data_dir":str(a.data_dir) if a.data_dir else None},"scope":"Embedded RDB, forked Unix socket RDB and local libpq PG; fixed rate, fixed per-worker schedules, lag included, no retries; CPU scope driver + session backends, PG background excluded","pg_host":os.environ.get("PGHOST","local default")}
    env["pg_settings"]=command("psql","-X","-A","-t","-c","SELECT name || '=' || setting FROM pg_settings WHERE name IN ('server_version','fsync','full_page_writes','synchronous_commit','max_connections','shared_buffers','data_directory','wal_level','checkpoint_timeout','max_wal_size') ORDER BY name")
    for args,name in [(["lscpu"],"lscpu"),(["findmnt","-T",str(a.data_dir or tempfile.gettempdir())],"rdb_mount")]:
        try:env[name]=command(*args)
        except (OSError,subprocess.SubprocessError):env[name]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    dimensions=["clients","hot_pct","write_pct","rate","trial","engine","delay_us"]
    fields=["attempts","committed","write_attempts","write_commits","read_commits","aborts","wall_ns","drain_ns","attempts_sec","commits_sec","write_commits_sec","write_abort_pct","p50_ns","p95_ns","p99_ns","write_commit_p99_ns","read_p99_ns","abort_p99_ns","scheduled_p50_ns","scheduled_p95_ns","scheduled_p99_ns","lag_p99_ns","lag_max_ns","wal_bytes","wal_syncs","checkpoint_bytes","checkpoints","pg_wal_bytes","driver_cpu_us","driver_peak_rss_kib","server_cpu_ticks","server_rss_kib","clock_ticks_sec"]
    summaries=[];raw_count=0;total_commits=0;total_aborts=0
    with (a.out/"raw.csv").open("w",newline="") as raw,(a.out/"summary.csv").open("w",newline="") as summary:
        rw=csv.writer(raw);rw.writerow(dimensions+["client","operation","service_ns","scheduled_ns","lag_ns","write","ok"])
        sw=csv.DictWriter(summary,fieldnames=dimensions+fields);sw.writeheader()
        for trial in range(a.trials):
            cases=list(itertools.product(a.clients,a.hot,a.writes,a.rates));random.Random(a.seed+trial).shuffle(cases)
            for clients,hot,wp,rate in cases:
                ops=rate*a.duration//clients
                configs=[("pg",0)]+[(m,d) for m in ("rdb","socket") for d in a.delay_us];random.Random(a.seed+trial+clients+hot+wp+rate).shuffle(configs)
                trace=None
                for engine,delay in configs:
                    schema="rdb_conc_"+uuid.uuid4().hex
                    with tempfile.TemporaryDirectory(dir=a.data_dir,prefix="rdb-conc-") as directory:
                        if engine=="pg":subprocess.run(["psql","-X","-q","-v","ON_ERROR_STOP=1","-c",f"CREATE SCHEMA {schema}"],check=True,capture_output=True,timeout=30)
                        try:
                            cmd=[str(a.binary.resolve()),engine,directory,schema,*map(str,[clients,a.duration,a.keys,hot,wp,a.seed+trial,16,delay,rate])]
                            out=subprocess.check_output(cmd,text=True,timeout=300)
                        finally:
                            if engine=="pg":pg_cleanup(schema)
                    lines=out.splitlines();m=lines[0].split(",")
                    if len(m)!=12 or m[0]!="META":raise RuntimeError("invalid driver metadata")
                    wall,wal,syncs,cpbytes,cps,pgwal,cpu,rss,server_ticks,server_rss,hz=map(int,m[1:])
                    samples=[tuple(map(int,l.split(","))) for l in lines[1:]]
                    if len(samples)!=clients*ops or [(x[0],x[1]) for x in samples]!=list(itertools.product(range(clients),range(ops))) or any(x[2]<=0 or x[3]!=x[2]+x[4] or x[4]<0 or x[5] not in (0,1) or x[6] not in (0,1) or (not x[5] and not x[6]) for x in samples):raise RuntimeError("invalid samples")
                    signature=[x[5] for x in samples]
                    if trace is None:trace=signature
                    elif signature!=trace:raise RuntimeError("unmatched trace")
                    n=len(samples);commits=sum(x[6] for x in samples);wa=sum(x[5] for x in samples);wc=sum(x[5]*x[6] for x in samples)
                    if engine!="pg" and (syncs>wc or (wc and not syncs) or (not wc and wal)):raise RuntimeError("WAL accounting")
                    dim=[clients,hot,wp,rate,trial,engine,delay];rw.writerows([dim+list(x) for x in samples]);raw.flush()
                    lat=[x[2] for x in samples];p99=lambda v:percentile(v,.99) if v else ""
                    row=dict(zip(dimensions,dim))|dict(zip(fields,[n,commits,wa,wc,commits-wc,n-commits,wall,max(0,wall-a.duration*10**9),n*1e9/max(wall,a.duration*10**9),commits*1e9/max(wall,a.duration*10**9),wc*1e9/max(wall,a.duration*10**9),100*(wa-wc)/wa if wa else 0,percentile(lat,.5),percentile(lat,.95),percentile(lat,.99),p99([x[2] for x in samples if x[5] and x[6]]),p99([x[2] for x in samples if not x[5]]),p99([x[2] for x in samples if not x[6]]),percentile([x[3] for x in samples],.5),percentile([x[3] for x in samples],.95),percentile([x[3] for x in samples],.99),percentile([x[4] for x in samples],.99),max(x[4] for x in samples),wal,syncs,cpbytes,cps,pgwal,cpu,rss,server_ticks,server_rss,hz]))
                    sw.writerow(row);summary.flush();summaries.append(row);raw_count+=n;total_commits+=commits;total_aborts+=n-commits
    with (a.out/"comparison.csv").open("w",newline="") as f:
        cols=["clients","hot_pct","write_pct","rate","engine","delay_us","commits_sec","write_abort_pct","scheduled_p99_ns","service_p99_ns","lag_p99_ns","drain_ns"]
        w=csv.writer(f);w.writerow(cols)
        for c,h,wp,rate in itertools.product(a.clients,a.hot,a.writes,a.rates):
            for engine,d in [("pg",0)]+[(m,d) for m in ("rdb","socket") for d in a.delay_us]:
                rows=[x for x in summaries if (x["clients"],x["hot_pct"],x["write_pct"],x["rate"],x["engine"],x["delay_us"])==(c,h,wp,rate,engine,d)]
                vals=[statistics.median(x[k] for x in rows) for k in ("commits_sec","write_abort_pct","scheduled_p99_ns","p99_ns","lag_p99_ns","drain_ns")]
                w.writerow([c,h,wp,rate,engine,d,*vals])
                print(f"CASE clients={c} hot={h} writes={wp} rate={rate} {engine} delay={d} commits={vals[0]:.1f} abort={vals[1]:.2f} scheduled_p99_ms={vals[2]/1e6:.3f} service_p99_ms={vals[3]/1e6:.3f} lag_p99_ms={vals[4]/1e6:.3f} drain_ms={vals[5]/1e6:.3f}",flush=True)
    print(f"PASS {len(summaries)} runs; {raw_count} attempts; {total_commits} committed (read+write); {total_aborts} aborted; snapshot/delta/restart oracle",flush=True)
if __name__=="__main__":main()
