#!/usr/bin/env python3
"""Matched SQL baseline: persistent local RDB CLI versus persistent psql."""
import argparse,csv,json,math,os,pathlib,platform,random,re,selectors,statistics,subprocess,tempfile,time,uuid
P=pathlib.Path
class Client:
    def __init__(self,argv,kind):
        self.kind=kind
        self.closed=False
        self.err=tempfile.TemporaryFile()
        self.p=subprocess.Popen(argv,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.err,bufsize=0)
        self.sel=selectors.DefaultSelector()
        self.sel.register(self.p.stdout,selectors.EVENT_READ)
        self.buf=b""
    def line(self,deadline):
        while b"\n" not in self.buf:
            left=deadline-time.monotonic()
            if left<=0 or not self.sel.select(left):raise RuntimeError(self.kind+" response timeout")
            chunk=os.read(self.p.stdout.fileno(),65536)
            if not chunk:
                self.err.seek(0)
                raise RuntimeError(self.kind+" exited: "+self.err.read().decode(errors="replace"))
            self.buf+=chunk
        line,self.buf=self.buf.split(b"\n",1)
        return line.decode("utf-8").rstrip("\r")
    def run(self,sql,query=False):
        if self.kind=="pg":
            command=sql+"\n\\echo __RDB_BENCH_END__\n"
        else:command=sql+"\n"
        self.p.stdin.write(command.encode());self.p.stdin.flush()
        deadline=time.monotonic()+60
        rows=[]
        while True:
            line=self.line(deadline)
            if self.kind=="pg":
                if line=="__RDB_BENCH_END__":return rows
                rows.append(line)
            else:
                if line.startswith("ERROR:") or line.startswith("FATAL:"):raise RuntimeError(line+" SQL="+sql)
                if not query:return line
                m=re.fullmatch(r"\((\d+) rows\)",line)
                if m:
                    if int(m.group(1))!=len(rows)-1:raise RuntimeError("row count mismatch")
                    return rows[1:]
                rows.append(line)
    def close(self):
        if self.closed:return
        self.closed=True
        try:
            self.p.stdin.close()
            if self.p.wait(timeout=30)!=0:
                self.err.seek(0);raise RuntimeError(self.kind+" exit: "+self.err.read().decode(errors="replace"))
        finally:
            if self.p.poll() is None:self.p.kill();self.p.wait()
            self.sel.close();self.err.close();self.p.stdout.close()
    def abort(self):
        if self.closed:return
        self.closed=True
        if self.p.poll() is None:self.p.kill();self.p.wait()
        self.sel.close();self.err.close();self.p.stdin.close();self.p.stdout.close()
def rows_text(rows):
    return ["\t".join("NULL" if v is None else str(v) for v in r) for r in rows]
def fixture(n):
    return ({i:(i%32,(i*17)%10000) for i in range(1,n+1)},
            {i:((i*13)%n+1,(i*23)%1000) for i in range(1,2*n+1)})
def cases(n,count,seed):
    rng=random.Random(seed)
    for name in ("point","range","topn","full_scan","aggregate","join","insert","update","durable","mixed"):
        for i in range(count):
            yield name,i,rng.randint(1,n),rng.randrange(32),rng.randrange(10000),rng.randint(1,n)
def operation(name,i,k,b,v,k2,n,accounts,orders):
    if name=="point":
        return [(f"SELECT id, bucket, balance FROM accounts WHERE id = {k};",True)],rows_text([(k,*accounts[k])]),None
    if name=="range":
        lo=v;hi=v+500
        result=sorted((id,bal) for id,(bucket,bal) in accounts.items() if bucket==b and lo<=bal<=hi)
        return [(f"SELECT id, balance FROM accounts WHERE bucket = {b} AND balance >= {lo} AND balance <= {hi} ORDER BY id;",True)],rows_text(result),None
    if name=="topn":
        result=sorted(((id,bal) for id,(bucket,bal) in accounts.items() if bucket==b),key=lambda x:(-x[1],-x[0]))[:10]
        return [(f"SELECT id, balance FROM accounts WHERE bucket = {b} ORDER BY balance DESC, id DESC LIMIT 10;",True)],rows_text(result),None
    if name=="full_scan":
        result=sorted((id,bucket,bal) for id,(bucket,bal) in accounts.items() if bal!=v)
        return [(f"SELECT id, bucket, balance FROM accounts WHERE balance <> {v} ORDER BY id;",True)],rows_text(result),None
    if name=="aggregate":
        group={}
        for bucket,bal in accounts.values():
            c,s=group.get(bucket,(0,0));group[bucket]=(c+1,s+bal)
        return [("SELECT bucket, COUNT(*) AS n, SUM(balance) AS total FROM accounts GROUP BY bucket ORDER BY bucket;",True)],rows_text([(x,*group[x]) for x in sorted(group)]),None
    if name=="join":
        matching=[amt for aid,amt in orders.values() if accounts[aid][0]==b]
        return [(f"SELECT COUNT(*) AS n, SUM(o.amount) AS total FROM orders AS o JOIN accounts AS a ON o.account_id = a.id WHERE a.bucket = {b};",True)],rows_text([(len(matching),sum(matching) if matching else None)]),None
    if name=="mixed" and i%5!=0:
        return operation("point",i,k,b,v,k2,n,accounts,orders)
    if name=="insert":
        id=n+i+1
        return [(f"INSERT INTO accounts VALUES ({id}, {b}, {v});",False)],None,lambda:accounts.__setitem__(id,(b,v))
    if name=="update" or name=="mixed":
        return [(f"UPDATE accounts SET balance = {v} WHERE id = {k};",False)],None,lambda:accounts.__setitem__(k,(accounts[k][0],v))
    if k2==k:k2=k%n+1
    def apply():
        accounts[k]=(accounts[k][0],v);accounts[k2]=(accounts[k2][0],v+1)
    return [("BEGIN;",False),(f"UPDATE accounts SET balance = {v} WHERE id = {k};",False),(f"UPDATE accounts SET balance = {v+1} WHERE id = {k2};",False),("COMMIT;",False)],None,apply
def setup(c,n,accounts,orders):
    c.run("CREATE TABLE accounts (id BIGINT PRIMARY KEY, bucket INTEGER NOT NULL, balance BIGINT NOT NULL);")
    c.run("CREATE TABLE orders (id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, amount BIGINT NOT NULL);")
    for table,values in (("accounts",accounts),("orders",orders)):
        items=list(values.items())
        for start in range(0,len(items),128):
            c.run("BEGIN;")
            for id,(a,b) in items[start:start+128]:c.run(f"INSERT INTO {table} VALUES ({id}, {a}, {b});")
            c.run("COMMIT;")
    c.run("CREATE INDEX accounts_bucket_balance ON accounts (bucket, balance);")
    c.run("CREATE INDEX orders_account ON orders (account_id);")
    if c.kind=="pg":c.run("ANALYZE;")
def snapshot(c,accounts,orders):
    assert c.run("SELECT id, bucket, balance FROM accounts ORDER BY id;",True)==rows_text([(k,*accounts[k]) for k in sorted(accounts)]),"account oracle mismatch"
    assert c.run("SELECT id, account_id, amount FROM orders ORDER BY id;",True)==rows_text([(k,*orders[k]) for k in sorted(orders)]),"order oracle mismatch"
def pg_client():
    return Client(["psql","-X","-q","-A","-t","-F","\t","-P","null=NULL","-v","ON_ERROR_STOP=1"],"pg")
def pg_init(c,schema):
    settings={}
    for name in ("server_version","fsync","full_page_writes","synchronous_commit","default_transaction_isolation","data_directory","wal_level"):
        settings[name]=c.run("SHOW "+name+";",True)[0]
    if settings["fsync"]!="on" or settings["full_page_writes"]!="on":raise RuntimeError("PostgreSQL fsync/full_page_writes must be on")
    c.run("SET synchronous_commit = on;")
    c.run("SET default_transaction_isolation = 'repeatable read';")
    settings["synchronous_commit"]=c.run("SHOW synchronous_commit;",True)[0]
    settings["default_transaction_isolation"]=c.run("SHOW default_transaction_isolation;",True)[0]
    assert settings["synchronous_commit"]=="on" and settings["default_transaction_isolation"]=="repeatable read"
    c.run(f"CREATE SCHEMA {schema};");c.run(f"SET search_path TO {schema};")
    return settings
def pg_cleanup(schema):
    # Only the unique schema created by this trial is removed.
    subprocess.run(["psql","-X","-q","-v","ON_ERROR_STOP=1","-c",f"DROP SCHEMA IF EXISTS {schema} CASCADE;"],check=True,capture_output=True,timeout=60)
def process_sample(pid):
    try:
        # /proc stat after the final ')' (comm can contain spaces).
        fields=(P("/proc")/str(pid)/"stat").read_text().rsplit(")",1)[1].split()
        status=(P("/proc")/str(pid)/"status").read_text()
        hwm=re.search(r"^VmHWM:\s+(\d+)",status,re.M)
        rss=re.search(r"^VmRSS:\s+(\d+)",status,re.M)
        return {"cpu_ticks":int(fields[11])+int(fields[12]),"peak_rss_kib":int(hwm[1]) if hwm else None,"rss_kib":int(rss[1]) if rss else None}
    except (OSError,ValueError,IndexError):
        return None
def wal_position(c):
    value=c.run("SELECT pg_current_wal_insert_lsn();",True)[0]
    hi,lo=value.split("/")
    return (int(hi,16)<<32)+int(lo,16)
def percentile(values,p):
    return sorted(values)[max(0,math.ceil(p*len(values))-1)]
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--rdb",required=True,type=P);p.add_argument("--rows",type=int,default=512)
    p.add_argument("--ops",type=int,default=40);p.add_argument("--trials",type=int,default=3)
    p.add_argument("--seed",type=int,default=12345);p.add_argument("--checkpoint-every",type=int,default=256)
    p.add_argument("--local-pg-process",action="store_true",help="Sample local PostgreSQL backend /proc only on a trusted local server")
    p.add_argument("--out",required=True,type=P);p.add_argument("--data-dir",type=P,default=None)
    a=p.parse_args()
    if not (32<=a.rows<=10000 and 1<=a.ops<=2000 and 5*a.rows+2*a.ops+8<=65536 and 1<=a.trials<=30 and a.checkpoint_every>=0):p.error("limits: rows 32..10000, ops 1..2000, trials 1..30; live-key cap")
    a.out.mkdir(parents=True,exist_ok=True)
    raw=[];meta={"rows":a.rows,"orders":2*a.rows,"ops_per_workload":a.ops,"trials":a.trials,"seed":a.seed,"rdb_checkpoint_every":a.checkpoint_every,"platform":platform.platform(),"cpu_count":os.cpu_count(),"cpu_affinity":sorted(os.sched_getaffinity(0)),"pg_host":os.environ.get("PGHOST","default local socket"),"interfaces":"RDB persistent CLI pipes; PostgreSQL persistent psql pipes + libpq transport","trial_settings":[],"process_metrics":[],"pg_wal":[],"clock_ticks_per_second":os.sysconf("SC_CLK_TCK")}
    for cmd,key in [(["git","rev-parse","HEAD"],"commit"),(["lscpu"],"lscpu"),(["lsblk","-o","NAME,SIZE,ROTA,TYPE,MOUNTPOINTS"],"lsblk"),(["findmnt","-T",str(a.data_dir or tempfile.gettempdir())],"rdb_mount")]:
        try:meta[key]=subprocess.check_output(cmd,text=True,stderr=subprocess.STDOUT,timeout=10)
        except (OSError,subprocess.SubprocessError):meta[key]="unavailable"
    for trial in range(a.trials):
        trace=list(cases(a.rows,a.ops,a.seed+trial))
        for kind in (("rdb","pg") if trial%2==0 else ("pg","rdb")):
            accounts,orders=fixture(a.rows)
            schema="rdb_bench_"+uuid.uuid4().hex
            with tempfile.TemporaryDirectory(dir=a.data_dir,prefix="rdb-bench-") as directory:
                c=Client([str(a.rdb.resolve()),directory,"--checkpoint-every",str(a.checkpoint_every)],"rdb") if kind=="rdb" else pg_client()
                created=False
                try:
                    if kind=="pg":
                        created=True;settings=pg_init(c,schema);meta["trial_settings"].append({"trial":trial,**settings})
                    setup(c,a.rows,accounts,orders);snapshot(c,accounts,orders)
                    # Identical untimed point reads before measurement.
                    for k in range(1,33):c.run(f"SELECT id, balance FROM accounts WHERE id = {k};",True)
                    pid=c.p.pid if kind=="rdb" else int(c.run("SELECT pg_backend_pid();",True)[0]) if a.local_pg_process else None
                    before=process_sample(pid) if pid else None
                    wal_before=wal_position(c) if kind=="pg" else None
                    rdb_before=json.loads(c.run(".metrics")) if kind=="rdb" else None
                    for name,i,k,b,v,k2 in trace:
                        statements,expected,apply=operation(name,i,k,b,v,k2,a.rows,accounts,orders)
                        start=time.perf_counter_ns()
                        result=None
                        for sql,query in statements:
                            result=c.run(sql,query)
                        elapsed=time.perf_counter_ns()-start
                        if expected is not None and result!=expected:
                            raise RuntimeError(f"{kind} {name} oracle mismatch: {result[:5]} != {expected[:5]}")
                        if apply:apply()
                        raw.append({"engine":kind,"trial":trial,"workload":name,"operation":i,"latency_ns":elapsed,"statements":len(statements),"write":int(apply is not None)})
                    wal_after=wal_position(c) if kind=="pg" else None
                    if rdb_before is not None:
                        end=json.loads(c.run(".metrics"))
                        meta.setdefault("rdb_wal",[]).append({"trial":trial,**{k:end[k]-rdb_before[k] for k in end}})
                    after=process_sample(pid) if pid else None
                    if before and after:meta["process_metrics"].append({"trial":trial,"engine":kind,"cpu_seconds":(after["cpu_ticks"]-before["cpu_ticks"])/meta["clock_ticks_per_second"],"peak_rss_kib":after["peak_rss_kib"],"rss_kib":after["rss_kib"]})
                    if wal_before is not None:meta["pg_wal"].append({"trial":trial,"cluster_wal_insert_bytes":wal_after-wal_before})
                    snapshot(c,accounts,orders)
                    c.close()
                    if kind=="rdb":
                        start=time.perf_counter_ns()
                        reopened=Client([str(a.rdb.resolve()),directory,"--checkpoint-every",str(a.checkpoint_every)],"rdb")
                        try:
                            reopened.run("SELECT id FROM accounts WHERE id = 1;",True)
                            recovery=time.perf_counter_ns()-start
                            snapshot(reopened,accounts,orders);reopened.close()
                        except BaseException:reopened.abort();raise
                        meta.setdefault("rdb_restart",[]).append({"trial":trial,"startup_first_query_ns":recovery,"data_file_bytes":(P(directory)/"data.rdb").stat().st_size})
                except BaseException:
                    c.abort();raise
                finally:
                    if created:pg_cleanup(schema)
            print(f"PASS {kind} trial={trial} operations={len(trace)} exact oracle and final state",flush=True)
    with (a.out/"raw.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(raw[0]));w.writeheader();w.writerows(raw)
    summary=[]
    for kind in ("rdb","pg"):
        for workload in dict.fromkeys(r["workload"] for r in raw):
            for trial in range(a.trials):
                values=[r["latency_ns"] for r in raw if r["engine"]==kind and r["workload"]==workload and r["trial"]==trial]
                summary.append({"engine":kind,"workload":workload,"trial":trial,"operations":len(values),"service_ops_sec":len(values)*1e9/sum(values),"p50_ns":percentile(values,.5),"p95_ns":percentile(values,.95),"p99_ns":percentile(values,.99)})
    with (a.out/"summary.csv").open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(summary[0]));w.writeheader();w.writerows(summary)
    for workload in dict.fromkeys(r["workload"] for r in raw):
        a1=[r["service_ops_sec"] for r in summary if r["workload"]==workload and r["engine"]=="rdb"]
        a2=[r["service_ops_sec"] for r in summary if r["workload"]==workload and r["engine"]=="pg"]
        print(f"CASE {workload} RDB={statistics.median(a1):.1f} PG={statistics.median(a2):.1f} ratio={statistics.median(a1)/statistics.median(a2):.3f}",flush=True)
    (a.out/"environment.json").write_text(json.dumps(meta,indent=2))
    print(f"PASS {len(raw)} measured operations, all SQL results and final states checked",flush=True)
if __name__=="__main__":main()
