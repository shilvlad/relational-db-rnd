#!/usr/bin/env python3
"""Isolated process-crash comparison. Never attaches to an existing PG instance."""
import argparse,csv,json,os,pathlib,platform,random,signal,statistics,subprocess,tempfile,time
from run import Client,percentile
P=pathlib.Path
def require(ok,msg):
    if not ok:raise RuntimeError(msg)
def now():return time.monotonic_ns()
def command(argv,**kw):
    return subprocess.run(argv,check=True,timeout=60,**kw)
def proc_table():
    out={}
    for stat in P("/proc").glob("[0-9]*/stat"):
        try:
            fields=stat.read_text().rsplit(")",1)[1].split()
            out[int(stat.parent.name)]=(fields[0],int(fields[1]))
        except (OSError,ValueError,IndexError):pass
    return out
def descendants(root,table):
    found={root}
    while True:
        extra={pid for pid,(_,parent) in table.items() if parent in found}-found
        if not extra:return found
        found.update(extra)
def file_bytes(path):
    return sum(p.stat().st_size for p in path.iterdir() if p.is_file())
class Postgres:
    def __init__(self,root,bindir):
        self.root=root;self.bin=bindir;self.data=root/"pg";self.sock=root/"s";self.sock.mkdir(mode=0o700)
        self.log=(root/"postgres.log").open("wb");self.proc=None
        self.env={"PATH":os.environ["PATH"],"LC_ALL":"C","HOME":str(root)}
        command([str(bindir/"initdb"),"-D",str(self.data),"-A","trust","--no-locale","-U","bench"],env=self.env,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        self.args=["env","-i",f"PATH={self.env['PATH']}","LC_ALL=C",str(bindir/"psql"),"-h",str(self.sock),"-p","55432","-U","bench","-d","postgres","-X","-q","-A","-t","-F","\t","-P","null=NULL","-v","ON_ERROR_STOP=1"]
    def start(self):
        require(self.proc is None,"server already started")
        self.proc=subprocess.Popen([str(self.bin/"postgres"),"-D",str(self.data),"-h","","-k",str(self.sock),"-p","55432","-c","fsync=on","-c","full_page_writes=on","-c","synchronous_commit=on","-c","checkpoint_timeout=1h","-c","max_wal_size=1GB"],env=self.env,stdout=self.log,stderr=self.log,start_new_session=True)
        deadline=time.monotonic()+30
        while time.monotonic()<deadline:
            require(self.proc.poll() is None,"postgres exited during startup")
            p=subprocess.run(self.args+["-c","SELECT 1;"],capture_output=True,timeout=5)
            if p.returncode==0 and p.stdout.strip()==b"1":return Client(self.args,"pg")
            time.sleep(.005)
        raise RuntimeError("postgres startup timeout")
    def crash(self):
        require(self.proc is not None and self.proc.poll() is None,"server missing")
        root=self.proc.pid
        # PostgreSQL children may create separate process groups. Freeze the
        # dedicated postmaster so it cannot start replacement backends, then
        # freeze and kill its complete descendant tree. pidfds avoid PID reuse.
        fds={}
        try:
            fds[root]=os.pidfd_open(root)
            signal.pidfd_send_signal(fds[root],signal.SIGSTOP)
            deadline=time.monotonic()+10
            while time.monotonic()<deadline:
                table=proc_table()
                require(root in table and table[root][0]!="Z","postmaster died before crash")
                if table[root][0]=="T":break
                time.sleep(.001)
            else:raise RuntimeError("postmaster did not stop")
            while True:
                table=proc_table()
                new=descendants(root,table)-fds.keys()
                if not new:break
                for pid in new:
                    try:
                        fd=os.pidfd_open(pid);fds[pid]=fd
                        signal.pidfd_send_signal(fd,signal.SIGSTOP)
                    except ProcessLookupError:pass
                if time.monotonic()>deadline:raise RuntimeError("process tree freeze timeout")
                time.sleep(.001)
            for pid,fd in fds.items():
                if pid!=root:
                    try:signal.pidfd_send_signal(fd,signal.SIGKILL)
                    except ProcessLookupError:pass
            signal.pidfd_send_signal(fds[root],signal.SIGKILL)
            self.proc.wait(timeout=10);self.proc=None
            deadline=time.monotonic()+10
            while time.monotonic()<deadline:
                table=proc_table()
                if not any(pid in table and table[pid][0]!="Z" for pid in fds):return
                time.sleep(.005)
            raise RuntimeError("live process after SIGKILL")
        finally:
            # Even a failed freeze must not leave the disposable instance stopped.
            for fd in fds.values():
                try:signal.pidfd_send_signal(fd,signal.SIGKILL)
                except ProcessLookupError:pass
                os.close(fd)
    def close(self):
        try:
            if self.proc is not None:
                if self.proc.poll() is None:
                    try:
                        self.proc.send_signal(signal.SIGINT);self.proc.wait(timeout=15)
                    except subprocess.TimeoutExpired:self.crash()
                self.proc=None
        finally:self.log.close()
def rdb_client(binary,path,cp):
    return Client([str(binary),str(path),"--checkpoint-every",str(cp)],"rdb")
def pg_lsn(c):
    hi,lo=c.run("SELECT pg_current_wal_insert_lsn();",True)[0].split("/")
    return (int(hi,16)<<32)+int(lo,16)
def metrics(c,kind):
    return json.loads(c.run(".metrics")) if kind=="rdb" else {"wal_bytes":pg_lsn(c)}
def put(c,tx):
    c.run("BEGIN;")
    c.run(f"INSERT INTO ledger VALUES ({2*tx}, {tx}, 0, {tx});")
    c.run(f"INSERT INTO ledger VALUES ({2*tx+1}, {tx}, 1, {-tx});")
def commit(c,kind):
    result=c.run("COMMIT;")
    if kind=="rdb":require(result.startswith("COMMIT ") and int(result.split()[1])>0,"RDB commit ack")
    # psql ON_ERROR_STOP plus sentinel after COMMIT confirms command succeeded.
def verify(c,ack,possible,forbidden):
    rows=c.run("SELECT id, txid, side, amount FROM ledger ORDER BY id;",True)
    observed={}
    for line in rows:
        key,tx,side,amount=map(int,line.split("\t"))
        require(side in (0,1) and key==2*tx+side and amount==(tx if side==0 else -tx),"row payload")
        require(side not in observed.setdefault(tx,set()),"duplicate row")
        observed[tx].add(side)
    require(all(v=={0,1} for v in observed.values()),"partial transaction")
    ids=set(observed)
    require(ack<=ids,"acknowledged transaction lost")
    require(ids<=ack|possible and not ids&forbidden,"unexpected/uncommitted transaction visible")
    # Check secondary lookup after recovery, including uncertain and forbidden IDs.
    for tx in sorted(possible|forbidden|{min(ack),max(ack)}):
        actual=c.run(f"SELECT id FROM ledger WHERE txid = {tx} ORDER BY id;",True)
        expected=[str(2*tx),str(2*tx+1)] if tx in ids else []
        require(actual==expected,"index recovery mismatch")
    return len(ids),len(ids&possible)
def trial(binary,bindir,kind,n,cp,stage,delay_us,root):
    pg=None;c=None;recovered=None
    data=root/"rdb";data.mkdir()
    try:
        if kind=="pg":pg=Postgres(root,bindir);c=pg.start()
        else:c=rdb_client(binary,data,cp)
        if pg:
            for name in ("fsync","full_page_writes","synchronous_commit"):
                require(c.run("SHOW "+name+";",True)==["on"],name)
            c.run("SET default_transaction_isolation='repeatable read';")
        c.run("CREATE TABLE ledger (id BIGINT PRIMARY KEY, txid BIGINT NOT NULL, side INTEGER NOT NULL, amount BIGINT NOT NULL);")
        c.run("CREATE INDEX ledger_tx ON ledger (txid);")
        if pg:c.run("CHECKPOINT;")
        before=metrics(c,kind)
        ack=set();lat=[];checkpoint_lat=[]
        for tx in range(1,n+1):
            t=now();put(c,tx);commit(c,kind);ack.add(tx);lat.append(now()-t)
            if pg and cp and tx%cp==0:
                t=now();c.run("CHECKPOINT;");checkpoint_lat.append(now()-t)
        after=metrics(c,kind)
        pending=n+1;put(c,pending)
        possible=set();forbidden=set()
        if stage=="open":forbidden.add(pending)
        elif stage=="ack":commit(c,kind);ack.add(pending)
        else:
            possible.add(pending)
            # Do not consume a response. This transaction may or may not persist.
            c.p.stdin.write(b"COMMIT;\n");c.p.stdin.flush()
            if delay_us:time.sleep(delay_us/1e6)
        # No inspection or command between commit race and kill.
        if pg:
            pg.crash();c.abort()
            allocated=file_bytes(pg.data/"pg_wal")
        else:
            c.p.kill();c.p.wait(timeout=10);c.abort()
            allocated=(data/"data.rdb").stat().st_size
        c=None
        t=now()
        recovered=pg.start() if pg else rdb_client(binary,data,cp)
        require(recovered.run("SELECT id FROM ledger WHERE id = 2;",True)==["2"],"first recovered query")
        recovery_ns=now()-t
        total,uncertain=verify(recovered,ack,possible,forbidden)
        # Append a new durable transaction; check both the old and new states.
        new=n+2;put(recovered,new);commit(recovered,kind);ack.add(new)
        verify(recovered,ack,possible,forbidden)
        recovered.close();recovered=None
        row={"engine":kind,"confirmed_before_crash":len(ack)-1,"recovered_before_append":total,"unknown_submitted":len(possible),"unknown_recovered":uncertain,"lost_ack":0,"partial_tx":0,"stage":stage,"race_delay_us":delay_us,"checkpoint_interval":cp,"base_transactions":n,"recovery_first_query_ns":recovery_ns,"tx_p50_ns":percentile(lat,.5),"tx_p99_ns":percentile(lat,.99),"tx_mean_ns":statistics.mean(lat),"forced_pg_checkpoint_count":len(checkpoint_lat),"forced_pg_checkpoint_p99_ns":percentile(checkpoint_lat,.99) if checkpoint_lat else None,"allocated_file_bytes_at_crash":allocated}
        row.update({k:after[k]-before[k] for k in after})
        return row
    finally:
        if recovered:recovered.abort()
        if c:c.abort()
        if pg:pg.close()
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--rdb",required=True,type=P);p.add_argument("--pg-bin",required=True,type=P)
    p.add_argument("--out",required=True,type=P);p.add_argument("--data-dir",type=P);p.add_argument("--transactions",type=int,default=128)
    p.add_argument("--checkpoints",type=ints,default=[0,32]);p.add_argument("--trials",type=int,default=2);p.add_argument("--race-us",type=ints,default=[0,200,1000])
    a=p.parse_args()
    require(32<=a.transactions<=8000 and 1<=a.trials<=20 and a.checkpoints and a.race_us and all(0<=c<=a.transactions for c in a.checkpoints) and all(0<=d<=100000 for d in a.race_us),"invalid dimensions")
    require(not a.out.exists() or not any(a.out.iterdir()),"output not empty")
    a.out.mkdir(parents=True,exist_ok=True)
    env={"platform":platform.platform(),"affinity":sorted(os.sched_getaffinity(0)),"pg":subprocess.check_output([str(a.pg_bin.resolve()/"postgres"),"--version"],text=True).strip(),"commit":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),"transactions":a.transactions,"checkpoints":a.checkpoints,"race_us":a.race_us,"trials":a.trials,"scope":"process kill only, no power loss; PG recovery includes readiness polling and psql startup"}
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    rows=[]
    for repeat in range(a.trials):
        cases=[(kind,cp,stage,d) for kind in ("rdb","pg") for cp in a.checkpoints for stage,d in [("open",0),("ack",0)]+[("race",x) for x in a.race_us]]
        random.Random(20261214+repeat).shuffle(cases)
        for kind,cp,stage,d in cases:
            with tempfile.TemporaryDirectory(prefix="rc-",dir=a.data_dir) as directory:
                row=trial(a.rdb.resolve(),a.pg_bin.resolve(),kind,a.transactions,cp,stage,d,P(directory))
            row["trial"]=repeat;rows.append(row)
            fields=sorted(set().union(*(x.keys() for x in rows)))
            with (a.out/"raw.csv").open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
            print(f"CASE {kind} cp={cp} stage={stage} delay={d} ack={row['confirmed_before_crash']} unknown={row['unknown_recovered']}/{row['unknown_submitted']} recovery_ms={row['recovery_first_query_ns']/1e6:.3f} tx_p99_ms={row['tx_p99_ns']/1e6:.3f} wal={row['wal_bytes']}",flush=True)
    summary=[]
    for kind in ("rdb","pg"):
        for cp in a.checkpoints:
            group=[r for r in rows if r["engine"]==kind and r["checkpoint_interval"]==cp]
            s={"engine":kind,"checkpoint_interval":cp,"runs":len(group),"median_recovery_ms":statistics.median(r["recovery_first_query_ns"] for r in group)/1e6,"median_tx_p99_ms":statistics.median(r["tx_p99_ns"] for r in group)/1e6,"median_wal_bytes":statistics.median(r["wal_bytes"] for r in group),"confirmed":sum(r["confirmed_before_crash"] for r in group),"unknown_recovered":sum(r["unknown_recovered"] for r in group),"unknown_submitted":sum(r["unknown_submitted"] for r in group)}
            summary.append(s);print("SUMMARY "+json.dumps(s),flush=True)
    (a.out/"summary.json").write_text(json.dumps(summary,indent=2))
    print(f"PASS {len(rows)} process crashes, {sum(r['confirmed_before_crash'] for r in rows)} acknowledged transactions recovered, {sum(r['unknown_recovered'] for r in rows)}/{sum(r['unknown_submitted'] for r in rows)} uncertain committed, zero partial or lost acknowledged transactions; append verified",flush=True)
if __name__=="__main__":main()
