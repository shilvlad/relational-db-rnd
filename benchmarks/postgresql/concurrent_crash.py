#!/usr/bin/env python3
"""Crash with multiple concurrent SQL sessions, independent commit oracle."""
import argparse,csv,json,pathlib,random,socket,struct,subprocess,tempfile,time,platform,os,statistics
from threading import Barrier,Thread
from crash import Postgres,require,put,commit,verify,now,rdb_client,pg_lsn,ints
from run import Client,percentile
P=pathlib.Path
class SocketClient:
    def __init__(self,s):self.s=s;self.s.settimeout(30)
    def send(self,q):
        b=q.encode();self.s.sendall(struct.pack("=I",len(b))+b)
    def read(self,n):
        b=bytearray()
        while len(b)<n:
            x=self.s.recv(n-len(b));require(x,"socket EOF");b.extend(x)
        return bytes(b)
    def run(self,q,query=False):
        self.send(q);n=struct.unpack("=I",self.read(4))[0];require(0<n<=65536,"response size")
        s=self.read(n).decode();require(s[0]=="O",s);s=s[1:]
        if not query:return s
        lines=s.splitlines();require(lines[-1]==f"({len(lines)-2} rows)","result shape")
        return lines[1:-1]
    def abort(self):self.s.close()
class Rdb:
    def __init__(self,binary,data,cp,clients,wait):
        pairs=[socket.socketpair() for _ in range(clients)]
        try:
            self.proc=subprocess.Popen([str(binary),str(data),str(cp),"16",str(wait),*[str(b.fileno()) for a,b in pairs]],pass_fds=tuple(b.fileno() for a,b in pairs))
            self.clients=[SocketClient(a) for a,b in pairs]
        except BaseException:
            for a,b in pairs:a.close();b.close()
            raise
        finally:
            for a,b in pairs:b.close()
    def crash(self):
        require(self.proc.poll() is None,"RDB server already exited")
        self.proc.kill();self.proc.wait(timeout=10)
        require(self.proc.returncode==-9,"RDB kill status")
    def close(self):
        if self.proc.poll() is None:self.proc.kill();self.proc.wait(timeout=10)
        for c in self.clients:c.abort()
def run_parallel(clients,fn):
    gate=Barrier(len(clients),timeout=30)
    def task(i,c):
        gate.wait();return fn(i,c)
    results=[None]*len(clients);errors=[None]*len(clients)
    def worker(i,c):
        try:results[i]=task(i,c)
        except BaseException as e:errors[i]=e
    threads=[Thread(target=worker,args=(i,c)) for i,c in enumerate(clients)]
    for t in threads:t.start()
    for t in threads:t.join()
    for e in errors:
        if e is not None:raise e
    return results
def trial(a,kind,n,cp,stage,delay,root):
    data=root/"rdb";data.mkdir()
    pg=None;rdb=None;admin=None;workers=[];recovered=None
    try:
        if kind=="pg":
            pg=Postgres(root,a.pg_bin);admin=pg.start()
            workers=[Client(pg.args,"pg") for _ in range(n)]
            for c in [admin,*workers]:
                for setting in ("fsync","full_page_writes","synchronous_commit"):
                    require(c.run("SHOW "+setting+";",True)==["on"],setting)
                c.run("SET default_transaction_isolation='repeatable read';")
        else:
            rdb=Rdb(a.server,data,cp,n+1,a.wait_us);admin=rdb.clients[-1];workers=rdb.clients[:-1]
        admin.run("CREATE TABLE ledger (id BIGINT PRIMARY KEY, txid BIGINT NOT NULL, side INTEGER NOT NULL, amount BIGINT NOT NULL);")
        admin.run("CREATE INDEX ledger_tx ON ledger (txid);")
        if pg:admin.run("CHECKPOINT;")
        def baseline(i,c):
            ack=[];lat=[]
            for j in range(a.transactions):
                tx=1+i*a.transactions+j;t=now();put(c,tx);commit(c,kind);ack.append(tx);lat.append(now()-t)
            return ack,lat
        def metrics():
            return dict(zip(("wal_bytes","wal_syncs","checkpoint_bytes","checkpoints"),map(int,admin.run(".metrics").split()))) if rdb else {"wal_bytes":pg_lsn(admin)}
        before=metrics();t=now();out=run_parallel(workers,baseline);wall=now()-t;after=metrics()
        ack={tx for ids,_ in out for tx in ids};lat=[x for _,l in out for x in l]
        require(len(ack)==n*a.transactions,"baseline ack count")
        if pg and cp:admin.run("CHECKPOINT;")
        final_base=n*a.transactions+1
        # First barrier: every client has staged two inserts and has an open tx.
        run_parallel(workers,lambda i,c:put(c,final_base+i))
        # Second barrier: send COMMIT concurrently, but do not consume responses.
        # Mixed mode leaves half the sessions open, with COMMIT never submitted.
        racing=set(range(n)) if stage=="all" else set(range(0,n,2))
        def submit(i,c):
            if i not in racing:return
            if kind=="pg":c.p.stdin.write(b"COMMIT;\n");c.p.stdin.flush()
            else:c.send("COMMIT;")
        run_parallel(workers,submit)
        if delay:time.sleep(delay/1e6)
        # Client-side race model: replies may be buffered but not read.
        if pg:pg.crash()
        else:rdb.crash()
        for c in [admin,*workers]:c.abort()
        admin=None;workers=[]
        possible={final_base+i for i in racing};forbidden={final_base+i for i in range(n) if i not in racing}
        t=now();recovered=pg.start() if pg else rdb_client(a.rdb,data,cp)
        require(recovered.run("SELECT id FROM ledger WHERE id = 2;",True)==["2"],"first query")
        recovery=now()-t
        total,uncertain=verify(recovered,ack,possible,forbidden)
        new=final_base+n;put(recovered,new);commit(recovered,kind)
        verify(recovered,ack|{new},possible,forbidden)
        # The sequential oracle checks boundary IDs plus every pending ID.
        # Also compare all visible secondary index entries through an indexed range.
        if pg:recovered.run("SET enable_seqscan=off;")
        q="SELECT id, txid FROM ledger WHERE txid >= 1 ORDER BY txid, id;"
        expected=recovered.run("SELECT id, txid FROM ledger ORDER BY id;",True)
        plan=recovered.run("EXPLAIN "+q,True) if pg else None
        if pg:require(any("ledger_tx" in line for line in plan),"PG did not use secondary index")
        require(recovered.run(q,True)==expected,"full index range oracle")
        recovered.close();recovered=None
        row={"engine":kind,"clients":n,"checkpoint":cp,"stage":stage,"delay_us":delay,"ack":len(ack),"unknown":len(possible),"unknown_recovered":uncertain,"open":len(forbidden),"recovered":total,"recovery_ns":recovery,"baseline_wall_ns":wall,"baseline_tps":len(ack)*1e9/wall,"baseline_p99_ns":percentile(lat,.99)}
        row.update({k:after[k]-before[k] for k in after})
        return row
    finally:
        if recovered:recovered.abort()
        if rdb:rdb.close()
        if pg:
            for c in workers:c.abort()
            if admin:admin.abort()
            pg.close()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("rdb","server","pg-bin","out"):p.add_argument("--"+name,required=True,type=P)
    p.add_argument("--data-dir",type=P);p.add_argument("--clients",type=ints,default=[4,8]);p.add_argument("--transactions",type=int,default=32)
    p.add_argument("--checkpoints",type=ints,default=[0,32]);p.add_argument("--race-us",type=ints,default=[0,200]);p.add_argument("--wait-us",type=int,default=100)
    p.add_argument("--trials",type=int,default=2);a=p.parse_args()
    require(a.clients and all(2<=n<=32 for n in a.clients) and 1<=a.transactions and 4*(max(a.clients)*(a.transactions+1)+1)+4<65536 and 1<=a.trials<=20 and a.checkpoints and a.race_us and all(0<=c<=65536 for c in a.checkpoints) and all(0<=d<=100000 for d in a.race_us) and 0<=a.wait_us<=1000000,"bounds")
    for k in ("rdb","server","pg_bin"):setattr(a,k,getattr(a,k).resolve())
    require(not a.out.exists() or not any(a.out.iterdir()),"output not empty");a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()}
    env.update(platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),commit=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),pg_version=subprocess.check_output([str(a.pg_bin/"postgres"),"--version"],text=True).strip())
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    rows=[]
    for repeat in range(a.trials):
        cases=[(kind,n,cp,stage,d) for kind in ("rdb","pg") for n in a.clients for cp in a.checkpoints for stage in ("all","mixed") for d in a.race_us]
        random.Random(20261214+repeat).shuffle(cases)
        for kind,n,cp,stage,d in cases:
            with tempfile.TemporaryDirectory(prefix="rcc-",dir=a.data_dir) as root:r=trial(a,kind,n,cp,stage,d,P(root))
            r["trial"]=repeat;rows.append(r)
            with (a.out/"raw.csv").open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=sorted(set().union(*(x.keys() for x in rows))));w.writeheader();w.writerows(rows)
            print(f"CASE {kind} clients={n} cp={cp} {stage} delay={d} ack={r['ack']} unknown={r['unknown_recovered']}/{r['unknown']} open={r['open']} recovery_ms={r['recovery_ns']/1e6:.3f}",flush=True)
    summary=[]
    for kind in ("rdb","pg"):
        group=[r for r in rows if r["engine"]==kind]
        s={"engine":kind,"runs":len(group),"ack":sum(r["ack"] for r in group),"unknown":sum(r["unknown"] for r in group),"unknown_recovered":sum(r["unknown_recovered"] for r in group),"open":sum(r["open"] for r in group),"median_recovery_ms":statistics.median(r["recovery_ns"] for r in group)/1e6}
        summary.append(s);print("SUMMARY "+json.dumps(s),flush=True)
    (a.out/"summary.json").write_text(json.dumps(summary,indent=2))
    print(f"PASS {len(rows)} crashes, {sum(r['ack'] for r in rows)} acknowledged transactions, {sum(r['unknown_recovered'] for r in rows)}/{sum(r['unknown'] for r in rows)} uncertain recovered, {sum(r['open'] for r in rows)} open excluded, no partial transactions, append and index range verified",flush=True)
if __name__=="__main__":main()
