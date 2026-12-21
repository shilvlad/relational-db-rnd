#!/usr/bin/env python3
"""Same TCP transport and libpq simple or prepared queries; exact SQL and restart oracle."""
import argparse
import csv
import ctypes as C
import ctypes.util
import json
import os
import pathlib
import platform
import re
import selectors
import statistics
import subprocess
import tempfile
import time
import uuid
from run import cases, fixture, operation, pg_init, percentile, rows_text, snapshot

P = pathlib.Path

class LibPQ:
    def __init__(self):
        self.lib = C.CDLL(ctypes.util.find_library("pq") or "libpq.so.5")
        def fn(name, ret, *args):
            f = getattr(self.lib, name)
            f.restype, f.argtypes = ret, args
            return f
        ptr, txt, integer = C.c_void_p, C.c_char_p, C.c_int
        self.connect = fn("PQconnectdbParams", ptr, C.POINTER(txt), C.POINTER(txt), integer)
        self.status = fn("PQstatus", integer, ptr)
        self.error = fn("PQerrorMessage", txt, ptr)
        self.finish = fn("PQfinish", None, ptr)
        self.exec = fn("PQexec", ptr, ptr, txt)
        self.prepare = fn("PQprepare", ptr, ptr, txt, txt, integer, C.POINTER(C.c_uint32))
        self.exec_prepared = fn("PQexecPrepared", ptr, ptr, txt, integer, C.POINTER(txt), C.POINTER(integer), C.POINTER(integer), integer)
        self.result_status = fn("PQresultStatus", integer, ptr)
        self.result_error = fn("PQresultErrorMessage", txt, ptr)
        self.clear = fn("PQclear", None, ptr)
        self.ntuples = fn("PQntuples", integer, ptr)
        self.nfields = fn("PQnfields", integer, ptr)
        self.isnull = fn("PQgetisnull", integer, ptr, integer, integer)
        self.length = fn("PQgetlength", integer, ptr, integer, integer)
        self.value = fn("PQgetvalue", ptr, ptr, integer, integer)
        self.tag = fn("PQcmdStatus", txt, ptr)
        self.version = fn("PQlibVersion", integer)

class Client:
    def __init__(self, pq, kind, port):
        self.pq, self.kind, self.tag = pq, kind, ""
        self.prepared = {}
        # Explicit local TCP on both sides. No PG service/hostaddr overrides.
        opts = {"host": "127.0.0.1", "hostaddr": "127.0.0.1", "port": str(port),
                "sslmode": "disable", "gssencmode": "disable", "connect_timeout": "10",
                "client_encoding": "UTF8"}
        if kind == "rdb":
            opts.update(user="bench", dbname="bench", password="")
        keys = (C.c_char_p * (len(opts)+1))(*(k.encode() for k in opts), None)
        vals = (C.c_char_p * (len(opts)+1))(*(v.encode() for v in opts.values()), None)
        self.conn = pq.connect(keys, vals, 0)
        if not self.conn or pq.status(self.conn) != 0:
            msg = pq.error(self.conn).decode(errors="replace") if self.conn else "allocation failure"
            self.close()
            raise RuntimeError(msg)

    def close(self):
        if self.conn:
            self.pq.finish(self.conn)
            self.conn = None

    def run(self, sql, query=False):
        return self.collect(self.pq.exec(self.conn,sql.encode()),query,sql)

    def prepare_generated(self, sql):
        # Only called with the benchmark's fixed numeric-only SQL generators
        # (not user SQL). Each numeric literal becomes a typed parameter.
        values=[]
        def replace(m):
            values.append(m.group().encode())
            return "$"+str(len(values))
        template=re.sub(r"(?<![A-Za-z0-9_])-?\d+(?![A-Za-z0-9_])",replace,sql)
        if template not in self.prepared:
            name=f"bench_{len(self.prepared)}".encode()
            self.collect(self.pq.prepare(self.conn,name,template.encode(),0,None),False,template)
            self.prepared[template]=name
        return self.prepared[template],values

    def run_prepared(self, spec, query=False):
        name,values=spec
        args=(C.c_char_p*len(values))(*values) if values else None
        r=self.pq.exec_prepared(self.conn,name,len(values),args,None,None,0)
        return self.collect(r,query,name.decode())

    def collect(self, r, query, sql):
        pq = self.pq
        if not r:
            raise RuntimeError(pq.error(self.conn).decode(errors="replace"))
        try:
            status = pq.result_status(r)
            if status != (2 if query else 1):
                raise RuntimeError(f"{self.kind}: {pq.result_error(r).decode(errors='replace')} SQL={sql}")
            self.tag = pq.tag(r).decode()
            return ["\t".join("NULL" if pq.isnull(r,i,j) else
                              C.string_at(pq.value(r,i,j),pq.length(r,i,j)).decode()
                              for j in range(pq.nfields(r))) for i in range(pq.ntuples(r))]
        finally:
            pq.clear(r)

class Server:
    def __init__(self, binary, path, checkpoint, plan_cache=True):
        self.log = tempfile.TemporaryFile()
        self.process = subprocess.Popen([str(binary), str(path), "--port", "0", "--clients", "4",
                                         "--checkpoint-every", str(checkpoint), "--prepared-plan-cache", str(int(plan_cache))],
                                        stdout=subprocess.PIPE, stderr=self.log)
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(self.process.stdout,selectors.EVENT_READ)
                if not sel.select(15):
                    raise RuntimeError("RDB server startup timeout")
                line = self.process.stdout.readline().decode().strip()
            prefix = "RDB experimental trust-only server on 127.0.0.1:"
            if not line.startswith(prefix):
                raise RuntimeError("RDB startup failed: "+line)
            self.port = int(line[len(prefix):])
        except BaseException:
            self.close()
            raise

    def close(self):
        p = self.process
        try:
            if p.poll() is None:
                p.terminate()
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                raise
            if p.returncode != 0:
                self.log.seek(0)
                raise RuntimeError("RDB failure: "+self.log.read().decode(errors="replace"))
        finally:
            p.stdout.close()
            self.log.close()

def load_fixture(c, accounts, orders):
    c.run("CREATE TABLE accounts (id BIGINT PRIMARY KEY, bucket INTEGER NOT NULL, balance BIGINT NOT NULL);")
    c.run("CREATE TABLE orders (id BIGINT PRIMARY KEY, account_id BIGINT NOT NULL, amount BIGINT NOT NULL);")
    for t, vals in (("accounts",accounts),("orders",orders)):
        items = list(vals.items())
        for i in range(0,len(items),128):
            batch = items[i:i+128]
            c.run(f"INSERT INTO {t} VALUES "+",".join(f"({k},{a},{b})" for k,(a,b) in batch)+";")
            assert c.tag == f"INSERT 0 {len(batch)}",c.tag
    c.run("CREATE INDEX accounts_bucket_balance ON accounts (bucket, balance);")
    c.run("CREATE INDEX orders_account ON orders (account_id);")
    if c.kind == "pg":
        c.run("ANALYZE;")

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rdb-server",type=P,required=True)
    p.add_argument("--pg-port",type=int,default=int(os.environ.get("PGPORT","55432")))
    p.add_argument("--rows",type=int,default=512)
    p.add_argument("--ops",type=int,default=100)
    p.add_argument("--batch-rows",type=int,default=16)
    p.add_argument("--trials",type=int,default=3)
    p.add_argument("--prepared",action="store_true",help="PQprepare outside timer; same PQexecPrepared for both engines")
    p.add_argument("--cache-ablation",action="store_true",help="compare RDB cached vs generic prepared on identical traces, no PG required")
    p.add_argument("--seed",type=int,default=12345)
    p.add_argument("--checkpoint-every",type=int,default=256)
    p.add_argument("--out",type=P,required=True)
    p.add_argument("--data-dir",type=P,default=None)
    a=p.parse_args()
    if not (32<=a.rows<=10000 and 1<=a.ops<=2000 and 1<=a.batch_rows<=128 and
            5*a.rows+2*a.ops*(1+a.batch_rows)+8<=65536 and 1<=a.trials<=30 and
            1<=a.pg_port<=65535 and 0<=a.checkpoint_every<=1000000000):
        p.error("invalid limits or RDB live-key cap")
    if a.cache_ablation:a.prepared=True
    if a.prepared and a.batch_rows*3>256:p.error("prepared batch supports <=85 rows (256 parameters)")
    a.out.mkdir(parents=True,exist_ok=True)
    pq=LibPQ()
    raw=[]
    variants=("rdb-cache","rdb-generic") if a.cache_ablation else ("rdb","pg")
    labels=variants if a.cache_ablation else ("RDB","PG")
    meta={"interfaces":("identical libpq PQprepare/PQexecPrepared, protocol v3 extended query" if a.prepared else "identical libpq PQexec, protocol v3 simple query")+", IPv4 loopback TCP, no TLS",
          "libpq_version":pq.version(),"platform":platform.platform(),"cpu_count":os.cpu_count(),
          "affinity":sorted(os.sched_getaffinity(0)),"rows":a.rows,"ops":a.ops,
          "batch_rows":a.batch_rows,"trials":a.trials,"seed":a.seed,
          "rdb_checkpoint_every":a.checkpoint_every,"variants":variants,"cache_ablation":a.cache_ablation,"pg_port":a.pg_port,"pg_settings":[]}
    try:meta["commit"]=subprocess.check_output(["git","rev-parse","HEAD"],text=True,stderr=subprocess.DEVNULL).strip()
    except (OSError,subprocess.CalledProcessError):meta["commit"]="unavailable"
    for trial in range(a.trials):
        trace=list(cases(a.rows,a.ops,a.seed+trial))
        for variant in (variants if trial%2==0 else variants[::-1]):
            kind="pg" if variant=="pg" else "rdb"
            cache=variant!="rdb-generic"
            accounts,orders=fixture(a.rows)
            schema="rdb_wire_"+uuid.uuid4().hex
            with tempfile.TemporaryDirectory(prefix="rdb-wire-bench-",dir=a.data_dir) as d:
                server=c=None
                created=False
                try:
                    if kind=="rdb":server=Server(a.rdb_server.resolve(),d,a.checkpoint_every,cache)
                    c=Client(pq,kind,server.port if server else a.pg_port)
                    if kind=="pg":
                        # Only unique schema created below is eligible for cleanup.
                        settings=pg_init(c,schema)
                        created=True
                        meta["pg_settings"].append({"trial":trial,**settings})
                    load_fixture(c,accounts,orders)
                    snapshot(c,accounts,orders)
                    for k in range(1,33):c.run(f"SELECT id,balance FROM accounts WHERE id = {k};",True)
                    for name,i,k,b,v,k2 in trace:
                        stmts,expected,apply=operation(name,i,k,b,v,k2,a.rows,accounts,orders)
                        specs=[c.prepare_generated(sql) for sql,_ in stmts] if a.prepared else None
                        start=time.perf_counter_ns()
                        for j,(sql,query) in enumerate(stmts):
                            result=c.run_prepared(specs[j],query) if specs is not None else c.run(sql,query)
                            if sql.startswith("INSERT "):assert c.tag=="INSERT 0 1",c.tag
                            if sql.startswith("UPDATE "):assert c.tag=="UPDATE 1",c.tag
                        elapsed=time.perf_counter_ns()-start
                        if expected is not None and result!=expected:
                            raise RuntimeError(f"{kind}/{name}: oracle mismatch")
                        if apply:apply()
                        raw.append(dict(engine=variant,trial=trial,workload=name,operation=i,rows_written=2 if name=="durable" else int(apply is not None),latency_ns=elapsed))
                    for i in range(a.ops):
                        batch={a.rows+a.ops+i*a.batch_rows+j+1:((i+j)%32,(i*17+j)%10000) for j in range(a.batch_rows)}
                        sql="INSERT INTO accounts VALUES "+",".join(f"({k},{v[0]},{v[1]})" for k,v in batch.items())+";"
                        spec=c.prepare_generated(sql) if a.prepared else None
                        start=time.perf_counter_ns()
                        if spec is not None:c.run_prepared(spec)
                        else:c.run(sql)
                        elapsed=time.perf_counter_ns()-start
                        assert c.tag==f"INSERT 0 {a.batch_rows}",c.tag
                        accounts.update(batch)
                        raw.append(dict(engine=variant,trial=trial,workload="batch_insert",operation=i,rows_written=a.batch_rows,latency_ns=elapsed))
                    snapshot(c,accounts,orders)
                    if server:
                        c.close();c=None
                        server.close();server=None
                        server=Server(a.rdb_server.resolve(),d,a.checkpoint_every,cache)
                        c=Client(pq,kind,server.port)
                        snapshot(c,accounts,orders)
                finally:
                    try:
                        if c:
                            try:
                                if created:c.run(f"DROP SCHEMA {schema} CASCADE;")
                            finally:c.close()
                    finally:
                        if server:server.close()
            print(f"PASS {variant} trial={trial} exact oracle, tags and final state",flush=True)
    summary=[]
    for name in dict.fromkeys(r["workload"] for r in raw):
        for kind in variants:
            for trial in range(a.trials):
                subset=[r for r in raw if r["engine"]==kind and r["trial"]==trial and r["workload"]==name]
                values=[r["latency_ns"] for r in subset];elapsed=sum(values)
                summary.append(dict(engine=kind,trial=trial,workload=name,operations=len(values),
                    ops_sec=len(values)*1e9/elapsed,rows_written_sec=sum(r["rows_written"] for r in subset)*1e9/elapsed,
                    p50_ns=percentile(values,.5),p95_ns=percentile(values,.95),p99_ns=percentile(values,.99)))
        rates=[statistics.median(r["ops_sec"] for r in summary if r["workload"]==name and r["engine"]==k) for k in variants]
        print(f"CASE {name} {labels[0]}={rates[0]:.1f} {labels[1]}={rates[1]:.1f} ratio={rates[0]/rates[1]:.3f}",flush=True)
    for name,rows in [("raw",raw),("summary",summary)]:
        with (a.out/(name+".csv")).open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    (a.out/"environment.json").write_text(json.dumps(meta,indent=2))
    print(f"PASS {len(raw)} measured operations (batch_insert counts statements, not rows; mode={'prepared' if a.prepared else 'simple'})")
if __name__=="__main__":main()
