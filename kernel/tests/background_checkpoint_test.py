#!/usr/bin/env python3
"""Crash an asynchronous checkpoint with two durable suffix frames."""
import os
import pathlib
import select
import struct
import subprocess
import sys
import tempfile
import time
from crash_test import decode

def check(ok, text):
    if not ok: raise RuntimeError(text)

def read_line(p, timeout=20):
    end=time.monotonic()+timeout
    out=bytearray()
    while len(out)<65536:
        left=end-time.monotonic()
        check(left>0 and select.select([p.stdout],[],[],left)[0],"checkpoint probe timeout")
        b=os.read(p.stdout.fileno(),1)
        check(b,"unexpected EOF")
        if b==b"\n":return out.decode()
        out+=b
    raise RuntimeError("line too long")

def run(binary, db, sql):
    env=os.environ.copy()
    for key in ("RDB_FAULT","RDB_CHECKPOINT_TEST_GATE"):env.pop(key,None)
    p=subprocess.run([binary,str(db),"--checkpoint-every","0"],input=sql,text=True,capture_output=True,env=env,timeout=20)
    check(p.returncode==0,p.stdout+p.stderr)
    return p.stdout

def test(binary, root, stage):
    db=root/"db";db.mkdir(parents=True)
    run(binary,db,"CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT);\nINSERT INTO t VALUES (1, 10);\nCREATE INDEX tn ON t (n);\n")
    env=os.environ.copy();env.pop("RDB_FAULT",None);env.pop("RDB_CHECKPOINT_TEST_GATE",None)
    gate=root/"release"
    if stage!="checkpoint-synced":env["RDB_CHECKPOINT_TEST_GATE"]=str(gate)
    if stage!="normal":env["RDB_FAULT"]=stage
    with tempfile.TemporaryFile() as err:
        p=subprocess.Popen([binary,str(db),"--checkpoint-every","1","--background-checkpoint","1","--profile-commits","1","--gc","dirty","--idle-gc-ms","5"],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=err,env=env,bufsize=0)
        def send(s):p.stdin.write((s+"\n").encode());p.stdin.flush()
        def expect(text):
            line=read_line(p)
            check(line==text,f"expected {text}, got {line}")
        try:
            send("UPDATE t SET n = 20 WHERE id = 1;")
            # Image writer can announce the gate before CLI prints UPDATE.
            first,second=read_line(p),read_line(p)
            marker="FAULT checkpoint-synced" if stage=="checkpoint-synced" else "CHECKPOINT GATE"
            check({first,second}=={"UPDATE 1",marker},"capture gate")
            send("INSERT INTO t VALUES (2, 30);");expect("INSERT 1")
            send("DELETE FROM t WHERE id = 1;");expect("DELETE 1")
            check(decode(db/"data.rdb")[0]==6,"durable suffix before publication")
            if stage!="checkpoint-synced":
                gate.touch()
                if stage!="normal":expect("FAULT "+stage)
                else:
                    # Wait for the first installed image; next checkpoint
                    # may also complete (the gate stays open).
                    deadline=time.monotonic()+15
                    while True:
                        base=struct.unpack_from("<Q",(db/"data.rdb").read_bytes(),8)[0]
                        if base>=4:break
                        check(time.monotonic()<deadline,"checkpoint did not install")
                        time.sleep(.005)
            if stage=="normal":
                p.stdin.close();p.wait(timeout=20);check(p.returncode==0,"normal shutdown")
            else:
                p.kill();p.wait(timeout=10);check(p.returncode==-9,"SIGKILL")
        except Exception:
            err.seek(0);print(err.read().decode(errors="replace"),file=sys.stderr);raise
        finally:
            if p.poll() is None:p.kill();p.wait(timeout=10)
            if not p.stdin.closed:p.stdin.close()
            p.stdout.close()
    lsn,values,tail=decode(db/"data.rdb")
    check(lsn==6 and tail==0 and set(k for k in values if k.startswith(b"r:"))=={b"r:t:2"},"exact recovered key set")
    check(len([k for k in values if k.startswith(b"y:")])==1,"index key set")
    if stage in ("checkpoint-renamed","checkpoint-dir-synced"):
        check(struct.unpack_from("<Q",(db/"data.rdb").read_bytes(),8)[0]==4,"published image base plus two suffix frames")
    output=run(binary,db,"SELECT id,n FROM t ORDER BY id;\nSELECT id FROM t WHERE n = 30;\nINSERT INTO t VALUES (3, 40);\nSELECT COUNT(*) FROM t;\n")
    check("id\tn\n2\t30\n(1 rows)" in output and "id\n2\n(1 rows)" in output and "count\n2\n(1 rows)" in output,"reopen SQL/index/append")
    check(decode(db/"data.rdb")[0]==7,"append LSN")
    print("PASS "+stage+" durable suffix, recovery, indexed read, append",flush=True)

if __name__=="__main__":
    binary=str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="rdb-cp-") as directory:
        for stage in ("checkpoint-synced","checkpoint-tail-written","checkpoint-tail-synced","checkpoint-renamed","checkpoint-dir-synced","normal"):
            test(binary,pathlib.Path(directory)/stage,stage)
    print("PASS 6 background checkpoint scenarios")
