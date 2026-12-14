#!/usr/bin/env python3
"""Verify readers cannot observe partial installation before LSN publication."""
import os,pathlib,selectors,subprocess,sys,tempfile,time
def line(p,expected):
    with selectors.DefaultSelector() as sel:
        sel.register(p.stdout,selectors.EVENT_READ)
        data=b"";end=time.monotonic()+15
        while not data.endswith(b"\n"):
            remaining=end-time.monotonic()
            if remaining<=0 or not sel.select(remaining):raise RuntimeError("timeout "+expected)
            b=os.read(p.stdout.fileno(),1)
            if not b:raise RuntimeError("unexpected EOF "+expected)
            data+=b
            if len(data)>4096:raise RuntimeError("unexpected output")
        assert data.decode().strip()==expected,data
def main():
    binary=str(pathlib.Path(sys.argv[1]).resolve())
    env=os.environ.copy();env.pop("RDB_FAULT",None)
    for layout in ("hash","partition"):
        with tempfile.TemporaryDirectory(prefix="publish-probe-") as d:
            subprocess.run([binary,d,"seed",layout],check=True,timeout=20,env=env)
            p=subprocess.Popen([binary,d,"pause",layout],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env|{"RDB_FAULT":"install-partial"})
            try:
                line(p,"FAULT install-partial")
                p.stdin.write(b"r");p.stdin.flush()
                line(p,"SNAPSHOT_OK")
                assert p.poll() is None
            finally:
                if p.poll() is None:p.kill()
                _,err=p.communicate(timeout=10)
                if err:print(err.decode(),file=sys.stderr)
            assert p.returncode==-9
            subprocess.run([binary,d,"recover",layout],check=True,timeout=20,env=env)
            print("PASS "+layout+": old and fresh snapshots before publication, atomic durable recovery and append",flush=True)
if __name__=="__main__":main()
