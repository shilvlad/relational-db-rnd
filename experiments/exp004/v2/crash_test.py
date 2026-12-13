#!/usr/bin/env python3
"""Independent on-disk oracle, crash boundaries and restart checks."""
import os,pathlib,selectors,struct,subprocess,tempfile,time
P=pathlib.Path
INITIAL=1000000000
def crc(data):
    c=0xffffffff
    for b in data:
        c^=b
        for _ in range(8):c=(c>>1)^(0x82f63b78 if c&1 else 0)
    return c^0xffffffff
def decode(path):
    data=path.read_bytes()
    magic,version,keys,base,initial=struct.unpack_from("<IIQQQ",data)
    assert (magic,version,initial)==(0x32424452,2,INITIAL) and 2<=keys<=65536 and keys%2==0
    size=36+8*keys
    assert len(data)>=size and struct.unpack_from("<I",data,size-4)[0]==crc(data[:size-4])
    vals=list(struct.unpack_from(f"<{keys}Q",data,32))
    lsn=base
    assert all(vals[k]+vals[k+1]==2*initial for k in range(0,keys,2))
    n,tail=divmod(len(data)-size,64)
    for i in range(n):
        rec=data[size+i*64:size+(i+1)*64]
        m,v,t,a,av,b,bv,z,z2,c=struct.unpack("<IIQQQQQQII",rec)
        assert (m,v,t,z,z2,c)==(0x32584e54,2,lsn+1,0,0,crc(rec[:60]))
        assert a<keys and b<keys and a^1==b and av==vals[a]-1 and bv==vals[b]+1
        vals[a]=av;vals[b]=bv;lsn=t
    return (lsn,base,tail,*vals)
def recover(binary,d):
    actual=tuple(map(int,subprocess.check_output([str(binary),"recover",str(d)],text=True,timeout=10).split(",")))
    assert actual==decode(d/"data.rdb"),actual
    return actual
def run_crash(binary,d,stage,cp=8):
    env=os.environ.copy()
    if stage:env["RDB_FAULT"]=stage
    else:env.pop("RDB_FAULT",None)
    p=subprocess.Popen([str(binary),"live",str(d),str(cp)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
    sel=selectors.DefaultSelector();sel.register(p.stdout,selectors.EVENT_READ)
    data=b"";end=time.monotonic()+15
    marker=f"FAULT {stage}\n".encode() if stage else None
    try:
        while not (marker in data if marker else data.count(b"\n")>=24):
            left=end-time.monotonic()
            if left<=0 or not sel.select(left):raise RuntimeError("crash timeout "+str(stage))
            chunk=os.read(p.stdout.fileno(),4096)
            if not chunk:raise RuntimeError(p.stderr.read().decode())
            data+=chunk
        # A concurrent writable open must be rejected.
        second=subprocess.run([str(binary),"bench",str(d),"4","1","0","16","1","0","1","0","8","7"],capture_output=True,timeout=10)
        assert second.returncode!=0 and b"database lock" in second.stderr
    finally:
        sel.close()
        if p.poll() is None:p.kill()
        p.communicate(timeout=10)
    assert p.returncode==-9
    lines=data[:data.rfind(b"\n")+1].decode().splitlines()
    acks=[int(x.split()[1]) for x in lines if x.startswith("ACK ")]
    lsn,base,tail,a,b,c,e=recover(binary,d)
    assert lsn>=max(acks,default=0) and (a,b,c,e)==(INITIAL-lsn,INITIAL+lsn,INITIAL,INITIAL)
    if stage in ("before-wal","partial-wal"):assert lsn==0
    if stage=="partial-wal":assert tail==17
    if stage in ("wal-synced","published"):assert lsn==1
    if stage and stage.startswith("checkpoint"):assert lsn==8
    # Recovery opens and truncates only an incomplete tail, continues LSN.
    result=subprocess.check_output([str(binary),"bench",str(d),"4","1","0","16","1","0","1","0","8","7"],text=True,timeout=15)
    assert int(result.split(",")[0])==16
    assert recover(binary,d)[0]==lsn+16 and recover(binary,d)[2]==0

def main(binary):
    binary=P(binary).resolve()
    with tempfile.TemporaryDirectory() as td:
        root=P(td)
        stages=("before-wal","partial-wal","wal-written","wal-synced","published","checkpoint-written","checkpoint-synced","checkpoint-renamed","checkpoint-dir-synced")
        for stage in stages+(None,):
            d=root/(stage or "live");d.mkdir();run_crash(binary,d,stage)
        d=root/"sync-error";d.mkdir()
        p=subprocess.run([str(binary),"live",str(d),"8"],capture_output=True,env=os.environ|{"RDB_FAULT":"sync-error"},timeout=15)
        assert p.returncode!=0 and b"ACK " not in p.stdout and b"injected fsync" in p.stderr
        assert recover(binary,d)[0] in (0,1)
        # Use a valid base image and at least one complete suffix record.
        d=root/"corruption";d.mkdir()
        subprocess.run([str(binary),"bench",str(d),"4","1","0","16","1","0","1","0","0","7"],check=True,capture_output=True,timeout=15)
        path=d/"data.rdb";original=path.read_bytes()
        for off in (0,16,32,67,68,76,108,131,len(original)-1):
            b=bytearray(original);b[off]^=1;path.write_bytes(b)
            p=subprocess.run([str(binary),"recover",str(d)],capture_output=True,timeout=10)
            assert p.returncode!=0 and not p.stdout
        path.write_bytes(original);assert recover(binary,d)[0]==16
        print("PASS integrated crash recovery: 9 fault points, live SIGKILL, exclusive lock, 10 restart/appends, injected fsync failure, 9 corruptions")
if __name__=="__main__":
    import sys
    main(sys.argv[1])
