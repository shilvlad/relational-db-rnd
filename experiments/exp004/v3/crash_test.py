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
    assert (magic,version,initial)==(0x33424452,3,INITIAL) and 1<=keys<=65536
    size=36+8*keys
    assert len(data)>=size and struct.unpack_from("<I",data,size-4)[0]==crc(data[:size-4])
    vals=list(struct.unpack_from(f"<{keys}Q",data,32))
    lsn=base;off=size
    while len(data)-off>=24:
        m,v,t,n,c=struct.unpack_from("<IIQII",data,off)
        assert (m,v,t,c)==(0x33584e54,3,lsn+1,crc(data[off:off+20])) and 1<=n<=keys
        end=off+28+16*n
        if end>len(data):break
        assert struct.unpack_from("<I",data,end-4)[0]==crc(data[off:end-4])
        writes=[struct.unpack_from("<QQ",data,off+24+16*i) for i in range(n)]
        assert all(k<keys for k,_ in writes) and all(writes[i][0]<writes[i+1][0] for i in range(n-1))
        for k,value in writes:vals[k]=value
        lsn=t;off=end
    return (lsn,base,len(data)-off,*vals)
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
        second=subprocess.run([str(binary),"bench",str(d),"8","1","0","16","4","0","1","0","8","7"],capture_output=True,timeout=10)
        assert second.returncode!=0 and b"database lock" in second.stderr
    finally:
        sel.close()
        if p.poll() is None:p.kill()
        p.communicate(timeout=10)
    assert p.returncode==-9
    lines=data[:data.rfind(b"\n")+1].decode().splitlines()
    acks=[int(x.split()[1]) for x in lines if x.startswith("ACK ")]
    lsn,base,tail,*vals=recover(binary,d)
    assert lsn>=max(acks,default=0) and vals==[INITIAL+lsn if k in (0,2,4,7) else INITIAL for k in range(8)]
    if stage in ("before-wal","partial-wal"):assert lsn==0
    if stage=="partial-wal":assert tail==17
    if stage in ("wal-synced","published"):assert lsn==1
    if stage and stage.startswith("checkpoint"):assert lsn==8
    # Recovery opens and truncates only an incomplete tail, continues LSN.
    result=subprocess.check_output([str(binary),"bench",str(d),"8","1","0","16","4","0","1","0","8","7"],text=True,timeout=15)
    assert int(result.split(",")[0])==15
    assert recover(binary,d)[0]==lsn+15 and recover(binary,d)[2]==0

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
        subprocess.run([str(binary),"bench",str(d),"8","1","0","16","4","0","1","0","0","7"],check=True,capture_output=True,timeout=15)
        path=d/"data.rdb";original=path.read_bytes()
        for off in (0,16,32,99,100,116,124,160,len(original)-1):
            b=bytearray(original);b[off]^=1;path.write_bytes(b)
            p=subprocess.run([str(binary),"recover",str(d)],capture_output=True,timeout=10)
            assert p.returncode!=0 and not p.stdout
        path.write_bytes(original);assert recover(binary,d)[0]==15
        # Exhaustive cut within first variable-size record; no partial write set.
        base_size=100;first_end=base_size+28+16*4
        for cut in range(base_size,first_end+1):
            path.write_bytes(original[:cut])
            res=recover(binary,d)
            assert res[0]==int(cut==first_end)
            if cut<first_end:assert all(v==INITIAL for v in res[3:])
        # Full header with a corrupted count must not be interpreted as a torn tail.
        b=bytearray(original);b[116]^=1;path.write_bytes(b)
        p=subprocess.run([str(binary),"recover",str(d)],capture_output=True,timeout=10)
        assert p.returncode!=0
        # CRC-valid duplicate key in a complete frame.
        b=bytearray(original);b[140:148]=b[124:132]
        b[first_end-4:first_end]=struct.pack("<I",crc(b[base_size:first_end-4]))
        path.write_bytes(b)
        p=subprocess.run([str(binary),"recover",str(d)],capture_output=True,timeout=10)
        assert p.returncode!=0
        path.write_bytes(original)
        print("PASS 93 frame-prefix cuts, invalid count and CRC-valid duplicate key")
        print("PASS integrated crash recovery: 9 fault points, live SIGKILL, exclusive lock, 10 restart/appends, injected fsync failure, 9 corruptions")
if __name__=="__main__":
    import sys
    main(sys.argv[1])
