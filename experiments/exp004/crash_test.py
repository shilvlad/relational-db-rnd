#!/usr/bin/env python3
"""Crash/recovery checks, with independent binary decoder and CRC."""
import pathlib, os, selectors, struct, subprocess, time, tempfile
P=pathlib.Path
MASK=(1<<64)-1
def crc(data):
    c=0xffffffff
    for b in data:
        c^=b
        for _ in range(8):c=(c>>1)^(0x82f63b78 if c&1 else 0)
    return c^0xffffffff
def decode(path):
    data=path.read_bytes()
    magic,version,keys,initial,reserved,check=struct.unpack("<IIQQII",data[:32])
    assert (magic,version,initial,reserved)==(0x314c4157,1,1000000000,0) and check==crc(data[:28])
    vals=[initial]*keys;seen={};count=(len(data)-32)//48
    for i in range(count):
        r=data[32+48*i:80+48*i]
        m,v,lsn,ident,a,b,amt,c=struct.unpack("<IIQQQQII",r)
        assert (m,v,lsn,amt)==(0x31584e54,1,i+1,1) and c==crc(r[:44])
        assert ident and ident not in seen and a!=b and a<keys and b<keys and vals[a]>0
        seen[ident]=lsn;vals[a]-=1;vals[b]+=1
    h=1469598103934665603
    for v in vals:h=((h^v)*1099511628211)&MASK
    return count,(len(data)-32)%48,h,seen

def kill_after(binary,path,mode,stage,ready):
    p=subprocess.Popen([str(binary),mode,str(path),stage],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    sel=selectors.DefaultSelector();sel.register(p.stdout,selectors.EVENT_READ)
    data=b"";deadline=time.monotonic()+15
    try:
        while not ready(data):
            remaining=deadline-time.monotonic()
            if remaining<=0 or not sel.select(remaining):raise RuntimeError("crash fixture timeout")
            chunk=os.read(p.stdout.fileno(),4096)
            if not chunk:raise RuntimeError("child exited before marker: "+p.stderr.read().decode())
            data+=chunk
    finally:
        sel.close()
        if p.poll() is None:p.kill()
        p.communicate(timeout=10)
    assert p.returncode==-9
    return data[:data.rfind(b'\n')+1].decode().splitlines()

def main(binary):
    binary=P(binary).resolve()
    def verify(path):
        actual=tuple(map(int,subprocess.check_output([str(binary),"recover",str(path)],text=True,timeout=10).strip().split(",")))
        expect=decode(path)
        assert actual==expect[:3],(actual,expect)
        return expect
    def reject(path):
        p=subprocess.run([str(binary),"recover",str(path)],capture_output=True,timeout=10)
        assert p.returncode!=0 and not p.stdout,("accepted corrupt WAL",path)
    with tempfile.TemporaryDirectory() as td:
        root=P(td)
        for stage in ("partial","before-sync","after-sync","after-ack"):
            path=root/stage
            lines=kill_after(binary,path,"crash",stage,lambda data:b"READY\n" in data)
            count,tail,_,ids=verify(path)
            assert ids.get(1)==1 and "ACK 1" in lines
            if stage=="partial":assert (count,tail)==(1,17)
            elif stage in ("after-sync","after-ack"):assert (count,tail)==(2,0)
            else:assert count in (1,2)
            if "ACK 2" in lines:assert ids.get(2)==2
        complete=(root/"after-ack").read_bytes()
        path=root/"mutated"
        cuts=0
        for cut in range(len(complete)+1):
            path.write_bytes(complete[:cut])
            if cut<32:reject(path)
            else:
                count,tail,_,_=verify(path)
                assert (count,tail)==divmod(cut-32,48)
            cuts+=1
        flips=0
        for off in range(len(complete)):
            mutated=bytearray(complete);mutated[off]^=1;path.write_bytes(mutated);reject(path);flips+=1
        # CRC-valid but semantically invalid records must also fail.
        for off,val,width in [(80+8,3,8),(80+16,1,8),(80+24,4,8),(80+32,2,8),(80+40,0,4)]:
            mutated=bytearray(complete);mutated[off:off+width]=val.to_bytes(width,"little")
            mutated[124:128]=crc(mutated[80:124]).to_bytes(4,"little")
            path.write_bytes(mutated);reject(path)
        live=0
        for mode in ("sync","group","adaptive"):
            for trial in range(3):
                path=root/f"{mode}-{trial}"
                lines=kill_after(binary,path,"live-crash",mode,lambda data:data.count(b"\n")>=20)
                count,tail,_,ids=verify(path)
                acks=[tuple(map(int,line.split()[1:])) for line in lines if line.startswith("ACK ") and len(line.split())==3]
                # kill_after returns only complete observed ACK lines.
                for ident,lsn in acks:assert ids.get(ident)==lsn,(mode,ident,lsn,count,tail)
                assert len(acks)>=20;live+=1
        print(f"PASS crash recovery: 4 deterministic crash points, {cuts} truncation lengths, {flips} byte flips, 5 CRC-valid semantic corruptions, {live} live-service SIGKILL runs")
if __name__=="__main__":
    import sys
    main(sys.argv[1])
