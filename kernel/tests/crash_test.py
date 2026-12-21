#!/usr/bin/env python3
"""Independent v5 decoder and end-to-end SQL process crash tests."""
import os,pathlib,selectors,struct,subprocess,tempfile,time
P=pathlib.Path
SHARDS='1'
MERGE='bounded'
EXTRA=[]
def crc(data):
    c=0xffffffff
    for b in data:
        c^=b
        for _ in range(8):c=(c>>1)^(0x82f63b78 if c&1 else 0)
    return c^0xffffffff
def decode(path):
    data=path.read_bytes();off=0;values={};lsn=None
    while len(data)-off>=32:
        m,v,t,n,size,z,h=struct.unpack_from("<IIQIIII",data,off)
        assert v==5 and z==0 and h==crc(data[off:off+28]) and n<=65536 and 9*n<=size<=4232*n
        assert m==(0x35424452 if lsn is None else 0x35584e54)
        end=off+36+size
        if end>len(data):break
        assert struct.unpack_from("<I",data,end-4)[0]==crc(data[off:end-4])
        pos=off+32;prev=b""
        for _ in range(n):
            length,flag,reserved,vlen=struct.unpack_from("<HBBI",data,pos)
            assert 1<=length<=128 and flag in (0,1) and reserved==0 and vlen<=4096 and (flag or vlen==0)
            key=data[pos+8:pos+8+length];assert len(key)==length and key>prev;prev=key
            value=data[pos+8+length:pos+8+length+vlen];assert len(value)==vlen
            if flag:values[key]=value
            else:
                assert lsn is not None
                values.pop(key,None)
            pos+=8+length+vlen
        assert pos==end-4
        if lsn is not None:assert t==lsn+1 and n>0
        lsn=t;off=end
    assert lsn is not None
    return lsn,values,len(data)-off
def run(binary,d,sql,cp=1):
    return subprocess.run([str(binary),str(d),"--checkpoint-every",str(cp),"--shards",SHARDS,"--range-merge",MERGE]+EXTRA,input=sql,text=True,capture_output=True,timeout=20)
def kill(binary,d,stage,sql=None):
    env=os.environ.copy();env["RDB_FAULT"]=stage
    p=subprocess.Popen([str(binary),str(d),"--checkpoint-every","1","--shards",SHARDS,"--range-merge",MERGE]+EXTRA,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
    if sql is None:sql=b"BEGIN;\nDELETE FROM t WHERE id = 1;\nINSERT INTO t VALUES (2, 20, '', false),(3, -30, NULL, NULL);\nCOMMIT;\n"
    p.stdin.write(sql);p.stdin.flush()
    sel=selectors.DefaultSelector();sel.register(p.stdout,selectors.EVENT_READ)
    data=b"";end=time.monotonic()+15
    try:
        while f"FAULT {stage}\n".encode() not in data:
            left=end-time.monotonic()
            if left<=0 or not sel.select(left):raise RuntimeError("timeout "+stage)
            chunk=os.read(p.stdout.fileno(),4096)
            if not chunk:raise RuntimeError(p.stderr.read().decode())
            data+=chunk
        competing=run(binary,d,"SHOW TABLES;\n")
        assert competing.returncode==2 and "database lock" in competing.stderr
    finally:
        sel.close()
        if p.poll() is None:p.kill()
        p.communicate(timeout=10)
    assert p.returncode==-9
def main(binary):
    binary=P(binary).resolve()
    # Independent expected schema and typed row encodings.
    schema=b"\x01\x04\x02id\x01\x03\x05value\x01\x00\x04note\x04\x00\x07enabled\x03\x00"
    def row(id,value,note,enabled):
        return (b"\x01\x01"+struct.pack("<q",id)+b"\x01"+struct.pack("<q",value)
                +(b"\x00" if note is None else b"\x01"+struct.pack("<H",len(note))+note)
                +(b"\x00" if enabled is None else bytes([1,enabled])))
    def index_key(value,pk):
        return b"y:tv:"+b"\x00"+struct.pack(">Q",value+(1<<63))+struct.pack(">Q",pk+(1<<63))
    old={b"c:t":schema,b"r:t:1":row(1,10,b"old",True)}
    new={b"c:t":schema,b"r:t:2":row(2,20,b"",False),b"r:t:3":row(3,-30,None,None)}
    with tempfile.TemporaryDirectory() as td:
        root=P(td)
        stages=("before-wal","partial-wal","wal-written","wal-synced","install-partial","published","checkpoint-written","checkpoint-synced","checkpoint-renamed","checkpoint-dir-synced")
        for stage in stages:
            d=root/stage;d.mkdir()
            p=run(binary,d,"CREATE TABLE t (id BIGINT PRIMARY KEY, value BIGINT, note TEXT, enabled BOOLEAN);\nINSERT INTO t VALUES (1, 10, 'old', true);\n")
            assert p.returncode==0,p.stderr
            assert decode(d/"data.rdb")== (2,old,0)
            kill(binary,d,stage)
            lsn,vals,tail=decode(d/"data.rdb")
            if stage in ("before-wal","partial-wal"):assert lsn==2 and vals==old
            else:assert lsn==3 and vals==new
            assert tail==(17 if stage=="partial-wal" else 0)
            p=run(binary,d,"SELECT * FROM t;\nINSERT INTO t VALUES (4, 40, 'restart', true);\nSELECT * FROM t;\n")
            assert p.returncode==0,p.stdout+p.stderr
            assert ("1\t10" in p.stdout)==(vals==old)
            assert ("2\t20" in p.stdout)==(vals==new)
            assert decode(d/"data.rdb")== (lsn+1,vals|{b"r:t:4":row(4,40,b"restart",True)},0)
        # Repeat all crash boundaries with a real secondary index. The decoder
        # independently checks exact index keys, including deletes and inserts.
        for stage in stages:
            d=root/("index-"+stage);d.mkdir()
            p=run(binary,d,"CREATE TABLE t (id BIGINT PRIMARY KEY, value BIGINT, note TEXT, enabled BOOLEAN);\nINSERT INTO t VALUES (1, 10, 'old', true);\nCREATE INDEX tv ON t (value);\n")
            assert p.returncode==0,p.stdout+p.stderr
            lsn,before,tail=decode(d/"data.rdb")
            assert lsn==3 and tail==0 and before[b"n:tv"]==b"t"
            assert {k:v for k,v in before.items() if k.startswith(b"y:")}=={index_key(10,1):b""}
            kill(binary,d,stage)
            lsn,vals,tail=decode(d/"data.rdb")
            committed=stage not in ("before-wal","partial-wal")
            assert lsn==(4 if committed else 3)
            assert vals[b"c:t"]==before[b"c:t"] and vals[b"n:tv"]==b"t"
            expected={index_key(20,2):b"",index_key(-30,3):b""} if committed else {index_key(10,1):b""}
            assert {k:v for k,v in vals.items() if k.startswith(b"y:")}==expected
            assert {k:v for k,v in vals.items() if k.startswith(b"r:")}==({k:v for k,v in new.items() if k.startswith(b"r:")} if committed else {b"r:t:1":old[b"r:t:1"]})
            p=run(binary,d,"EXPLAIN SELECT id FROM t WHERE value = 20;\nSELECT id FROM t WHERE value = 20;\nINSERT INTO t VALUES (4, 40, 'restart', true);\nSELECT id FROM t WHERE value = 40;\n")
            assert p.returncode==0,p.stdout+p.stderr
            assert "Index Scan using tv" in p.stdout and ("id\n2\n(1 rows)" in p.stdout)==committed
            assert "id\n4\n(1 rows)" in p.stdout
            final_lsn,final,tail=decode(d/"data.rdb")
            assert final_lsn==lsn+1 and tail==0
            assert {k:v for k,v in final.items() if k.startswith(b"y:")}==expected|{index_key(40,4):b""}
        print(f"PASS indexed SQL: {len(stages)} additional SIGKILL boundaries and independent index/row replay")
        # Exact DDL replay: a crash either keeps the entire table/catalog/index
        # or removes the whole object. Drop only the index in a separate run.
        for ddl in ("DROP INDEX tv;", "DROP TABLE t;"):
            for stage in stages:
                d=root/(ddl.split()[1]+"-"+stage);d.mkdir()
                p=run(binary,d,"CREATE TABLE t (id BIGINT PRIMARY KEY, value BIGINT, note TEXT, enabled BOOLEAN);\nINSERT INTO t VALUES (1, 10, 'old', true);\nCREATE INDEX tv ON t (value);\n")
                assert p.returncode==0,p.stdout+p.stderr
                lsn,before,tail=decode(d/"data.rdb")
                assert lsn==3 and tail==0
                kill(binary,d,stage,(ddl+"\n").encode())
                committed=stage not in ("before-wal","partial-wal")
                expected=before if not committed else old if ddl.startswith("DROP INDEX") else {}
                lsn,vals,tail=decode(d/"data.rdb")
                assert lsn==(4 if committed else 3) and vals==expected
                p=run(binary,d,"SHOW TABLES;\n")
                assert p.returncode==0,p.stdout+p.stderr
                assert decode(d/"data.rdb")== (lsn,expected,0)
        print(f"PASS DROP INDEX/TABLE: {2*len(stages)} SIGKILL boundaries and exact catalog/index/row replay")
        d=root/"corrupt";d.mkdir()
        p=run(binary,d,"CREATE TABLE t (id BIGINT PRIMARY KEY, value BIGINT, note TEXT, enabled BOOLEAN);\nINSERT INTO t VALUES (1, 10, 'old', true);\n",0)
        assert p.returncode==0
        f=d/"data.rdb";original=f.read_bytes();assert decode(f)==(2,old,0)
        for i in (0,16,28,35,36,52,64,len(original)-1):
            b=bytearray(original);b[i]^=1;f.write_bytes(b)
            p=run(binary,d,"SHOW TABLES;\n",0)
            assert p.returncode==2 and not p.stdout
        f.write_bytes(original)
        # Truncate every byte in the last frame; only the full frame may publish.
        second=36+36+8+3+len(schema)  # empty image + catalog frame
        assert decode(f)[0]==2
        for cut in range(second,len(original)+1):
            f.write_bytes(original[:cut])
            lsn,vals,tail=decode(f)
            p=run(binary,d,"SELECT * FROM t;\n",0)
            assert p.returncode==0,p.stderr
            assert ("1\t10" in p.stdout)==(cut==len(original))
            assert decode(f)==(lsn,vals,0)
        print(f"PASS SQL crash/restart: {len(stages)} SIGKILL boundaries, exclusive open, 8 corruptions, {len(original)-second+1} WAL prefix cuts")
if __name__=="__main__":
    import sys
    if len(sys.argv)>2:SHARDS=sys.argv[2]
    if len(sys.argv)>3:MERGE=sys.argv[3]
    if len(sys.argv)>4:
        EXTRA=["--range-page","3","--gc","dirty","--gc-budget","2","--short-publish","1","--split-snapshots","1","--short-writer","1","--targeted-ack","1"]
        if sys.argv[4]=="partitioned":
            for k in (b"c:",b"r:",b"y:"):EXTRA+=["--split-key-hex",k.hex()]
    main(sys.argv[1])
