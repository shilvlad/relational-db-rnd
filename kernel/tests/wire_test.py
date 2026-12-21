#!/usr/bin/env python3
"""Independent PostgreSQL protocol v3 simple-query client and restart oracle."""
import os,pathlib,shutil,socket,struct,subprocess,sys,tempfile,time
def check(ok,message):
    if not ok:raise RuntimeError(message)
def exact(s,n):
    out=bytearray()
    while len(out)<n:
        b=s.recv(n-len(out));check(b,"unexpected EOF");out.extend(b)
    return bytes(out)
def frame(s,kind,body=b""):
    s.sendall(kind+struct.pack("!I",len(body)+4)+body)
def receive(s):
    kind=exact(s,1);length=struct.unpack("!I",exact(s,4))[0]
    check(4<=length<=16*1024*1024+4,"invalid server length")
    return kind,exact(s,length-4)
def until_ready(s):
    messages=[]
    while True:
        kind,body=receive(s)
        if kind==b"Z":return messages,body
        messages.append((kind,body))
class Client:
    def __init__(self,port):
        self.s=socket.create_connection(("127.0.0.1",port),timeout=10)
        self.s.sendall(struct.pack("!II",8,80877103))
        check(exact(self.s,1)==b"N","SSL refusal")
        b=struct.pack("!I",196608)+b"user\0test\0database\0test\0client_encoding\0UTF8\0\0"
        self.s.sendall(struct.pack("!I",len(b)+4)+b)
        messages,status=until_ready(self.s)
        check(status==b"I" and (b"R",bytes(4)) in messages,"startup")
    def query(self,sql,status=b"I",failure=None):
        frame(self.s,b"Q",sql.encode()+b"\0")
        messages,state=until_ready(self.s);check(state==status,f"status {state}, expected {status}")
        errors=[b for k,b in messages if k==b"E"]
        if failure is not None:
            check(len(errors)==1 and failure in errors[0],str(errors));return [],[],None
        check(not errors,str(errors));cols=[];rows=[];tag=None
        for kind,b in messages:
            if kind==b"T":
                n=struct.unpack_from("!H",b)[0];pos=2
                for _ in range(n):
                    end=b.index(b"\0",pos);name=b[pos:end].decode();pos=end+1
                    table,attribute,oid,size,mod,fmt=struct.unpack_from("!IhIhih",b,pos);pos+=18
                    check(table==0 and attribute==0 and mod==-1 and fmt==0,"metadata")
                    cols.append((name,oid,size))
                check(pos==len(b),"description shape")
            if kind==b"D":
                n=struct.unpack_from("!H",b)[0];pos=2;row=[]
                for _ in range(n):
                    length=struct.unpack_from("!i",b,pos)[0];pos+=4
                    check(length>=-1,"field length")
                    if length==-1:row.append(None)
                    else:check(pos+length<=len(b),"field bounds");row.append(b[pos:pos+length].decode());pos+=length
                check(n==len(cols) and pos==len(b),"row shape");rows.append(row)
            if kind==b"C":tag=b[:-1].decode()
        return cols,rows,tag
    def close(self):
        try:frame(self.s,b"X")
        finally:self.s.close()
def launch(binary,db,timeout=60):
    # Let the server bind an ephemeral port atomically.
    import selectors
    p=subprocess.Popen([binary,str(db),"--port","0","--clients","8","--idle-timeout-sec",str(timeout)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(p.stdout,selectors.EVENT_READ)
            check(bool(sel.select(15)),"server startup timeout")
            line=p.stdout.readline().strip()
        prefix="RDB experimental trust-only server on 127.0.0.1:"
        check(line.startswith(prefix),"server startup: "+line)
        return p,int(line[len(prefix):])
    except BaseException:
        p.kill();p.wait();raise
def stop(p):
    p.terminate()
    try:out,err=p.communicate(timeout=15)
    except subprocess.TimeoutExpired:p.kill();p.communicate();raise
    check(p.returncode==0,err+out)
def main(binary):
    with tempfile.TemporaryDirectory(prefix="rdb-wire-") as db:
        p,port=launch(binary,db);a=b=None
        try:
            a=Client(port);b=Client(port)
            check(a.query("CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT, active BOOLEAN, n INTEGER);")[2]=="CREATE TABLE","DDL")
            check(a.query("INSERT INTO t VALUES (1, 'O''Brien', true, NULL);")[2]=="INSERT 0 1","INSERT tag")
            a.query("INSERT INTO t VALUES (2, '', false, -7);")
            cols,rows,tag=a.query("SELECT * FROM t ORDER BY id;")
            check(cols==[("id",20,8),("label",25,-1),("active",16,1),("n",23,4)] and rows==[["1","O'Brien","t",None],["2","","f","-7"]] and tag=="SELECT 2","typed results")
            check(a.query("INSERT INTO t VALUES (3,'a',true,1),(4,'b',false,2);")[2]=="INSERT 0 2","batch tag")
            a.query("INSERT INTO t VALUES (5,'x',true,3),(3,'dup',true,4);",failure=b"duplicate primary key")
            check(a.query("SELECT COUNT(*) FROM t;")[1]==[["4"]],"failed batch atomic")
            a.query("CREATE INDEX t_n ON t (n);")
            b.query("BEGIN;",b"T");a.query("DROP INDEX t_n;")
            check(b.query("SELECT id FROM t WHERE n = 2;",b"T")[1]==[["4"]],"old snapshot after drop")
            b.query("ROLLBACK;")
            a.query("DELETE FROM t WHERE id >= 3;")
            a.query("CREATE TABLE temp (id BIGINT PRIMARY KEY);")
            check(a.query("DROP TABLE temp;")[2]=="DROP TABLE","drop table tag")
            a.query("SELECT * FROM temp;",failure=b"table does not exist")
            a.query("BEGIN;",b"T");b.query("BEGIN;",b"T")
            a.query("UPDATE t SET n = 20 WHERE id = 1;",b"T")
            check(b.query("SELECT n FROM t WHERE id = 1;",b"T")[1]==[[None]],"uncommitted visibility")
            a.query("COMMIT;")
            check(b.query("SELECT n FROM t WHERE id = 1;",b"T")[1]==[[None]],"old snapshot")
            b.query("UPDATE t SET n = 40 WHERE id = 1;",b"T")
            b.query("COMMIT;",failure=b"transaction conflict")
            check(b.query("SELECT n FROM t WHERE id = 1;")[1]==[["20"]],"commit visibility")
            b.query("BEGIN;",b"T")
            b.query("UPDATE t SET n = 99 WHERE id = 1;",b"T")
            b.query("SELECT missing FROM t;",b"E",b"unknown column")
            b.query("SELECT * FROM t;",b"E",b"25P02")
            b.query("ROLLBACK;")
            check(a.query("SELECT n FROM t WHERE id = 1;")[1]==[["20"]],"failed tx rollback")
            # Unsupported extended protocol enters discard-until-Sync state.
            frame(a.s,b"P",b"");kind,error=receive(a.s)
            check(kind==b"E" and b"0A000" in error,"extended rejection")
            frame(a.s,b"S");check(until_ready(a.s)==([],b"I"),"sync recovery")
            check(a.query("SELECT COUNT(*) FROM t;")[1]==[["2"]],"query after sync")
            if shutil.which("psql"):
                env={k:v for k,v in os.environ.items() if not k.startswith("PG")}
                env["PGSSLMODE"]="disable"
                r=subprocess.run(["psql","-X","-h","127.0.0.1","-p",str(port),"-U","test","-d","test","-At","-c","SELECT COUNT(*) FROM t;"],env=env,text=True,capture_output=True,timeout=15)
                check(r.returncode==0 and r.stdout.strip()=="2",r.stdout+r.stderr)
                print("PASS psql simple query")
            else:print("SKIP psql: client not installed")
            # Leave a transaction open at server shutdown: destructor rolls back.
            b.query("BEGIN;",b"T");b.query("DELETE FROM t WHERE id = 2;",b"T")
        finally:
            if a:a.close()
            # Deliberately keep B connected until shutdown.
            try:stop(p)
            finally:
                if b:b.s.close()
        p,port=launch(binary,db)
        try:
            a=Client(port)
            check(a.query("SELECT id,n FROM t ORDER BY id;")[1]==[["1","20"],["2","-7"]],"recovered rows")
            a.query("DELETE FROM t WHERE id = 2;")
            check(a.query("SELECT COUNT(*) FROM t;")[1]==[["1"]],"post-restart write")
            a.close()
        finally:stop(p)
        # Idle transactions must release their snapshot and roll back.
        p,port=launch(binary,db,timeout=2)
        try:
            a=Client(port)
            a.query("BEGIN;",b"T");a.query("UPDATE t SET n = 123 WHERE id = 1;",b"T")
            check(a.s.recv(1)==b"","idle connection closed")
            a.s.close()
            b=Client(port)
            check(b.query("SELECT n FROM t WHERE id = 1;")[1]==[["20"]],"idle transaction rolled back")
            b.close()
        finally:stop(p)
    print("PASS protocol startup, typed rows, two sessions, SI conflict, error recovery, shutdown and reopen")
if __name__=="__main__":main(str(pathlib.Path(sys.argv[1]).resolve()))
