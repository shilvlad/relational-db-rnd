#!/usr/bin/env python3
"""Independent PostgreSQL v3 simple/extended client, libpq and restart oracle."""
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
def cstr(value):return value.encode()+b"\0"
def parse(c,name,sql,oids=()):
    frame(c.s,b"P",cstr(name)+cstr(sql)+struct.pack("!H",len(oids))+b"".join(struct.pack("!I",x) for x in oids))
def bind(c,portal,stmt,values=(),formats=(),results=()):
    b=cstr(portal)+cstr(stmt)+struct.pack("!H",len(formats))+b"".join(struct.pack("!H",x) for x in formats)
    b+=struct.pack("!H",len(values))
    for value in values:
        if isinstance(value,str):value=value.encode()
        b+=struct.pack("!i",-1 if value is None else len(value))+(value or b"")
    b+=struct.pack("!H",len(results))+b"".join(struct.pack("!H",x) for x in results)
    frame(c.s,b"B",b)
def execute(c,portal="",limit=0):frame(c.s,b"E",cstr(portal)+struct.pack("!I",limit))
def describe(c,kind,name=""):frame(c.s,b"D",kind+cstr(name))
def sync(c,status=b"I"):
    frame(c.s,b"S");messages,state=until_ready(c.s);check(state==status,f"Sync state {state} expected {status}");return messages
def expect(c,kind,body=b""):
    actual=receive(c.s);check(actual==(kind,body),f"expected {(kind,body)}, got {actual}")
def extended(a,b):
    a.query("CREATE TABLE ext (id BIGINT PRIMARY KEY, label TEXT, active BOOLEAN, n INTEGER);")
    parse(a,"ins","INSERT INTO ext VALUES ($1,$2,$3,$4);")
    describe(a,b"S","ins")
    expect(a,b"1");expect(a,b"t",struct.pack("!HIIII",4,20,25,16,23));expect(a,b"n")
    check(sync(a)==[],"Parse/Describe does not execute")
    check(b.query("SELECT COUNT(*) FROM ext;")[1]==[["0"]],"Parse no writes")
    # Two Execute messages are one implicit transaction until Sync; malicious
    # looking TEXT is data, never reparsed as SQL.
    literal="O'Brien'); DROP TABLE ext; -- $1\n"
    bind(a,"p1","ins",["1",literal,"t",None])
    execute(a,"p1");expect(a,b"2");expect(a,b"C",b"INSERT 0 1\0")
    check(b.query("SELECT COUNT(*) FROM ext;")[1]==[["0"]],"uncommitted extended write")
    bind(a,"p2","ins",[struct.pack("!q",2),b"",b"\0",struct.pack("!i",-7)],(1,))
    execute(a,"p2");expect(a,b"2");expect(a,b"C",b"INSERT 0 1\0")
    check(sync(a)==[],"commit on Sync")
    check(b.query("SELECT COUNT(*) FROM ext;")[1]==[["2"]],"atomic group visible")
    parse(a,"sel","SELECT id,label,active,n FROM ext WHERE id = $1;")
    bind(a,"","sel",["1"]);describe(a,b"P");execute(a)
    messages=sync(a);check([k for k,_ in messages]==[b"1",b"2",b"T",b"D",b"C"],"extended response order")
    data=messages[3][1];check(literal.encode() in data and data.endswith(struct.pack("!i",-1)),"text and NULL round trip")
    bind(a,"","sel",[struct.pack("!q",2)],(1,),(1,));describe(a,b"P");execute(a)
    messages=sync(a);check([k for k,_ in messages]==[b"2",b"T",b"D",b"C"],"binary response order")
    raw=struct.pack("!Hiqi",4,8,2,0)+struct.pack("!iBii",1,0,4,-7)
    check(messages[2][1]==raw,"binary row contents")
    # Repeated parameters and LIMIT/OFFSET type inference; typed NULL and
    # excessive int4 values must be rejected before writes.
    parse(a,"page","SELECT id FROM ext WHERE id >= $1 AND id <= $1 ORDER BY id LIMIT $2 OFFSET $3;")
    describe(a,b"S","page");expect(a,b"1");expect(a,b"t",struct.pack("!HIII",3,20,20,20));kind,_=receive(a.s);check(kind==b"T","page metadata")
    check(sync(a)==[],"page Parse")
    bind(a,"","page",["2","1","0"]);execute(a)
    messages=sync(a);check([k for k,_ in messages]==[b"2",b"D",b"C"] and messages[1][1]==struct.pack("!Hi",1,1)+b"2","repeated param and pagination")
    bind(a,"","ins",["9","bad","true","2147483648"]);execute(a)
    messages=sync(a);check([k for k,_ in messages]==[b"2",b"E"] and b"out of range" in messages[1][1],"int4 overflow")
    bind(a,"","ins",[None,"bad","true","1"]);execute(a)
    messages=sync(a);check([k for k,_ in messages]==[b"2",b"E"] and b"NULL" in messages[1][1],"NULL PK")
    parse(a,"agg","SELECT SUM(n) FROM ext;");bind(a,"","agg",results=(1,))
    messages=sync(a);check([k for k,_ in messages]==[b"1",b"E"],"unsupported binary numeric")
    # Duplicate fails after preceding Execute, entire implicit group rolls back.
    bind(a,"","ins",["3","first","true","9"]);execute(a)
    expect(a,b"2");expect(a,b"C",b"INSERT 0 1\0")
    bind(a,"","ins",["2","duplicate","true","9"]);execute(a)
    frame(a.s,b"P",cstr("skipped")+cstr("DROP TABLE ext;")+struct.pack("!H",0))
    messages=sync(a);check([k for k,_ in messages]==[b"2",b"E"] and b"duplicate primary key" in messages[1][1],"discard until Sync")
    check(b.query("SELECT COUNT(*) FROM ext;")[1]==[["2"]],"implicit rollback")
    # Commit-time conflict must surface at Sync, not acknowledge a loser.
    parse(a,"upd","UPDATE ext SET n = $1 WHERE id = $2;");check([k for k,_ in sync(a)]==[b"1"],"update prepare")
    parse(b,"upd","UPDATE ext SET n = $1 WHERE id = $2;");check([k for k,_ in sync(b)]==[b"1"],"second update prepare")
    bind(a,"","upd",["11","1"]);execute(a);expect(a,b"2");expect(a,b"C",b"UPDATE 1\0")
    bind(b,"","upd",["22","1"]);execute(b);expect(b,b"2");expect(b,b"C",b"UPDATE 1\0")
    check(sync(a)==[],"winning Sync")
    messages=sync(b);check(len(messages)==1 and messages[0][0]==b"E" and b"transaction conflict" in messages[0][1],"losing Sync")
    check(a.query("SELECT n FROM ext WHERE id=1;")[1]==[["11"]],"commit conflict state")
    # Bind count/type mismatch and parameter holes rejected without effects.
    bind(a,"","ins",["1"]);messages=sync(a);check(len(messages)==1 and messages[0][0]==b"E","bad Bind count")
    parse(a,"bad","SELECT id FROM ext WHERE id = $2;");messages=sync(a);check(len(messages)==1 and messages[0][0]==b"E","parameter hole")
    parse(a,"bad","SELECT id FROM ext WHERE id = $1;",(25,));messages=sync(a);check(len(messages)==1 and messages[0][0]==b"E","parameter type mismatch")
    parse(a,"bad","SELECT id FROM ext WHERE id = $1; DROP TABLE ext;");messages=sync(a);check(len(messages)==1 and messages[0][0]==b"E","multi statement rejection")
    bind(a,"","sel",["1"]);execute(a,limit=1);messages=sync(a);check([k for k,_ in messages]==[b"2",b"E"],"bounded cursor unsupported")
    # Extended failure aborts an explicit transaction, not just its implicit group.
    a.query("BEGIN;",b"T");bind(a,"","ins",["3","first","t","9"]);execute(a)
    check([k for k,_ in sync(a,b"T")]==[b"2",b"C"],"explicit tx stays open")
    bind(a,"","ins",["2","dup","t","9"]);execute(a)
    check([k for k,_ in sync(a,b"E")]==[b"2",b"E"],"explicit failure")
    a.query("ROLLBACK;");check(b.query("SELECT COUNT(*) FROM ext;")[1]==[["2"]],"explicit rollback")
    # Unnamed statement invalidated by simple query; named one survives. Close
    # does not execute anything, and names are connection-local.
    parse(a,"","SELECT id FROM ext;");check([k for k,_ in sync(a)]==[b"1"],"unnamed Parse")
    a.query("SELECT id FROM ext;")
    bind(a,"","");check([k for k,_ in sync(a)]==[b"E"],"unnamed invalidated")
    bind(b,"","sel",["1"]);check([k for k,_ in sync(b)]==[b"E"],"session-local statement")
    frame(a.s,b"C",b"S"+cstr("sel"));check([k for k,_ in sync(a)]==[b"3"],"CloseComplete")
    bind(a,"","sel",["1"]);check([k for k,_ in sync(a)]==[b"E"],"closed statement")
    # Named statement prepared against old schema must reject changed result shape.
    parse(a,"shape","SELECT * FROM ext;");check([k for k,_ in sync(a)]==[b"1"],"shape Parse")
    b.query("DROP TABLE ext;");b.query("CREATE TABLE ext (id BIGINT PRIMARY KEY);")
    bind(a,"","shape");execute(a);messages=sync(a);check([k for k,_ in messages]==[b"2",b"E"] and b"schema changed" in messages[-1][1],"schema revalidation")
    b.query("DROP TABLE ext;")
    print("PASS extended protocol typed/binary bind, metadata, atomic Sync, rollback, schema revalidation and session isolation")

def libpq_test(port):
    import ctypes as C, ctypes.util
    path=ctypes.util.find_library("pq")
    if not path:
        print("SKIP libpq: library not installed");return
    pq=C.CDLL(path)
    ptr=C.c_void_p;txt=C.c_char_p;i32=C.c_int
    def fn(name,restype,*args):
        f=getattr(pq,name);f.restype=restype;f.argtypes=args;return f
    connect=fn("PQconnectdb",ptr,txt);finish=fn("PQfinish",None,ptr);status=fn("PQstatus",i32,ptr)
    error=fn("PQerrorMessage",txt,ptr);rs=fn("PQresultStatus",i32,ptr);clear=fn("PQclear",None,ptr)
    query=fn("PQexec",ptr,ptr,txt)
    params=fn("PQexecParams",ptr,ptr,txt,i32,C.POINTER(C.c_uint32),C.POINTER(txt),C.POINTER(i32),C.POINTER(i32),i32)
    prep=fn("PQprepare",ptr,ptr,txt,txt,i32,C.POINTER(C.c_uint32))
    desc=fn("PQdescribePrepared",ptr,ptr,txt)
    prepared=fn("PQexecPrepared",ptr,ptr,txt,i32,C.POINTER(txt),C.POINTER(i32),C.POINTER(i32),i32)
    val=fn("PQgetvalue",ptr,ptr,i32,i32);length=fn("PQgetlength",i32,ptr,i32,i32)
    nfields=fn("PQnfields",i32,ptr);nparams=fn("PQnparams",i32,ptr);ptype=fn("PQparamtype",C.c_uint32,ptr,i32)
    conn=connect(f"host=127.0.0.1 port={port} dbname=test user=test sslmode=disable gssencmode=disable connect_timeout=5".encode())
    def result(r,want,inspect=lambda _:None):
        try:check(bool(r) and rs(r)==want,f"libpq: {error(conn)!r}, expected {want}");return inspect(r)
        finally:
            if r:clear(r)
    try:
        check(status(conn)==0,"libpq connect")
        result(query(conn,b"CREATE TABLE lpq (id BIGINT PRIMARY KEY, label TEXT, n INTEGER);"),1)
        result(params(conn,b"INSERT INTO lpq VALUES ($1,$2,$3);",3,None,(txt*3)(b"1",b"hello ' $2",None),None,None,0),1)
        result(prep(conn,b"find",b"SELECT id,label FROM lpq WHERE id=$1;",0,None),1)
        result(desc(conn,b"find"),1,lambda r:check(nparams(r)==1 and ptype(r,0)==20 and nfields(r)==2,"libpq Describe"))
        def read_row(r):
            check(C.string_at(val(r,0,0),length(r,0,0))==struct.pack("!q",1),"libpq binary int")
            check(C.string_at(val(r,0,1),length(r,0,1))==b"hello ' $2","libpq binary text")
        result(prepared(conn,b"find",1,(txt*1)(b"1"),None,None,1),2,read_row)
        result(query(conn,b"DROP TABLE lpq;"),1)
    finally:finish(conn)
    print("PASS libpq PQexecParams, PQprepare, PQdescribePrepared, PQexecPrepared")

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
            # Malformed extended protocol enters discard-until-Sync state.
            frame(a.s,b"P",b"");kind,error=receive(a.s)
            check(kind==b"E","malformed extended rejection")
            frame(a.s,b"S");check(until_ready(a.s)==([],b"I"),"sync recovery")
            check(a.query("SELECT COUNT(*) FROM t;")[1]==[["2"]],"query after sync")
            extended(a,b);libpq_test(port)
            a.query("CREATE TABLE persisted (id BIGINT PRIMARY KEY);")
            parse(a,"persist","INSERT INTO persisted VALUES ($1);");check([k for k,_ in sync(a)]==[b"1"],"persist prepare")
            bind(a,"","persist",["1"]);execute(a);check([k for k,_ in sync(a)]==[b"2",b"C"],"persist commit")
            lost=Client(port)
            parse(lost,"","INSERT INTO persisted VALUES ($1);");bind(lost,"","",["2"]);execute(lost)
            expect(lost,b"1");expect(lost,b"2");expect(lost,b"C",b"INSERT 0 1\0")
            lost.s.close() # No Sync: no durable commit.
            check(a.query("SELECT id FROM persisted;")[1]==[["1"]],"disconnect before Sync")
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
            check(a.query("SELECT id FROM persisted;")[1]==[["1"]],"recovered Sync commit only")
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
