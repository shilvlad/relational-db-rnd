#!/usr/bin/env python3
"""General transactions with durable MVCC: varying write-set sizes and conflicts."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,resource,statistics,subprocess,tempfile
P=pathlib.Path
DIMS="keys writers readers ops width hot cap delay_us checkpoint_every".split()
METRICS="commits aborts rollbacks reads commits_sec commit_p99_ns commit_samples fsyncs max_batch checkpoints file_bytes recovered_lsn checksum".split()
def ints(s):return [int(x) for x in s.split(",")]
def cmd(*args):
    try:return subprocess.check_output(args,text=True,stderr=subprocess.STDOUT).strip()
    except (OSError,subprocess.CalledProcessError):return None
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--keys",type=int,default=1024)
    p.add_argument("--writers",type=ints,default=[1,4,16])
    p.add_argument("--readers",type=int,default=2)
    p.add_argument("--ops",type=int,default=128)
    p.add_argument("--width",type=ints,default=[1,4,16])
    p.add_argument("--hot",type=ints,default=[0,50])
    p.add_argument("--checkpoints",type=ints,default=[0,256])
    p.add_argument("--trials",type=int,default=3)
    p.add_argument("--sanitizer",choices=["none","thread","address"],default="none")
    p.add_argument("--crash-check",action="store_true")
    p.add_argument("--data-dir",type=P)
    p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if platform.system()!="Linux":p.error("Linux required")
    if min(a.writers)<1 or max(a.writers)>64 or not 0<=a.readers<=64 or not 2<=a.keys<=65536  or not 16<=a.ops<=1000000 or min(a.width)<1 or max(a.width)>min(a.keys,64) or a.trials<1 or min(a.hot)<0 or max(a.hot)>100 or min(a.checkpoints)<0:p.error("invalid parameters")
    if any(len(set(x))!=len(x) for x in (a.writers,a.width,a.hot,a.checkpoints)):p.error("duplicate dimensions")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    data_dir=(a.data_dir or a.out).resolve()
    if not data_dir.is_dir():p.error("data-dir must exist")
    resource.setrlimit(resource.RLIMIT_CORE,(0,0))
    src=P(__file__).with_name("engine.cpp");binary=(a.out/"engine").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]
    if a.sanitizer=="thread":flags+=["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"]
    elif a.sanitizer=="address":flags+=["-O1","-g","-fsanitize=address,undefined","-fno-omit-frame-pointer","-no-pie"]
    else:flags+=["-O3","-DNDEBUG"]
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    with tempfile.TemporaryDirectory(dir=data_dir) as d:
        subprocess.run([str(binary),"test",d],check=True,timeout=60)
    if a.crash_check:subprocess.run(["python3",str(src.with_name("crash_test.py")),str(binary)],check=True,timeout=300)
    env={"platform":platform.platform(),"git_commit":cmd("git","rev-parse","HEAD"),"compiler":cmd(cxx,"--version"),"flags":flags,"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"lscpu":cmd("lscpu"),"affinity":sorted(os.sched_getaffinity(0)),"findmnt":cmd("findmnt","-T",str(data_dir),"-o","TARGET,SOURCE,FSTYPE,OPTIONS"),"parameters":vars(a)|{"out":str(a.out),"data_dir":str(a.data_dir) if a.data_dir else None}}
    (a.out/"environment.json").write_text(json.dumps(env,indent=2)+"\n")
    matrix=list(itertools.product(a.writers,a.width,a.hot,[(1,0),(16,100)],a.checkpoints))
    groups={};count=commits=aborts=reads=rollbacks=0
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"seed",*METRICS])
        for trial in range(a.trials):
            seed=20261213+trial;cases=matrix.copy();random.Random(seed).shuffle(cases)
            for w,width,hot,(cap,delay),cp in cases:
                dim=[a.keys,w,a.readers,a.ops,width,hot,cap,delay,cp]
                with tempfile.TemporaryDirectory(dir=data_dir) as d:
                    # Make the newly created database directory durable before open.
                    fd=os.open(data_dir,os.O_RDONLY|os.O_DIRECTORY)
                    try:os.fsync(fd)
                    finally:os.close(fd)
                    command=[str(binary),"bench",d,*map(str,dim),str(seed)]
                    try:line=subprocess.check_output(command,text=True,timeout=180)
                    except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                        print("FAILED",command,flush=True);raise
                    vals=next(csv.reader([line.strip()]))
                    if len(vals)!=len(METRICS):raise RuntimeError("invalid result "+line)
                    row={m:(float(v) if m.endswith("_sec") else int(v)) for m,v in zip(METRICS,vals)}
                    c=row["commits"]
                    if c+row["aborts"]+row["rollbacks"]!=w*a.ops or row["rollbacks"]!=w*((a.ops+15)//16) or row["reads"]!=a.readers*a.ops or row["recovered_lsn"]!=c or not 1<=row["fsyncs"]<=c or not 1<=row["max_batch"]<=min(cap,w) or (cap==1 and row["fsyncs"]!=c):raise RuntimeError("accounting")
                    base_bytes=36+8*a.keys
                    if cp:
                        if row["file_bytes"]>=base_bytes+(28+16*width)*cp or (c>=cp and row["checkpoints"]==0):raise RuntimeError("checkpoint bound")
                    elif row["checkpoints"] or row["file_bytes"]!=base_bytes+(28+16*width)*c:raise RuntimeError("unexpected WAL size")
                    writer.writerow([*dim,seed,*vals]);f.flush();count+=1
                    groups.setdefault(tuple(dim),[]).append(row)
                    commits+=c;aborts+=row["aborts"];reads+=row["reads"];rollbacks+=row["rollbacks"]
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);report=[m for m in METRICS if m!="checksum"]
        writer.writerow([*DIMS,"trials",*[m+"_median" for m in report],"abort_pct_median","commits_sec_min","commits_sec_max"])
        for key,rows in sorted(groups.items()):
            med=lambda m:statistics.median(r[m] for r in rows)
            abort=statistics.median(100*r["aborts"]/(r["commits"]+r["aborts"]) for r in rows)
            vals=[]
            for m in report:
                field={"commit_p99_ns":"commit_samples","read_p99_ns":"read_samples"}.get(m)
                valid=[r[m] for r in rows if not field or r[field]>0]
                vals.append(statistics.median(valid) if valid else "")
            writer.writerow([*key,len(rows),*vals,abort,min(r["commits_sec"] for r in rows),max(r["commits_sec"] for r in rows)])
            print(f"CASE writers={key[1]} readers={key[2]} width={key[4]} hot={key[5]} cap={key[6]} cp={key[8]} commits_sec={med('commits_sec'):.0f} abort_pct={abort:.2f} p99_ns={med('commit_p99_ns'):.0f} fsyncs={med('fsyncs'):.0f} max_batch={med('max_batch'):.0f} rotations={med('checkpoints'):.0f} file_bytes={med('file_bytes'):.0f} samples={med('commit_samples'):.0f}")
    print(f"PASS: {count} runs; {commits} durable commits; {aborts} conflicts; {rollbacks} explicit rollbacks; {reads} read-only transactions")
if __name__=="__main__":main()
