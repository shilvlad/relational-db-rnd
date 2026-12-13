#!/usr/bin/env python3
"""EXP-004: identical fsync-before-ack guarantees, randomized paired trials."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,statistics,subprocess
P=pathlib.Path
DIMS="mode clients ops keys batch_limit wait_us".split()
METRICS="records commits_sec p50_ns p99_ns p999_ns samples fsyncs mean_batch max_batch median_batch fsync_p99_ns delayed_batches wal_record_bytes replay_ns checksum".split()
POLICIES=[("sync",1,0),("group",16,0),("group",16,100),("group",64,100),("adaptive",64,100)]
def ints(s):return [int(x) for x in s.split(",")]
def command(*args):
    try:return subprocess.check_output(args,text=True,stderr=subprocess.STDOUT).strip()
    except (OSError,subprocess.CalledProcessError):return None
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--clients",type=ints,default=[1,4,16])
    p.add_argument("--ops",type=int,default=256)
    p.add_argument("--keys",type=int,default=1024)
    p.add_argument("--trials",type=int,default=3)
    p.add_argument("--sanitizer",choices=["none","thread","address"],default="none")
    p.add_argument("--crash-check",action="store_true")
    p.add_argument("--data-dir",type=P,help="Existing directory on the filesystem being tested")
    p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if platform.system()!="Linux":p.error("Linux required")
    if min(a.clients)<1 or max(a.clients)>128 or len(set(a.clients))!=len(a.clients) or not 16<=a.ops<=1000000 or max(a.clients)*a.ops>2000000 or not 2<=a.keys<=65536 or a.trials<1:p.error("invalid parameters")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    data_dir=(a.data_dir or a.out).resolve()
    if not data_dir.is_dir():p.error("data-dir must exist")
    src=P(__file__).with_name("wal.cpp");binary=(a.out/"wal").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]
    if a.sanitizer=="thread":flags+=["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"]
    elif a.sanitizer=="address":flags+=["-O1","-g","-fsanitize=address,undefined","-fno-omit-frame-pointer","-no-pie"]
    else:flags+=["-O3","-DNDEBUG"]
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    subprocess.run([str(binary),"--self-test"],check=True,timeout=60)
    if a.crash_check:subprocess.run(["python3",str(src.with_name("crash_test.py")),str(binary)],check=True,timeout=300)
    # Persist the selected directory entry as well as each WAL's parent entry.
    dfd=os.open(data_dir.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(dfd)
    finally:os.close(dfd)
    fs=os.statvfs(data_dir)
    env={"platform":platform.platform(),"git_commit":command("git","rev-parse","HEAD"),"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"compiler":command(cxx,"--version"),"flags":flags,"cpu_affinity":sorted(os.sched_getaffinity(0)),"lscpu":command("lscpu"),"findmnt":command("findmnt","-T",str(data_dir),"-o","TARGET,SOURCE,FSTYPE,OPTIONS"),"lsblk":command("lsblk","-o","NAME,TYPE,SIZE,ROTA,FSTYPE,MOUNTPOINTS"),"block_size":fs.f_bsize,"free_bytes":fs.f_bavail*fs.f_frsize,"data_dir":str(data_dir),"parameters":vars(a)|{"out":str(a.out),"data_dir":str(a.data_dir) if a.data_dir else None}}
    (a.out/"environment.json").write_text(json.dumps(env,indent=2)+"\n")
    groups={};pairs={};count=total=syncs=0
    matrix=list(itertools.product(a.clients,POLICIES))
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"seed",*METRICS])
        for trial in range(a.trials):
            seed=20261213+trial;cases=matrix.copy();random.Random(seed).shuffle(cases)
            for clients,(mode,cap,delay) in cases:
                dim=[mode,clients,a.ops,a.keys,cap,delay]
                path=data_dir/f"exp004-{os.getpid()}-{count}.wal"
                cmd=[str(binary),mode,str(path),*map(str,dim[1:]),str(seed)]
                try:line=subprocess.check_output(cmd,text=True,timeout=180)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                    print("FAILED",cmd,flush=True);raise
                vals=next(csv.reader([line.strip()]))
                if len(vals)!=len(METRICS):raise RuntimeError("invalid result "+line)
                row={m:(float(v) if m in ("commits_sec","mean_batch") else int(v)) for m,v in zip(METRICS,vals)}
                n=clients*a.ops
                if row["records"]!=n or row["wal_record_bytes"]!=48*n or not 1<=row["fsyncs"]<=n or not 1<=row["max_batch"]<=min(cap,clients) or (mode=="sync" and row["fsyncs"]!=n):raise RuntimeError("WAL accounting")
                writer.writerow([*dim,seed,*vals]);f.flush();count+=1;total+=n;syncs+=row["fsyncs"]
                groups.setdefault(tuple(dim),[]).append(row)
                pair=pairs.setdefault((clients,seed),set());pair.add(row["checksum"])
                path.unlink()
    if any(len(v)!=1 for v in pairs.values()):raise RuntimeError("matched replay checksum differs")
    report=[m for m in METRICS if m!="checksum"]
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"trials",*[m+"_median" for m in report],"commits_sec_min","commits_sec_max","p999_sample_adequate"])
        for key,rows in sorted(groups.items()):
            if len(rows)!=a.trials:raise RuntimeError("missing trials")
            med=lambda m:statistics.median(r[m] for r in rows)
            writer.writerow([*key,len(rows),*[med(m) for m in report],min(r["commits_sec"] for r in rows),max(r["commits_sec"] for r in rows),int(min(r["samples"] for r in rows)>=100000)])
            print(f"CASE mode={key[0]} clients={key[1]} cap={key[4]} wait={key[5]} commits_sec={med('commits_sec'):.0f} p99_ns={med('p99_ns'):.0f} fsyncs={med('fsyncs'):.0f} mean_batch={med('mean_batch'):.2f} max_batch={med('max_batch'):.0f} sync_p99_ns={med('fsync_p99_ns'):.0f} replay_ns={med('replay_ns'):.0f} samples={med('samples'):.0f}")
    print(f"PASS: {count} runs; {total} acknowledged and recovered commits; {syncs} measured fsync calls")
if __name__=="__main__":main()
