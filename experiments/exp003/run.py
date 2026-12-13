#!/usr/bin/env python3
"""Compare SI commit publication and conflict admission policies with identical hybrid storage."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,statistics,subprocess
P=pathlib.Path
DIMS="keys shards writers readers ops hold hot gc_us".split()
METRICS="commits aborts reads commit_sec read_sec useful_sec commit_p99_ns abort_p99_ns read_p99_ns commit_samples abort_samples read_samples gc_calls gc_p99_ns retained_bytes peak_bytes after_gc_bytes peak_rss_kib queued probes pending_peak out_of_order".split()
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--keys",type=int,default=1024)
    p.add_argument("--shards",type=ints,default=[1,8])
    p.add_argument("--writers",type=ints,default=[1,2,4,8])
    p.add_argument("--readers",type=ints,default=[2])
    p.add_argument("--ops",type=int,default=20000)
    p.add_argument("--holds",type=ints,default=[1,128])
    p.add_argument("--hot",type=ints,default=[0,50,100])
    p.add_argument("--gc-us",type=int,default=1000)
    p.add_argument("--trials",type=int,default=3)
    p.add_argument("--sanitizer",choices=["none","thread","address"],default="none")
    p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if platform.system()!="Linux":p.error("Linux required")
    if min(a.shards+a.writers+a.readers+a.holds+[a.trials,a.gc_us])<1 or min(a.hot)<0 or max(a.hot)>100 or a.keys<2 or a.keys%2 or max(a.shards)>a.keys or not 64<=a.ops<=1000000:p.error("invalid parameters")
    if any(len(v)!=len(set(v)) for v in (a.shards,a.writers,a.readers,a.holds,a.hot)):p.error("duplicate matrix value")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    src=P(__file__).with_name("bench.cpp");binary=(a.out/"bench").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]
    if a.sanitizer=="thread":flags+=["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"]
    elif a.sanitizer=="address":flags+=["-O1","-g","-fsanitize=address,undefined","-fno-omit-frame-pointer","-no-pie"]
    else:flags+=["-O3","-DNDEBUG"]
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    subprocess.run([str(binary),"--self-test"],check=True,timeout=60)
    rev=subprocess.run(["git","rev-parse","HEAD"],capture_output=True,text=True)
    (a.out/"environment.json").write_text(json.dumps({"platform":platform.platform(),"git_commit":rev.stdout.strip(),"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"compiler":subprocess.check_output([cxx,"--version"],text=True),"flags":flags,"cpu_affinity":sorted(os.sched_getaffinity(0)),"lscpu":subprocess.check_output(["lscpu"],text=True),"parameters":vars(a)|{"out":str(a.out)}},indent=2)+"\n")
    matrix=list(itertools.product([a.keys],a.shards,a.writers,a.readers,[a.ops],a.holds,a.hot,[a.gc_us],["serialized","optimistic","queued","adaptive"]))
    groups={};count=0;total_commits=total_aborts=total_reads=0
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"mode","seed",*METRICS])
        for trial in range(a.trials):
            seed=20261213+trial;cases=matrix.copy();random.Random(seed).shuffle(cases)
            for *dim,mode in cases:
                cmd=[str(binary),mode,*map(str,dim),str(seed)]
                try:line=subprocess.check_output(cmd,text=True,timeout=180)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                    print("FAILED",cmd,flush=True);raise
                vals=next(csv.reader([line.strip()]))
                if len(vals)!=len(METRICS):raise RuntimeError("invalid result "+line)
                row={m:(float(v) if m.endswith("_sec") else int(v)) for m,v in zip(METRICS,vals)}
                if row["commits"]+row["aborts"]!=dim[2]*dim[4] or row["reads"]!=dim[3]*dim[4]:raise RuntimeError("accounting")
                if row["after_gc_bytes"]!=a.keys*264 or row["peak_bytes"]<row["retained_bytes"]:raise RuntimeError("GC accounting")
                attempts=row["commits"]+row["aborts"]
                if mode=="queued" and (row["queued"]!=attempts or row["aborts"]!=0):raise RuntimeError("queued pair conflict")
                if mode in ("serialized","optimistic") and (row["queued"] or row["probes"]):raise RuntimeError("unexpected admission")
                if mode=="serialized" and (row["pending_peak"] or row["out_of_order"]):raise RuntimeError("unexpected tickets")
                if mode!="serialized" and (not 1<=row["pending_peak"]<=dim[2] or row["out_of_order"]>row["commits"]):raise RuntimeError("frontier accounting")
                writer.writerow([*dim,mode,seed,*vals]);f.flush();count+=1
                groups.setdefault((*dim,mode),[]).append(row)
                total_commits+=row["commits"];total_aborts+=row["aborts"];total_reads+=row["reads"]
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"mode","trials",*[m+"_median" for m in METRICS],"abort_pct_median","useful_sec_min","useful_sec_max"])
        for key,rows in sorted(groups.items()):
            if len(rows)!=a.trials:raise RuntimeError("missing trials")
            med=lambda m:statistics.median(r[m] for r in rows)
            vals=[]
            for m in METRICS:
                field={"commit_p99_ns":"commit_samples","abort_p99_ns":"abort_samples","read_p99_ns":"read_samples","gc_p99_ns":"gc_calls"}.get(m)
                valid=[r[m] for r in rows if not field or r[field]>0]
                vals.append(statistics.median(valid) if valid else "")
            abort=statistics.median(100*r["aborts"]/(r["commits"]+r["aborts"]) for r in rows)
            writer.writerow([*key,len(rows),*vals,abort,min(r["useful_sec"] for r in rows),max(r["useful_sec"] for r in rows)])
            print(f"CASE keys={key[0]} shards={key[1]} writers={key[2]} readers={key[3]} hold={key[5]} hot={key[6]} mode={key[8]} commit_sec={med('commit_sec'):.0f} read_sec={med('read_sec'):.0f} useful_sec={med('useful_sec'):.0f} abort_pct={abort:.2f} read_p99={med('read_p99_ns'):.0f} commit_p99={med('commit_p99_ns'):.0f} peak={med('peak_bytes'):.0f} rss_kib={med('peak_rss_kib'):.0f} gc_p99={med('gc_p99_ns'):.0f} queued={med('queued'):.0f} probes={med('probes'):.0f} pending_peak={med('pending_peak'):.0f} out_of_order={med('out_of_order'):.0f}")
    print(f"PASS: {count} runs; commits {total_commits}; aborts {total_aborts}; snapshot pair reads {total_reads}; attempts+reads {total_commits+total_aborts+total_reads}")
if __name__=="__main__":main()
