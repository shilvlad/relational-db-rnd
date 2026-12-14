#!/usr/bin/env python3
"""Matched multi-row transaction matrix, in-memory only."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,statistics,subprocess
P=pathlib.Path
def ints(s):return [int(v) for v in s.split(",")]
DIMS="mode workers clients groups width cross_pct hot_pct write_pct rate duration_ms pin".split()
METRICS="offered completed rejected in_window cross_offered cross_completed completion_tps window_tps p99_ns local_p99_ns cross_p99_ns lag_p99_ns drain_ns cpu_ns_per_completed".split()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name,default in [("workers",[1,2,4]),("groups",[4096]),("width",[2,8]),("cross",[0,25,100]),("hot",[0,50]),("writes",[20]),("rates",[100000,500000])]:
        p.add_argument("--"+name,type=ints,default=default)
    p.add_argument("--duration-ms",type=int,default=50);p.add_argument("--trials",type=int,default=2)
    p.add_argument("--pin",action="store_true");p.add_argument("--tsan",action="store_true");p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if a.out.exists() and any(a.out.iterdir()):p.error("output not empty")
    if a.trials<1 or a.trials>30 or any(not v or len(v)!=len(set(v)) for v in [a.workers,a.groups,a.width,a.cross,a.hot,a.writes,a.rates]):p.error("matrix")
    if a.pin and 2*max(a.workers)>len(os.sched_getaffinity(0)):p.error("not enough CPUs")
    a.out.mkdir(parents=True,exist_ok=True)
    src=P(__file__).with_name("bench.cpp");binary=(a.out/"bench").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]+(["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"] if a.tsan else ["-O3","-DNDEBUG"])
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    subprocess.run([str(binary),"--self-test"],check=True,timeout=30)
    env={"commit":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"platform":platform.platform(),"affinity":sorted(os.sched_getaffinity(0)),"lscpu":subprocess.check_output(["lscpu"],text=True),"compiler":subprocess.check_output([cxx,"--version"],text=True),"flags":flags,"parameters":vars(a)|{"out":str(a.out)}}
    for path in ("/sys/fs/cgroup/cpu.max","/sys/fs/cgroup/cpuset.mems.effective","/sys/fs/cgroup/memory.max"):
        try:env[path]=P(path).read_text().strip()
        except OSError:env[path]=None
    (a.out/"environment.json").write_text(json.dumps(env,indent=2))
    cases=[]
    for w,g,width,cross,hot,wr,rate in itertools.product(a.workers,a.groups,a.width,a.cross,a.hot,a.writes,a.rates):
        if cross and w==1:continue
        for mode in ("direct","routed","hybrid","owner"):
            if cross and mode=="owner":continue
            cases.append((mode,w,w,g,width,cross,hot,wr,rate,a.duration_ms,int(a.pin)))
    if not cases:p.error("empty matrix")
    results={};digests={};total=0
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow(DIMS+["total_threads","seed"]+METRICS+["trace_digest"])
        for trial in range(a.trials):
            seed=20261214+trial;order=cases.copy();random.Random(seed).shuffle(order)
            for dim in order:
                cmd=[str(binary),*map(str,dim),str(seed)]
                line=subprocess.check_output(cmd,text=True,timeout=120).strip();vals=line.split(",")
                if len(vals)!=len(METRICS)+1:raise RuntimeError("result format")
                digest=int(vals.pop());key=(seed,*dim[1:])
                if digests.setdefault(key,digest)!=digest:raise RuntimeError("different trace")
                row=dict(zip(METRICS,map(float,vals)))
                if row["offered"]!=dim[8]*dim[9]//1000 or row["offered"]!=row["completed"]+row["rejected"] or row["in_window"]>row["completed"] or row["cross_completed"]>row["cross_offered"]:raise RuntimeError("accounting")
                if dim[0]=="direct" and row["rejected"]:raise RuntimeError("direct loss")
                if not dim[5] and row["cross_offered"]:raise RuntimeError("local trace")
                if dim[5]==100 and row["cross_offered"]!=row["offered"]:raise RuntimeError("cross trace")
                writer.writerow([*dim,dim[1]+dim[2],seed,*vals,digest]);f.flush();results.setdefault(dim,[]).append(row);total+=1
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow(DIMS+["total_threads","trials"]+[m+"_median" for m in METRICS]+["rejection_pct","screen_pass"])
        for dim,rows in sorted(results.items()):
            med=lambda m:statistics.median(r[m] for r in rows)
            vals=[]
            for m in METRICS:
                subset=rows
                if m in ("p99_ns","cpu_ns_per_completed"):subset=[r for r in rows if r["completed"]]
                if m=="local_p99_ns":subset=[r for r in rows if r["completed"]>r["cross_completed"]]
                if m=="cross_p99_ns":subset=[r for r in rows if r["cross_completed"]]
                vals.append(statistics.median(r[m] for r in subset) if subset else "")
            loss=statistics.median(100*r["rejected"]/r["offered"] for r in rows)
            passed=all(r["in_window"]>=.99*r["offered"] and r["p99_ns"]<=1000000 for r in rows)
            writer.writerow([*dim,dim[1]+dim[2],len(rows),*vals,loss,int(passed)])
            print(f"CASE {dim[0]} threads={dim[1]+dim[2]} groups={dim[3]} width={dim[4]} cross={dim[5]} hot={dim[6]} writes={dim[7]} rate={dim[8]} window_tps={med('window_tps'):.0f} rejected_pct={loss:.2f} p99_us={med('p99_ns')/1000:.2f} local_us={med('local_p99_ns')/1000:.2f} cross_us={med('cross_p99_ns')/1000:.2f} screen={int(passed)}",flush=True)
    sums={m:int(sum(r[m] for rows in results.values() for r in rows)) for m in ("offered","completed","rejected","cross_completed")}
    print(f"PASS {total} runs {json.dumps(sums)} exact multi-row snapshot, final-state and version-history oracle",flush=True)
if __name__=="__main__":main()
