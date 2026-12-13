#!/usr/bin/env python3
"""Open-loop experiments. Absolute deadlines; bounded ingress; explicit rejections."""
import argparse, csv, hashlib, itertools, json, os, pathlib, platform, random, statistics, subprocess
P=pathlib.Path
METRICS="offered completed rejected in_window completion_ops_sec window_ops_sec p50_e2e_ns p99_e2e_ns p999_e2e_ns p99_dispatch_lag_ns p99_attempt_to_finish_ns drain_ns publications max_batch cpu_ns_per_completed".split()
DIMS="mode transport workers clients keys rate duration_ms workload write_pct capacity batch pin first_touch".split()
def ints(s): return [int(x) for x in s.split(",")]
def read(p):
    try:return P(p).read_text().strip()
    except OSError:return None
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workers",type=ints,default=[1,2])
    p.add_argument("--clients-per-worker",type=int,default=1)
    p.add_argument("--keys",type=ints,default=[65536])
    p.add_argument("--rates",type=ints,default=[10000,100000,1000000])
    p.add_argument("--duration-ms",type=int,default=1000)
    p.add_argument("--workloads",default="uniform,local,zipf,hot")
    p.add_argument("--write-pct",type=ints,default=[20])
    p.add_argument("--capacities",type=ints,default=[64])
    p.add_argument("--batches",type=ints,default=[1,8,32])
    p.add_argument("--modes",default="shared,affinity,owner")
    p.add_argument("--transports",default="mutex,spsc")
    p.add_argument("--pin",action="store_true")
    p.add_argument("--first-touch",choices=["main","worker"],default="main")
    p.add_argument("--trials",type=int,default=3)
    p.add_argument("--tsan",action="store_true")
    p.add_argument("--perf",action="store_true",help="Whole-process perf stat, including setup and validation")
    p.add_argument("--timeout",type=int,default=180)
    p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if platform.system()!="Linux":p.error("Linux required")
    if min(a.workers+a.keys+a.rates+a.capacities+a.batches+[a.duration_ms,a.clients_per_worker,a.trials,a.timeout])<=0:p.error("positive parameters required")
    if a.first_touch=="worker" and not a.pin:p.error("worker first-touch requires pinning")
    if a.pin and max(a.workers)*(1+a.clients_per_worker)>len(os.sched_getaffinity(0)):p.error("not enough logical CPUs")
    if a.perf and a.tsan:p.error("perf and tsan must be separate runs")
    if a.out.exists() and any(a.out.iterdir()):p.error("output directory must be empty")
    modes=a.modes.split(",");transports=a.transports.split(",");workloads=a.workloads.split(",")
    if not set(modes)<={"shared","affinity","owner"} or not set(transports)<={"mutex","spsc"} or not set(workloads)<={"uniform","local","zipf","hot"}:p.error("bad mode/transport/workload")
    dims=[modes,transports,a.workers,a.keys,a.rates,workloads,a.write_pct,a.capacities,a.batches]
    if any(len(x)!=len(set(x)) for x in dims):p.error("duplicate matrix value")
    a.out.mkdir(parents=True,exist_ok=True)
    src=P(__file__).with_name("bench.cpp")
    binpath=(a.out/"bench").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]+(["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"] if a.tsan else ["-O3","-DNDEBUG"])
    subprocess.run([cxx,*flags,str(src),"-o",str(binpath)],check=True)
    subprocess.run([str(binpath),"--self-test"],check=True,timeout=a.timeout)
    rev=subprocess.run(["git","rev-parse","HEAD"],capture_output=True,text=True)
    env={"platform":platform.platform(),"git_commit":rev.stdout.strip(),"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"affinity":sorted(os.sched_getaffinity(0)),"cpu_quota":read("/sys/fs/cgroup/cpu.max"),"memory_max":read("/sys/fs/cgroup/memory.max"),"mems_allowed":read("/sys/fs/cgroup/cpuset.mems.effective"),"compiler":subprocess.check_output([cxx,"--version"],text=True),"flags":flags,"lscpu":subprocess.check_output(["lscpu"],text=True),"numa_maps":read("/proc/self/status"),"parameters":vars(a)|{"out":str(a.out)}}
    if a.perf:
        env["perf_scope"]="whole_process_setup_measurement_validation"
        env["perf_version"]=subprocess.check_output(["perf","--version"],text=True)
    (a.out/"environment.json").write_text(json.dumps(env,indent=2)+"\n")
    matrix=list(itertools.product(*dims))
    groups={};total=0
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"seed","case_id",*METRICS])
        for trial in range(a.trials):
            seed=20261209+trial
            cases=matrix.copy();random.Random(seed).shuffle(cases)
            for mode,transport,w,k,rate,workload,wr,cap,batch in cases:
                clients=w*a.clients_per_worker
                dim=[mode,transport,w,clients,k,rate,a.duration_ms,workload,wr,cap,batch,int(a.pin),a.first_touch]
                total+=1
                cmd=[str(binpath),*map(str,dim),str(seed)]
                if a.perf:
                    cmd=["perf","stat","--no-big-num","-x",";","-e","cycles,instructions,cache-misses,context-switches,cpu-migrations,task-clock","-o",str(a.out/f"perf-{total}.csv"),"--",*cmd]
                try:line=subprocess.check_output(cmd,text=True,timeout=a.timeout)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                    print("FAILED",cmd,flush=True);raise
                if a.perf:
                    perf_text=(a.out/f"perf-{total}.csv").read_text()
                    if "<not supported>" in perf_text or "<not counted>" in perf_text:
                        raise RuntimeError("unavailable perf counter")
                vals=next(csv.reader([line.strip()]))
                if len(vals)!=len(METRICS):raise RuntimeError("bad result: "+line)
                row=dict(zip(METRICS,map(float,vals)))
                if row["offered"]!=rate*a.duration_ms//1000 or row["completed"]+row["rejected"]!=row["offered"] or row["in_window"]>row["completed"]:raise RuntimeError("accounting mismatch")
                writer.writerow([*dim,seed,total,*vals]);f.flush()
                groups.setdefault(tuple(dim),[]).append(row)
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f)
        writer.writerow([*DIMS,"trials",*[m+"_median" for m in METRICS],"rejection_pct_median","p999_sample_adequate","completion_ops_sec_min","completion_ops_sec_max"])
        for key,rows in sorted(groups.items()):
            # Zero-completion trials have no latency distribution; flag rather than treat zero as latency.
            valid=[r for r in rows if r["completed"]>0]
            vals=[]
            for m in METRICS:
                subset=valid if m in ("p50_e2e_ns","p99_e2e_ns","p999_e2e_ns","p99_attempt_to_finish_ns","cpu_ns_per_completed") else rows
                vals.append(statistics.median(r[m] for r in subset) if subset else "")
            writer.writerow([*key,len(rows),*vals,statistics.median(100*r["rejected"]/r["offered"] for r in rows),int(min(r["completed"] for r in rows)>=100000),min(r["completion_ops_sec"] for r in rows),max(r["completion_ops_sec"] for r in rows)])
    print(f"PASS: {total} runs; offered {int(sum(r['offered'] for rows in groups.values() for r in rows))}; completed {int(sum(r['completed'] for rows in groups.values() for r in rows))}; rejected {int(sum(r['rejected'] for rows in groups.values() for r in rows))}")
if __name__=="__main__":main()
