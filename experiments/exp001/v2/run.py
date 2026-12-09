#!/usr/bin/env python3
"""EXP-001 v2: reproducible closed-loop matrix; no timing claims from CI."""
import argparse
import csv
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import random
import statistics
import subprocess

FIELDS = ("mode transport workers clients threads keys ops workload seed write_pct pin stripes "
          "sample_every verify ops_sec p50_ns p95_ns p99_ns p999_ns samples cpu_ns_per_op final_writes").split()
DIMS = ("mode transport workers clients threads keys ops workload write_pct pin stripes sample_every verify").split()
METRICS = ("ops_sec p50_ns p95_ns p99_ns p999_ns cpu_ns_per_op").split()
CASES = [("direct", "scan")] + list(itertools.product(("shared", "affinity", "owner"), ("scan", "queue")))

def integers(text):
    return [int(x) for x in text.split(",")]

def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workers", type=integers, default=[1, 2])
    p.add_argument("--clients-per-worker", type=integers, default=[1])
    p.add_argument("--keys", type=integers, default=[65536])
    p.add_argument("--write-pct", type=integers, default=[20])
    p.add_argument("--workloads", default="uniform,local,zipf,hot")
    p.add_argument("--ops", type=int, default=250000)
    p.add_argument("--trials", type=int, default=5)
    p.add_argument("--sample-every", type=int, default=16)
    p.add_argument("--stripes", type=int, default=256)
    p.add_argument("--pin", action="store_true")
    p.add_argument("--verify", action="store_true")
    p.add_argument("--tsan", action="store_true")
    p.add_argument("--timeout", type=int, default=180)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    workloads = a.workloads.split(",")
    if not set(workloads) <= {"uniform", "hot", "zipf", "local"}:
        p.error("invalid workload")
    if min(a.workers+a.clients_per_worker+a.keys+[a.trials,a.sample_every,a.stripes,a.timeout]) < 1:
        p.error("positive parameters required")
    if min(a.write_pct)<0 or max(a.write_pct)>100 or not 64<=a.ops<=10000000 or a.sample_every>a.ops:
        p.error("invalid write ratio, operation count or sample interval")
    if min(a.keys)<max(a.workers) or max(a.workers)>256 or max(a.workers)*max(a.clients_per_worker)>1024:
        p.error("invalid worker/client/key counts")
    if any(len(x)!=len(set(x)) for x in (a.workers,a.clients_per_worker,a.keys,a.write_pct,workloads)):
        p.error("duplicate matrix values")
    if platform.system()!="Linux":
        p.error("v2 requires Linux")
    affinity=sorted(os.sched_getaffinity(0))
    if a.pin and max(a.workers)*(1+max(a.clients_per_worker))>len(affinity):
        p.error("pin requires a distinct allowed logical CPU for each client and worker")
    if a.verify and max(a.workers)*max(a.clients_per_worker)*(a.ops+min(a.ops//5,10000))>100000:
        p.error("history exceeds 100000 operations")
    if a.out.exists() and any(a.out.iterdir()):
        p.error("output directory must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    src=Path(__file__).with_name("bench.cpp")
    binary=(a.out/"bench").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-pthread","-Wall","-Wextra","-Werror"]
    flags += ["-O1","-g","-fsanitize=thread","-fno-omit-frame-pointer"] if a.tsan else ["-O3","-DNDEBUG"]
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    commit=subprocess.run(["git","rev-parse","HEAD"],capture_output=True,text=True)
    env={"platform":platform.platform(),"affinity":affinity,"cpu_quota":read("/sys/fs/cgroup/cpu.max"),
         "memory_max":read("/sys/fs/cgroup/memory.max"),"compiler":subprocess.check_output([cxx,"--version"],text=True),
         "flags":flags,"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),
         "runner_sha256":hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
         "git_commit":commit.stdout.strip() if commit.returncode==0 else None,
         "lscpu":subprocess.check_output(["lscpu"],text=True),"parameters":vars(a)|{"out":str(a.out)}}
    (a.out/"environment.json").write_text(json.dumps(env,indent=2)+"\n")
    matrix=list(itertools.product(a.workers,a.clients_per_worker,a.keys,a.write_pct,workloads,CASES))
    rows=[]
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=FIELDS)
        writer.writeheader()
        for trial in range(a.trials):
            cases=matrix.copy()
            seed=20261209+trial
            random.Random(seed).shuffle(cases)
            for w,ratio,keys,write,workload,(mode,transport) in cases:
                args=[mode,w,w*ratio,keys,a.ops,workload,seed,write,int(a.pin),transport,a.sample_every,a.stripes,int(a.verify)]
                cmd=[str(binary),*map(str,args)]
                try:
                    line=subprocess.check_output(cmd,text=True,timeout=a.timeout)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                    print("FAILED:",cmd,flush=True)
                    raise
                values=next(csv.reader([line.strip()]))
                if len(values)!=len(FIELDS):
                    raise RuntimeError(f"bad CSV record: {line!r}")
                row=dict(zip(FIELDS,values))
                writer.writerow(row)
                f.flush()
                rows.append(row)
    checks={}
    for row in rows:
        key=tuple(row[k] for k in ("workers","clients","keys","ops","workload","seed","write_pct"))
        checks.setdefault(key,set()).add(row["final_writes"])
    if any(len(v)!=1 for v in checks.values()):
        raise RuntimeError("matched workloads disagree on write count")
    groups={}
    for row in rows:
        groups.setdefault(tuple(row[k] for k in DIMS),[]).append(row)
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f)
        writer.writerow([*DIMS,"trials",*[m+"_median" for m in METRICS],"ops_sec_min","ops_sec_max","samples_min","p999_tail_observations_min","p999_reliable"])
        for key,group in sorted(groups.items()):
            if len(group)!=a.trials:
                raise RuntimeError("incomplete group")
            vals=[float(r["ops_sec"]) for r in group]
            samples=min(int(r["samples"]) for r in group)
            writer.writerow([*key,len(group),*[statistics.median(float(r[m]) for r in group) for m in METRICS],
                             min(vals),max(vals),samples,samples//1000,int(samples>=100000)])
    print(f"PASS: {len(rows)} runs, {sum(int(r['clients'])*int(r['ops']) for r in rows)} measured operations; results in {a.out}")

if __name__=="__main__":
    main()
