#!/usr/bin/env python3
"""Routing/CC ablation with optional global witness."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,statistics,subprocess
P=pathlib.Path
def ints(s):return [int(v) for v in s.split(",")]
DIMS="mode workers clients keys width cross_pct hot_pct write_pct rate duration_ms capacity pin".split()+["switch_pct","witness"]
METRICS="offered committed aborted rejected in_window cross_offered cross_committed write_offered write_committed routed occ first_routed second_routed first_aborted second_aborted completion_tps window_tps p99_ns commit_p99_ns abort_p99_ns local_p99_ns cross_p99_ns lag_p99_ns drain_ns cpu_ns_per_commit".split()
def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name,default in [("workers",[1,2,4]),("keys",[4096]),("width",[2,8]),("cross",[0,25,100]),("hot",[0,90]),("writes",[50,100]),("rates",[100000,500000]),("capacity",[64])]:
        p.add_argument("--"+name,type=ints,default=default)
    p.add_argument("--witness",type=ints,default=[0,1]);p.add_argument("--modes",default="direct_lock,direct_occ,routed_lock,routed_occ,adaptive,key_cc,queue_lock,key_adaptive")
    p.add_argument("--shift",action="store_true",help="Switch hot probability from h to 100-h halfway through scheduled trace")
    p.add_argument("--duration-ms",type=int,default=50);p.add_argument("--trials",type=int,default=2)
    p.add_argument("--pin",action="store_true");p.add_argument("--tsan",action="store_true");p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if a.out.exists() and any(a.out.iterdir()):p.error("output not empty")
    if not 1<=a.trials<=30 or any(not v or len(v)!=len(set(v)) for v in [a.workers,a.keys,a.width,a.cross,a.hot,a.writes,a.rates,a.capacity]):p.error("matrix")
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
    modes=a.modes.split(",")
    if not set(modes)<={"direct_lock","direct_occ","routed_lock","routed_occ","adaptive","key_cc","queue_lock","key_adaptive"} or len(modes)!=len(set(modes)) or not a.witness or not set(a.witness)<={0,1} or len(a.witness)!=len(set(a.witness)):p.error("modes/witness")
    cases=[]
    for w,k,width,cross,hot,wr,rate,cap in itertools.product(a.workers,a.keys,a.width,a.cross,a.hot,a.writes,a.rates,a.capacity):
        if cross and w==1:continue
        for mode,witness in itertools.product(modes,a.witness):
            cases.append((mode,w,w,k,width,cross,hot,wr,rate,a.duration_ms,cap,int(a.pin),100-hot if a.shift else hot,witness))
    if not cases:p.error("empty matrix")
    results={};digests={};total=0
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow(DIMS+["total_threads","seed"]+METRICS+["trace_digest"])
        for trial in range(a.trials):
            seed=20261214+trial;order=cases.copy();random.Random(seed).shuffle(order)
            for dim in order:
                cmd=[str(binary),*map(str,dim[:-2]),str(seed),*map(str,dim[-2:])]
                line=subprocess.check_output(cmd,text=True,timeout=120).strip();vals=line.split(",")
                if len(vals)!=len(METRICS)+1:raise RuntimeError("result format")
                digest=int(vals.pop());key=(seed,*dim[1:-1])
                if digests.setdefault(key,digest)!=digest:raise RuntimeError("different trace")
                row=dict(zip(METRICS,map(float,vals)))
                mode=dim[0];o=row["offered"];c=row["committed"];b=row["aborted"];r=row["rejected"]
                if o!=dim[8]*dim[9]//1000 or o!=c+b+r or row["in_window"]>c or row["cross_committed"]>row["cross_offered"] or row["write_committed"]>row["write_offered"]:raise RuntimeError("accounting")
                if row["routed"]!=row["first_routed"]+row["second_routed"] or b!=row["first_aborted"]+row["second_aborted"] or b>row["occ"]:raise RuntimeError("path accounting")
                if mode in ("direct_lock","direct_occ","adaptive","key_cc","queue_lock","key_adaptive") and r:raise RuntimeError("unexpected ingress loss")
                if (mode.endswith("_lock") or mode=="queue_lock") and (b or row["occ"]):raise RuntimeError("pessimistic abort")
                if mode.endswith("_occ") and row["occ"]!=c+b:raise RuntimeError("optimistic path")
                if mode.startswith("routed") and row["routed"]!=c+b:raise RuntimeError("routed path")
                if (mode.startswith("direct") or mode=="key_cc") and row["routed"]:raise RuntimeError("direct route")
                if not dim[5] and row["cross_offered"]:raise RuntimeError("local trace")
                if dim[5]==100 and row["cross_offered"]!=o:raise RuntimeError("cross trace")
                if mode in ("adaptive","queue_lock","key_adaptive") and dim[5]==100 and row["routed"]:raise RuntimeError("cross routed")
                writer.writerow([*dim,dim[1]+dim[2],seed,*vals,digest]);f.flush();results.setdefault(dim,[]).append(row);total+=1
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow(DIMS+["total_threads","trials"]+[m+"_median" for m in METRICS]+["abort_pct","reject_pct","routed_pct","occ_pct","screen_pass"])
        for dim,rows in sorted(results.items()):
            med=lambda m:statistics.median(r[m] for r in rows)
            vals=[]
            for m in METRICS:
                subset=rows
                if m=="p99_ns":subset=[r for r in rows if r["committed"]+r["aborted"]]
                if m in ("commit_p99_ns","cpu_ns_per_commit"):subset=[r for r in rows if r["committed"]]
                if m=="abort_p99_ns":subset=[r for r in rows if r["aborted"]]
                if m=="local_p99_ns":subset=[r for r in rows if r["committed"]>r["cross_committed"]]
                if m=="cross_p99_ns":subset=[r for r in rows if r["cross_committed"]]
                vals.append(statistics.median(r[m] for r in subset) if subset else "")
            ratio=lambda m:statistics.median(100*r[m]/r["offered"] for r in rows)
            abort,reject,routed,occ=map(ratio,("aborted","rejected","routed","occ"))
            passed=all(r["in_window"]>=.99*r["offered"] and r["p99_ns"]<=1000000 for r in rows)
            writer.writerow([*dim,dim[1]+dim[2],len(rows),*vals,abort,reject,routed,occ,int(passed)])
            print(f"CASE {dim[0]} threads={dim[1]+dim[2]} keys={dim[3]} width={dim[4]} cross={dim[5]} hot={dim[6]}->{dim[-2]} witness={dim[-1]} writes={dim[7]} rate={dim[8]} window_tps={med('window_tps'):.0f} abort={abort:.2f} reject={reject:.2f} routed={routed:.2f} occ={occ:.2f} p99_us={med('p99_ns')/1000:.2f} first_routed={med('first_routed'):.0f} second_routed={med('second_routed'):.0f} screen={int(passed)}",flush=True)
    sums={m:int(sum(r[m] for rows in results.values() for r in rows)) for m in ("offered","committed","aborted","rejected","cross_committed","routed","occ")}
    print(f"PASS {total} runs {json.dumps(sums)} serial history (ticket or dependency graph) and exact final-state oracle",flush=True)
if __name__=="__main__":main()
