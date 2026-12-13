#!/usr/bin/env python3
"""EXP-002: reproducible representation comparison; logical memory is not RSS."""
import argparse,csv,hashlib,itertools,json,os,pathlib,platform,random,statistics,subprocess
P=pathlib.Path
DIMS="columns keys ops write_pct old_read_pct hold_ops gc_every hot_pct sample_every hot_shift_ops".split()
METRICS="ops_sec writes reads old_reads latest_p99_ns snapshot_p99_ns update_p99_ns latest_samples snapshot_samples update_samples gc_calls gc_ns retained_bytes peak_bytes appended_version_bytes after_gc_bytes reclaimed_versions checksum checkpoints_created shrinks grows max_replay gc_p99_ns peak_rss_kib".split()
def ints(s):return [int(x) for x in s.split(",")]
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--columns",type=ints,default=[8,32]);p.add_argument("--keys",type=ints,default=[1024])
    p.add_argument("--ops",type=int,default=200000);p.add_argument("--write-pct",type=ints,default=[20,80])
    p.add_argument("--old-read-pct",type=ints,default=[50]);p.add_argument("--hold-ops",type=ints,default=[0,10000])
    p.add_argument("--gc-every",type=int,default=1000);p.add_argument("--hot-pct",type=ints,default=[0,50])
    p.add_argument("--sample-every",type=int,default=8);p.add_argument("--trials",type=int,default=3)
    p.add_argument("--hot-shift-ops",type=ints,default=[0,20000]);p.add_argument("--adaptive-max",type=int,default=128);p.add_argument("--checkpoint-intervals",type=ints,default=[8,32,128]);p.add_argument("--sanitize",action="store_true");p.add_argument("--out",type=P,required=True)
    a=p.parse_args()
    if platform.system()!="Linux":p.error("Linux required for comparable ru_maxrss units")
    if not 8<=a.adaptive_max<=65536 or min(a.hot_shift_ops)<0 or len(set(a.hot_shift_ops))!=len(a.hot_shift_ops):p.error("invalid adaptive interval or shift")
    if a.trials<1 or not a.checkpoint_intervals or min(a.checkpoint_intervals)<1 or max(a.checkpoint_intervals)>65536 or len(set(a.checkpoint_intervals))!=len(a.checkpoint_intervals):p.error("invalid trials or checkpoint intervals")
    if a.out.exists() and any(a.out.iterdir()):p.error("output must be empty")
    a.out.mkdir(parents=True,exist_ok=True)
    src=P(__file__).with_name("bench.cpp");binary=(a.out/"bench").resolve()
    cxx=os.environ.get("CXX","g++")
    flags=["-std=c++20","-Wall","-Wextra","-Werror"]+(["-O1","-g","-fsanitize=address,undefined","-fno-omit-frame-pointer","-no-pie"] if a.sanitize else ["-O3","-DNDEBUG"])
    subprocess.run([cxx,*flags,str(src),"-o",str(binary)],check=True)
    subprocess.run([str(binary),"--self-test"],check=True,timeout=60)
    rev=subprocess.run(["git","rev-parse","HEAD"],capture_output=True,text=True)
    (a.out/"environment.json").write_text(json.dumps({"platform":platform.platform(),"git_commit":rev.stdout.strip(),"source_sha256":hashlib.sha256(src.read_bytes()).hexdigest(),"runner_sha256":hashlib.sha256(P(__file__).read_bytes()).hexdigest(),"compiler":subprocess.check_output([cxx,"--version"],text=True),"flags":flags,"cpu_affinity":sorted(os.sched_getaffinity(0)) if hasattr(os,"sched_getaffinity") else None,"lscpu":subprocess.check_output(["lscpu"],text=True) if platform.system()=="Linux" else None,"parameters":vars(a)|{"out":str(a.out)}},indent=2)+"\n")
    matrix=list(itertools.product(a.columns,a.keys,[a.ops],a.write_pct,a.old_read_pct,a.hold_ops,[a.gc_every],a.hot_pct,[a.sample_every],a.hot_shift_ops,[("full",0),("undo",0)]+[("hybrid",n) for n in a.checkpoint_intervals]+[("adaptive",a.adaptive_max)]))
    groups={};pairs={};count=0
    integer_fields=METRICS[1:]
    with (a.out/"raw.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"mode","checkpoint_interval","seed",*METRICS])
        for trial in range(a.trials):
            seed=20261209+trial;cases=matrix.copy();random.Random(seed).shuffle(cases)
            for *dim,(mode,gap) in cases:
                cmd=[str(binary),mode,*map(str,dim[:-1]),str(seed),str(gap),str(dim[-1])]
                try:line=subprocess.check_output(cmd,text=True,timeout=180)
                except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
                    print("FAILED",cmd,flush=True);raise
                vals=next(csv.reader([line.strip()]))
                if len(vals)!=len(METRICS):raise RuntimeError("invalid result "+line)
                row=dict(zip(METRICS,vals));row["ops_sec"]=float(row["ops_sec"])
                for m in integer_fields:row[m]=int(row[m])
                if row["writes"]+row["reads"]!=a.ops or row["old_reads"]>row["reads"]:raise RuntimeError("operation accounting")
                if row["after_gc_bytes"]!=dim[1]*(8+8*dim[0]):raise RuntimeError("GC retained unexpected logical versions")
                if mode in ("hybrid","adaptive") and row["max_replay"]>gap:raise RuntimeError("replay bound")
                if row["peak_bytes"]<row["retained_bytes"]:raise RuntimeError("invalid peak")
                writer.writerow([*dim,mode,gap,seed,*vals]);f.flush();count+=1
                groups.setdefault((*dim,mode,gap),[]).append(row)
                pair=pairs.setdefault((*dim,seed),{})
                if (mode,gap) in pair:raise RuntimeError("duplicate matrix case")
                pair[(mode,gap)]=tuple(row[k] for k in ("writes","reads","old_reads","checksum","after_gc_bytes"))
    if any(len(v)!=3+len(a.checkpoint_intervals) or len(set(v.values()))!=1 for v in pairs.values()):raise RuntimeError("matched snapshots/final checksum differ")
    report_metrics=[m for m in METRICS if m!="checksum"]
    with (a.out/"summary.csv").open("w",newline="") as f:
        writer=csv.writer(f);writer.writerow([*DIMS,"mode","checkpoint_interval","trials",*[m+"_median" for m in report_metrics],"ops_sec_min","ops_sec_max"])
        for key,rows in sorted(groups.items()):
            vals=[]
            for m in report_metrics:
                sample_field={"latest_p99_ns":"latest_samples","snapshot_p99_ns":"snapshot_samples","update_p99_ns":"update_samples"}.get(m)
                valid=[r[m] for r in rows if not sample_field or r[sample_field]>0]
                vals.append(statistics.median(valid) if valid else "")
            writer.writerow([*key,len(rows),*vals,min(r["ops_sec"] for r in rows),max(r["ops_sec"] for r in rows)])
    for key,rows in sorted(groups.items()):
        med=lambda m:statistics.median(r[m] for r in rows)
        print(f"CASE columns={key[0]} keys={key[1]} write={key[3]} hold={key[5]} hot={key[7]} "
              f"shift={key[9]} mode={key[10]} gap={key[11]} ops={med('ops_sec'):.0f} peak={med('peak_bytes'):.0f} "
              f"append={med('appended_version_bytes'):.0f} old_p99={med('snapshot_p99_ns'):.0f} "
              f"old_samples={med('snapshot_samples'):.0f} rss_kib={med('peak_rss_kib'):.0f} "
              f"gc_p99={med('gc_p99_ns'):.0f} cps={med('checkpoints_created'):.0f} "
              f"shrinks={med('shrinks'):.0f} grows={med('grows'):.0f} replay={med('max_replay'):.0f}")
    print(f"PASS: {count} runs; {len(pairs)} matched workloads; {count*a.ops} operations")
if __name__=="__main__":main()
