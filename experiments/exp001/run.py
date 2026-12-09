#!/usr/bin/env python3
import argparse, csv, io, json, os, pathlib, platform, random, statistics, subprocess
p=argparse.ArgumentParser()
p.add_argument('--workers', default='1,2,4,8,16,32')
p.add_argument('--clients-per-worker', type=int, default=1)
p.add_argument('--keys', type=int, default=65536)
p.add_argument('--ops', type=int, default=100000)
p.add_argument('--trials', type=int, default=5)
p.add_argument('--out', type=pathlib.Path, default=pathlib.Path('results/exp001'))
a=p.parse_args()
if a.trials<1 or a.clients_per_worker<1: p.error('positive trials and clients required')
a.out.mkdir(parents=True, exist_ok=True)
src=pathlib.Path(__file__).with_name('bench.cpp')
binpath=(a.out/'bench').resolve()
cxx=os.environ.get('CXX','g++')
flags=['-std=c++20','-O3','-DNDEBUG','-pthread','-Wall','-Wextra','-Werror']
subprocess.run([cxx,*flags,str(src),'-o',str(binpath)],check=True)
def read(path):
    try:return pathlib.Path(path).read_text().strip()
    except OSError:return None
env={'platform':platform.platform(),'cpu_count':os.cpu_count(),'affinity':sorted(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,'cpu_quota':read('/sys/fs/cgroup/cpu.max'),'compiler':subprocess.check_output([cxx,'--version'],text=True).splitlines()[0],'flags':flags,'parameters':vars(a)|{'out':str(a.out)}}
if platform.system()=='Linux':
    env['lscpu']=subprocess.check_output(['lscpu'],text=True)
(a.out/'environment.json').write_text(json.dumps(env,indent=2)+'\n')
fields='mode workers clients keys ops workload seed ops_sec p50_ns p95_ns p99_ns samples final_writes'.split()
rows=[]
with (a.out/'raw.csv').open('w',newline='') as f:
    writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader()
    for trial in range(a.trials):
        cases=[(w,workload,mode) for w in map(int,a.workers.split(',')) for workload in ('uniform','hot') for mode in ('shared','affinity','owner')]
        random.Random(20261209+trial).shuffle(cases)
        for w,workload,mode in cases:
            args=[mode,str(w),str(w*a.clients_per_worker),str(a.keys),str(a.ops),workload,str(20261209+trial)]
            line=subprocess.check_output([str(binpath),*args],text=True,timeout=180)
            row=next(csv.DictReader(io.StringIO(line),fieldnames=fields));writer.writerow(row);f.flush();rows.append(row)
# Verify identical operation counts for matched workloads; final sum includes warmup.
for key in {(r['workers'],r['workload'],r['seed']) for r in rows}:
    assert len({r['final_writes'] for r in rows if (r['workers'],r['workload'],r['seed'])==key})==1
metrics=['ops_sec','p50_ns','p95_ns','p99_ns']
with (a.out/'summary.csv').open('w',newline='') as f:
    writer=csv.writer(f);writer.writerow(['workers','workload','mode','trials',*[m+'_median' for m in metrics],'ops_sec_min','ops_sec_max'])
    for w in sorted(set(int(r['workers']) for r in rows)):
        for workload in ('uniform','hot'):
            for mode in ('shared','affinity','owner'):
                group=[r for r in rows if int(r['workers'])==w and r['workload']==workload and r['mode']==mode]
                vals=[float(r['ops_sec']) for r in group]
                writer.writerow([w,workload,mode,len(group),*[round(statistics.median(float(r[m]) for r in group),2) for m in metrics],min(vals),max(vals)])
print((a.out/'summary.csv').read_text())
