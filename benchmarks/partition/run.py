#!/usr/bin/env python3
"""Held-out native replay: layout, ordered concat, pinned-snapshot GC."""
import argparse,csv,itertools,json,os,pathlib,platform,random,statistics,subprocess,tempfile
from evaluate import evaluate
P=pathlib.Path
METRICS='committed aborted writes elapsed_ns p99_ns read_p99_ns write_p99_ns gc_visits gc_removed gc_ns gc_pending wal_bytes wal_syncs digest'.split()
LAYOUTS=[('hash','heap'),('balanced','heap'),('trained','heap'),('guarded','heap'),('balanced','concat'),('trained','concat')]
def digest(rows):
    v=14695981039346656037
    for row in rows:
        for item in row:v=((v^item)*1099511628211)&((1<<64)-1)
    return v
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=P,required=True);p.add_argument('--out',type=P,required=True)
    for key,default in [('pairs',2048),('shards',8),('clients',8),('ops',128),('span',256),('limit',32),('trials',2)]:p.add_argument('--'+key,type=int,default=default)
    p.add_argument('--suite',choices=['layout','gc','both'],default='both');p.add_argument('--data-dir',type=P)
    a=p.parse_args()
    if not (16<=a.pairs<=16000 and 2<=a.shards<=min(64,a.pairs) and 1<=a.clients<=64 and 16<=a.ops<=100000 and 1<=a.limit<=1024 and a.limit<=a.span<=a.pairs and 1<=a.trials<=30):p.error('dimensions')
    if a.out.exists() and any(a.out.iterdir()):p.error('output not empty')
    a.out.mkdir(parents=True,exist_ok=True)
    env={k:str(v) if isinstance(v,P) else v for k,v in vars(a).items()};env.update(platform=platform.platform(),affinity=sorted(os.sched_getaffinity(0)),cpu=subprocess.check_output(['lscpu'],text=True))
    for path in ('/sys/fs/cgroup/cpu.max','/sys/fs/cgroup/memory.max'):
        try:env[path]=P(path).read_text().strip()
        except OSError:env[path]=None
    (a.out/'environment.json').write_text(json.dumps(env,indent=2))
    groups=[]
    if a.suite in ('layout','both'):
        for work,writes in itertools.product(('uniform','cluster','moving','singleton'),(20,80)):groups.append(('layout',work,writes,[(lay,merge,'full',0) for lay,merge in LAYOUTS]))
    if a.suite in ('gc','both'):
        for work in ('uniform','singleton'):groups.append(('gc',work,80,[('balanced','concat',gc,hold) for gc,hold in itertools.product(('full','dirty','budget'),(0,1))]))
    fields=['suite','workload','write_pct','trial','layout','merge','gc','hold'];all_rows=[];plans_log=[]
    with (a.out/'raw.csv').open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=fields+METRICS+['tps']);writer.writeheader()
        for trial in range(a.trials):
            ordered=groups.copy();random.Random(20261214+trial).shuffle(ordered)
            for suite,work,writes,configs in ordered:
                rows,plans,decision=evaluate(a.pairs,a.shards,a.clients,a.ops,20261214+trial,work,writes,a.span,a.limit)
                plans_log.append(dict(suite=suite,workload=work,write_pct=writes,trial=trial,plans=plans,decision=decision));(a.out/'plans.json').write_text(json.dumps(plans_log,indent=2))
                configs=configs.copy();random.Random(20261214+trial+writes).shuffle(configs)
                with tempfile.TemporaryDirectory(prefix='rdb-partition-',dir=a.data_dir) as root:
                    root=P(root);trace_file=root/'trace';trace_file.write_text(''.join(' '.join(map(str,row))+'\n' for row in rows));expected=digest(rows)
                    for j,(layout,merge,gc,hold) in enumerate(configs):
                        cuts=root/'cuts';cuts.write_text(''.join(str(c)+'\n' for c in ([] if layout=='hash' else plans[layout]['cuts'])))
                        db=root/str(j);db.mkdir();cmd=[str(a.binary.resolve()),str(db),str(trace_file),str(cuts),*map(str,[a.shards,a.pairs,a.clients,a.ops,a.span,a.limit,gc,hold,merge])]
                        values=list(map(int,subprocess.check_output(cmd,text=True,timeout=120).strip().split(',')))
                        if len(values)!=len(METRICS):raise RuntimeError('output format')
                        r=dict(zip(METRICS,values))
                        if r['digest']!=expected or r['committed']+r['aborted']!=a.clients*a.ops or r['writes']>r['committed'] or not r['elapsed_ns']:raise RuntimeError('accounting')
                        r.update(dict(zip(fields,[suite,work,writes,trial,layout,merge,gc,hold])));r['tps']=r['committed']*1e9/r['elapsed_ns'];writer.writerow(r);f.flush();all_rows.append(r)
    dims=[k for k in fields if k!='trial'];summary=[]
    for key in sorted({tuple(r[k] for k in dims) for r in all_rows}):
        selected=[r for r in all_rows if tuple(r[k] for k in dims)==key];med=lambda name:statistics.median(r[name] for r in selected)
        row=dict(zip(dims,key));row.update(tps=med('tps'),p99_us=med('p99_ns')/1000,write_p99_us=med('write_p99_ns')/1000,abort_pct=100*med('aborted')/(a.clients*a.ops),gc_visits=med('gc_visits'),gc_pending=med('gc_pending'));summary.append(row);print('CASE '+json.dumps(row),flush=True)
    with (a.out/'summary.csv').open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(summary[0]));writer.writeheader();writer.writerows(summary)
    print(f"PASS {len(all_rows)} runs {sum(r['committed'] for r in all_rows)} committed {sum(r['aborted'] for r in all_rows)} aborted; exact trace/snapshot/reopen oracles",flush=True)
if __name__=='__main__':main()
