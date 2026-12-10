#!/usr/bin/env python3
"""Separately reported frozen holdout; never changes the primary denominator."""
import argparse,concurrent.futures,hashlib,json,random
from pathlib import Path
from trials_v3 import run_one,ROOT,PUBLIC


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--tag',default='holdout-cited-v3-v2')
    ap.add_argument('--seed',type=int,default=20261029)
    args=ap.parse_args()
    source=ROOT/'benchmarks/quality85/contract/holdout.json'
    tasks=json.loads(source.read_text())['tasks']
    assert len(tasks)==8
    preflight=PUBLIC/'harness-preflight-v3.json'
    for name,digest in json.loads(preflight.read_text())['harness_files_sha256'].items():
        assert hashlib.sha256((Path(__file__).parent/name).read_bytes()).hexdigest()==digest,'Frozen harness changed: '+name
    jobs=[(task,engine,1,args.tag,'http://127.0.0.1:19433/mcp') for task in tasks for engine in ['grepmesh','xerj']]
    random.Random(args.seed).shuffle(jobs)
    schedule=PUBLIC/(args.tag+'-schedule.json')
    existing_schedule=json.loads(schedule.read_text()) if schedule.exists() else None
    PUBLIC.mkdir(parents=True,exist_ok=True)
    schedule_data={'role':'separate holdout; excluded from primary denominator',
        'seed':args.seed,'concurrency':2,'holdout_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),
        'harness_preflight_sha256':hashlib.sha256(preflight.read_bytes()).hexdigest(),
        'holdout_runner_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'schedule':[{'order':n,'task_id':x[0]['id'],'engine':x[1],'pass':1} for n,x in enumerate(jobs,1)]}
    if existing_schedule is not None:
        assert existing_schedule==schedule_data,'Frozen schedule changed; do not resume'
    else:
        schedule.write_text(json.dumps(schedule_data,indent=2)+'\n')
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda job:run_one(*job),jobs))


if __name__=='__main__':main()

