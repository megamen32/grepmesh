#!/usr/bin/env python3
"""Consume completed receipts once; do not rerun or replace trials/judges."""
import argparse,json,pathlib,sys,time
sys.path.insert(0,str(pathlib.Path(__file__).resolve().parent))
import grade
p=argparse.ArgumentParser();p.add_argument('--model',required=True);p.add_argument('--tag',default='final-v1');p.add_argument('--batch',type=int,default=8);p.add_argument('--out',type=pathlib.Path,required=True);p.add_argument('--resume-unstarted',action='store_true');p.add_argument('--holdout',action='store_true');a=p.parse_args();target=16 if a.holdout else 96
a.out.mkdir(parents=True,exist_ok=True); ledger=a.out/'scheduled.private.json'
if ledger.exists():
 if not a.resume_unstarted:raise SystemExit('Existing schedule: inspect result/state; never silently replay judge')
 scheduled=grade.read(ledger);all_mappings=grade.read(a.out/'mapping.private.json');all_grades=grade.read(a.out/'grades.blind.json')
else:
 scheduled=[];all_mappings=[];all_grades=[];grade.write(ledger,scheduled)
while len(all_grades)<target:
 done={m['trial_id'] for m in all_mappings};pending=[i for i in scheduled if i not in done]
 if pending:
  directory=a.out/f'batch-{len(all_grades):03}'
  if directory.exists() and any(directory.iterdir()):raise SystemExit('Pending batch has artifacts: inspect existing judge outcome; never replay')
 ready=[]
 for f in sorted((grade.BASE/'runs').glob(a.tag+'-*.json')):
  try:r=grade.read(f)
  except ValueError:continue
  if 'trial_id' in r and r['trial_id'] not in scheduled:ready.append(r['trial_id'])
 if not pending and len(ready)<a.batch and len(scheduled)+len(ready)<target:
  time.sleep(5);continue
 batch=pending if pending else ready[:a.batch];directory=a.out/f'batch-{len(all_grades):03}'
 if not pending:scheduled+=batch;grade.write(ledger,scheduled)
 grade.prepare(a.tag,directory,batch,'holdout.json' if a.holdout else 'tasks.json')
 grade.judge(directory,a.model,a.batch)
 maps=grade.read(directory/'mapping.private.json');grades=grade.read(directory/'grades.blind.json')
 # Preserve full independently issued grades while making IDs globally unique.
 prefix=directory.name+'-'
 for row in maps:row['blind_id']=prefix+row['blind_id']
 for row in grades:row['blind_id']=prefix+row['blind_id']
 all_mappings+=maps;all_grades+=grades
 grade.write(a.out/'mapping.private.json',all_mappings);grade.write(a.out/'grades.blind.json',all_grades)
 if len(all_grades)==target:
  grade.finalize(a.out,grade.BASE/'grading'/f'{a.tag}-grades.json')
 print(json.dumps({'scheduled':len(scheduled),'graded':len(all_grades)}),flush=True)
