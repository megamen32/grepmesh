#!/usr/bin/env python3
"""Grade new v2 trials once, preserving every trial and judge artifact."""
import argparse,json,pathlib,time
import grade_v2 as grade

p=argparse.ArgumentParser();p.add_argument('--model',required=True);p.add_argument('--tag',default='compact-v2');p.add_argument('--batch',type=int,default=8);p.add_argument('--out',type=pathlib.Path,required=True);p.add_argument('--resume-unstarted',action='store_true');p.add_argument('--target',type=int,choices=[4,96],default=96);a=p.parse_args()
if not a.tag.endswith('v2'):raise SystemExit('Only separately versioned v2 trials')
a.out.mkdir(parents=True,exist_ok=True);ledger=a.out/'scheduled.private.json'
if ledger.exists():
 if not a.resume_unstarted:raise SystemExit('Existing schedule: inspect state; never replay a judge')
 scheduled=grade.v1.read(ledger)
 all_mappings=grade.v1.read(a.out/'mapping.private.json') if (a.out/'mapping.private.json').exists() else []
 all_grades=grade.v1.read(a.out/'grades.blind.json') if (a.out/'grades.blind.json').exists() else []
else:
 scheduled=[];all_mappings=[];all_grades=[];grade.v1.write(ledger,scheduled)
while len(all_grades)<a.target:
 done={m['trial_id'] for m in all_mappings};pending=[i for i in scheduled if i not in done]
 directory=a.out/f'batch-{len(all_grades):03}'
 if pending and directory.exists() and any(directory.iterdir()):raise SystemExit('Pending judge has artifacts: inspect outcome, never replay')
 ready=[]
 for f in sorted((grade.BASE/'runs').glob(a.tag+'-*.json')):
  try:r=grade.v1.read(f)
  except ValueError:continue
  if 'trial_id' in r and r['trial_id'] not in scheduled:ready.append(r['trial_id'])
 if not pending and len(ready)<a.batch and len(scheduled)+len(ready)<a.target:
  time.sleep(5);continue
 batch=pending if pending else ready[:min(a.batch,a.target-len(scheduled))]
 if not batch:raise SystemExit('No ungraded receipts; inspect incomplete schedule')
 if not pending:scheduled+=batch;grade.v1.write(ledger,scheduled)
 grade.prepare(a.tag,directory,batch)
 grade.judge(directory,a.model,a.batch)
 maps=grade.v1.read(directory/'mapping.private.json');grades=grade.v1.read(directory/'grades.blind.json')
 prefix=directory.name+'-'
 for row in maps:row['blind_id']=prefix+row['blind_id']
 for row in grades:row['blind_id']=prefix+row['blind_id']
 all_mappings+=maps;all_grades+=grades
 grade.v1.write(a.out/'mapping.private.json',all_mappings);grade.v1.write(a.out/'grades.blind.json',all_grades)
 if len(all_grades)==a.target:grade.finalize(a.out,grade.BASE/'grading'/f'{a.tag}-grades.json')
 print(json.dumps({'scheduled':len(scheduled),'graded':len(all_grades),'target':a.target}),flush=True)
