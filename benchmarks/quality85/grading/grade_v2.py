#!/usr/bin/env python3
"""Versioned uniform citation grading; v1 artifacts and rubrics stay immutable."""
import argparse,json,pathlib,re
import grade as v1

ROOT=v1.ROOT
BASE=v1.BASE
POLICY_ID='quality85-citations-v2'
POLICY='''A citation supports its associated material claim in either of two ways:
(1) its exact physical line/range contains the evidence; or (2) it points to the
actual heading of the SAME Markdown section, or the header of the SAME table,
and the answer actually received physical evidence for the claim within that
bounded section/table. Section ends at the next equal/higher-level heading;
table ends at the first non-table line. A parent heading can anchor its section
including nested subsections, but never an adjacent section. Only the supplied
citation_anchor_candidates qualify as heading/table anchors. An arbitrary line,
a related file, another section, or reference-only evidence does not qualify.
An anchor never supplies missing evidence. ALL frozen mandatory fact groups
remain mandatory, including details not explicitly repeated in the question.'''
INSTRUCTIONS=v1.INSTRUCTIONS.replace('Check line ranges, not keyword overlap.',
 'Apply this uniform versioned citation rule, not keyword overlap:\n'+POLICY)

def anchor_candidates(passages):
 """Describe received anchors and their bounds without adding unseen source text."""
 manifest=v1.read(BASE/'contract/corpus-manifest.json')
 files={x['path']:x for x in manifest['files']};out=[]
 for path in sorted({p['path'] for p in passages}):
  raw=(ROOT/'.tmp/quality85-corpus/files'/path).read_bytes()
  assert v1.digest(raw)==files[path]['sha256']
  lines=raw.decode().splitlines()
  received={i for p in passages if p['path']==path for i in range(p['start_line'],p['end_line']+1)}
  headings=[];fence=None
  for i,line in enumerate(lines,1):
   f=re.match(r'^\s{0,3}(`{3,}|~{3,})',line)
   if f:
    token=f[1]
    if fence is None:fence=(token[0],len(token))
    elif token[0]==fence[0] and len(token)>=fence[1]:fence=None
    continue
   if fence:continue
   h=re.match(r'^\s{0,3}(#{1,6})\s+\S',line)
   if h:headings.append((i,len(h[1])))
  for i,level in headings:
   if i not in received:continue
   end=next((j-1 for j,l in headings if j>i and l<=level),len(lines))
   out.append(dict(path=path,anchor_line=i,end_line=end,kind='section'))
  for i in range(len(lines)-1):
   # Pipe tables only: the first row must have a Markdown delimiter row.
   if '|' not in lines[i] or not re.fullmatch(r'\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*',lines[i+1]):continue
   if i+1 not in received:continue
   end=i+2
   while end<len(lines) and '|' in lines[end] and lines[end].strip():end+=1
   out.append(dict(path=path,anchor_line=i+1,end_line=end,kind='table'))
 return out

def prepare(tag,out,receipts=None,rubric='tasks.json'):
 if not tag.endswith('v2') or (receipts and any(not x.startswith(tag+'-') for x in receipts)):
  raise ValueError('v2 consumes only its explicitly versioned new trials')
 if out.exists() and any(out.iterdir()):raise RuntimeError('Existing private artifacts: inspect, never overwrite')
 v1.prepare(tag,out,receipts,rubric)
 packets=v1.read(out/'packets.json')
 for p in packets:
  p['citation_policy']=POLICY_ID
  p['citation_anchor_candidates']=anchor_candidates(p['actually_received_passages'])
 v1.write(out/'packets.json',packets)
 v1.write(out/'policy.json',{'id':POLICY_ID,'policy_sha256':v1.digest(POLICY.encode()),'grader_sha256':v1.digest(pathlib.Path(__file__).read_bytes()),'v1_grader_sha256':v1.digest(pathlib.Path(v1.__file__).read_bytes())})

def judge(out,model,batch):
 if any(out.glob('judge-*')):raise RuntimeError('Judge artifacts already exist; no replay')
 assert v1.read(out/'policy.json')['policy_sha256']==v1.digest(POLICY.encode())
 v1.INSTRUCTIONS=INSTRUCTIONS
 v1.judge(out,model,batch)

def finalize(out,public):
 if public.exists() or not public.name.endswith('v2-grades.json'):
  raise RuntimeError('Publish only a new versioned v2 grade artifact')
 v1.finalize(out,public)
 d=v1.read(public)
 d['schema']=d['schema'].replace('-v1','-v2')
 d['citation_policy']=POLICY_ID
 d['citation_policy_sha256']=v1.digest(POLICY.encode())
 d['v1_results_unchanged']=True
 v1.write(public,d)

if __name__=='__main__':
 p=argparse.ArgumentParser();sub=p.add_subparsers(dest='command',required=True)
 a=sub.add_parser('prepare');a.add_argument('--tag',required=True);a.add_argument('--out',type=pathlib.Path,required=True);a.add_argument('--receipts',nargs='+');a.add_argument('--rubric',choices=['tasks.json','holdout.json'],default='tasks.json')
 a=sub.add_parser('judge');a.add_argument('--out',type=pathlib.Path,required=True);a.add_argument('--model',required=True);a.add_argument('--batch',type=int,default=8)
 a=sub.add_parser('finalize');a.add_argument('--out',type=pathlib.Path,required=True);a.add_argument('--public',type=pathlib.Path,required=True)
 args=vars(p.parse_args());command=args.pop('command');globals()[command](**args)
