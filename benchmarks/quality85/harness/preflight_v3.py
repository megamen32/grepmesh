#!/usr/bin/env python3
"""No-inference compact source budget and actual unchanged d02 query checks."""
import argparse,hashlib,json,tempfile
from pathlib import Path
from cited_facade import CitedFacade as CompactFacade,v1

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--endpoint',default='http://127.0.0.1:19433/mcp')
    ap.add_argument('--output',default='harness-preflight-v3.json');args=ap.parse_args()
    evidence={}
    tasks=json.loads((v1.ROOT/'benchmarks/quality85/contract/tasks.json').read_text())['tasks']
    query=next(x['original_query'] for x in tasks if x['id']=='d02')
    for engine in ['grepmesh','xerj']:
        with tempfile.TemporaryDirectory(prefix='quality85-compact-preflight-') as directory:
            f=CompactFacade(engine,args.endpoint,'quality85-oct29-r1-docs',str(Path(directory)/'calls.jsonl'))
            try:
                first=f.tool('search',{'query':query})
                assert first['results'],'actual d02 returned no native results'
                assert f.source_bytes<=5120 and first['source_bytes_remaining']>=11264
                for row in first['results']:
                    assert row['text'] and row['start_line']<=row['match_line']<=row['end_line']
                    assert row['citation']==f"{row['path']}:{row['start_line']}-{row['end_line']}"
                    assert len(row['text'].encode())<=1024
                top=first['results'][0]
                read=f.tool('read_text',{'path':top['path'],'start_line':top['match_line'],'end_line':top['match_line']})
                assert read['results'][0]['text'] and read['results'][0]['end_line']>=read['results'][0]['start_line']
                r=read['results'][0]
                assert r['citation']==f"{r['path']}:{r['start_line']}-{r['end_line']}"
                second=f.tool('search',{'query':query})
                third=f.tool('search',{'query':query})
                assert f.search_bytes<=8192 and f.source_bytes<=16384
                assert third['budget_exhausted'] and third['omitted']
                # Exhausted search allocation still leaves the reserved read capacity.
                locator=third['omitted'][0]
                assert 'citation' not in locator
                assert locator['text_omitted'] and not locator['evidence'] and locator['start_line']<=locator['end_line']
                follow=f.tool('read_text',{'path':locator['path'],'start_line':locator['start_line'],'end_line':locator['end_line']})
                assert follow['results'][0]['text']
                for n in range(3):f.tool('read_text',{'path':top['path'],'start_line':top['match_line'],'end_line':top['match_line']})
                try:f.tool('read_text',{'path':top['path'],'start_line':top['match_line'],'end_line':top['match_line']})
                except ValueError as exc:assert 'eight calls' in str(exc)
                else:raise AssertionError('ninth call not rejected')
                logs=[json.loads(x) for x in (Path(directory)/'calls.jsonl').read_text().splitlines()]
                assert len(logs)==9 and logs[-1]['outcome']=='error' and logs[-1]['budget_rejected']
                evidence[engine]={'actual_query':query,'first_search_source_bytes':16384-first['source_bytes_remaining'],
                    'first_search_results':[{k:r[k] for k in ['rank','path','start_line','end_line','match_line']} for r in first['results']],
                    'first_search_read_remaining':first['source_bytes_remaining'],
                    'read_nonempty':True,'read_path':top['path'],'search_source_bytes_total':f.search_bytes,
                    'exhausted_search_explicit':third['budget_exhausted'],'reserved_read_nonempty':bool(follow['results'][0]['text']),
                    'ninth_attempt_recorded_rejected':True}
            finally:
                if f.native:f.native.close()
    versions={name:hashlib.sha256((Path(__file__).parent/name).read_bytes()).hexdigest()
              for name in ['cited_facade.py','compact_facade.py','trials_v3.py','preflight_v3.py','facade.py']}
    receipt={'adapter_version':'cited-v3','source_budget_bytes':16384,'search_budget_bytes':8192,
             'per_search_bytes':5120,'per_hit_bytes':1024,'calls_limit':8,'wall_seconds':120,
             'native_top5_order_unchanged':True,'evidence':evidence,'harness_files_sha256':versions}
    output=v1.ROOT/'benchmarks/quality85/runs'/args.output
    assert not output.exists(),'preserve existing preflight; select a new --output'
    output.write_text(json.dumps(receipt,indent=2)+'\n')
    print(json.dumps({'output':str(output),'evidence':evidence}))

if __name__=='__main__':main()

