#!/usr/bin/env python3
"""Attest exact native index scope, then freeze literal-query paired receipts."""
import argparse, collections, hashlib, json, sqlite3, sys, time, urllib.request
from pathlib import Path
from facade import Native, ROOT, FIXTURE, MANIFEST

RUNS=ROOT/'benchmarks/quality85/runs'


def post(path,body):
    request=urllib.request.Request('http://127.0.0.1:19200/'+path,data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    return json.load(urllib.request.urlopen(request,timeout=30))


def attest(db=None,artifact=None,tag='baseline',endpoint='http://127.0.0.1:19432/mcp'):
    manifest=json.loads(MANIFEST.read_text());expected={x['path']:x for x in manifest['files']}
    for name,item in expected.items():assert hashlib.sha256((FIXTURE/name).read_bytes()).hexdigest()==item['sha256']
    connection=sqlite3.connect('file:'+str(db or FIXTURE.parent/'index.sqlite3')+'?mode=ro',uri=True)
    rows=connection.execute('SELECT path,body FROM grepmesh_documents').fetchall()
    gm={str(Path(p).relative_to(FIXTURE)):hashlib.sha256(body.encode()).hexdigest() for p,body in rows}
    assert set(gm)==set(expected) and all(gm[p]==expected[p]['sha256'] for p in gm)
    native=post('quality85-oct29-r1-docs/_search',{'size':10000,'query':{'match_all':{}}})
    hits=native['hits']['hits'];paths={h['_source']['ax_path'] for h in hits}
    assert paths==set(expected)
    receipt={'canonical_entries_sha256':manifest['canonical_entries_sha256'],'source_files':len(expected),
             'fixture_file_hashes_verified':len(expected),'grepmesh_body_hashes_verified':len(gm),
             'xerj_path_coverage':len(paths),'xerj_parser_records':len(hits),'outside_paths':0,'missing_paths':[],
             'xerj_representation':'Native Markdown parser normalizes text. Admission checks frozen input SHA, not normalized chunk SHA. Facade reads physical fixture lines using native passage bounds.',
             'tasks_sha256':hashlib.sha256((ROOT/'benchmarks/quality85/contract/tasks.json').read_bytes()).hexdigest(),
             'contract_sha256':hashlib.sha256((ROOT/'benchmarks/quality85/contract/contract.json').read_bytes()).hexdigest(),
             'engines':{'grepmesh':{'binary_sha256':hashlib.sha256(Path(artifact).read_bytes()).hexdigest() if artifact else 'c74678c61ffd1b421b2200cde097358e3d0876abde71847349c539b8653f634a','endpoint':endpoint},
                        'xerj':{'index':'quality85-oct29-r1-docs','query_route':'native xerj_search plain string, size5, no manual DSL, no reranker'}}}
    RUNS.mkdir(parents=True,exist_ok=True)
    (RUNS/(tag+'-attestation.json')).write_text(json.dumps(receipt,indent=2)+'\n')
    return receipt


def main():
    ap=argparse.ArgumentParser();ap.add_argument('--endpoint',default='http://127.0.0.1:19432/mcp');ap.add_argument('--db',type=Path)
    ap.add_argument('--artifact',type=Path);ap.add_argument('--tag',default='baseline');args=ap.parse_args()
    destination=RUNS/('literal-'+args.tag+'.jsonl')
    if destination.exists():raise RuntimeError('receipt exists; do not replay completed baseline')
    receipt=attest(args.db,args.artifact,args.tag,args.endpoint)
    tasks=json.loads((ROOT/'benchmarks/quality85/contract/tasks.json').read_text())['tasks']
    clients={name:Native(name,args.endpoint) for name in ['grepmesh','xerj']}
    try:
        with destination.open('x') as output:
            for task in tasks:
                for engine,native in clients.items():
                    before=time.monotonic()
                    try:
                        data=native.search(task['original_query']);hits=data.get('results',[]) if engine=='grepmesh' else data.get('hits',{}).get('hits',[])
                        locators=[]
                        for hit in hits:
                            source=hit.get('_source',hit);path=source.get('ax_path',source.get('path'))
                            if str(path).startswith(str(FIXTURE)):path=str(Path(path).relative_to(FIXTURE))
                            row={'path':path,'start_line':source.get('start_line'),'end_line':source.get('end_line'),'match_line':hit.get('match_line',source.get('line_number'))}
                            locators.append(row)
                        result={'task_id':task['id'],'engine':engine,'query':task['original_query'],'locators':locators,'partial':data.get('partial',False),'error':None}
                    except Exception as error:result={'task_id':task['id'],'engine':engine,'error':str(error)}
                    result['elapsed_ms']=round((time.monotonic()-before)*1000,2)
                    output.write(json.dumps(result)+'\n');output.flush()
    finally:
        for client in clients.values():client.close()
    print(json.dumps({'attested':receipt['source_files'],'literal_trials':len(tasks)*2,'out':str(destination)}))


if __name__=='__main__':main()
