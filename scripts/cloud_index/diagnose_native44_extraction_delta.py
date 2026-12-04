#!/usr/bin/env python3
"""Read-only, exact historical extraction-cache vs FTS comparison from immutable private archive.
A mismatch is evidence to retain BOTH tables, not permission to modify sources or ACLs.
"""
import fcntl, hashlib, json, os, pathlib, sqlite3, tempfile, time
from cloud_index import CloudStore, digest, ensure_tmpfs
from reindex_native_archive import archive_rows, get_manifest

ROOT=pathlib.Path('/run/user/1000/grepmesh-archive44-extraction-delta')
RECEIPT=pathlib.Path('/home/roomhacker/.local/state/grepmesh-native44-extraction-delta-20261101.json')
SNAP='20261031T214414Z-ae84d605'
EXPECTED=849796
def save(o):
    RECEIPT.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    p=RECEIPT.with_name(RECEIPT.name+'.tmp.'+str(os.getpid()))
    fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'w') as f:
        json.dump(o,f,sort_keys=True)
        f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(p,RECEIPT)

def main():
    if os.getenv('GREPMESH_CLOUD_GATEWAY')!='local':
        raise PermissionError('Authorized read-only private cloud gateway required')
    ensure_tmpfs(ROOT)
    with (ROOT/'delta.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if RECEIPT.exists():
            r=json.loads(RECEIPT.read_text())
            if r.get('snapshot')!=SNAP or r.get('fts_count')!=EXPECTED or r.get('cache_count')!=EXPECTED:
                raise RuntimeError('Existing diagnostic receipt invalid; manual review required')
            print(json.dumps({'event':'already_diagnosed','fts_count':r['fts_count'],
                              'cache_count':r['cache_count'],'body_differences':r['body_differences'],
                              'safe_for_deletion':False}),flush=True)
            return
        c=CloudStore()
        manifest=get_manifest(c,'server-44',SNAP)
        if manifest.get('consistent_read_snapshot') is not True:
            raise RuntimeError('Source logical snapshot not consistent')
        fts=manifest['tables']['grepmesh_documents_content']
        ext=manifest['tables']['grepmesh_extraction_cache']
        if fts['rows']!=EXPECTED or ext['rows']!=EXPECTED:
            raise RuntimeError('Unexpected table counts')
        start=time.monotonic()
        with tempfile.TemporaryDirectory(dir=ROOT,prefix='diagnostic-') as td:
            db=sqlite3.connect(str(pathlib.Path(td)/'compare.sqlite'))
            db.executescript('''PRAGMA journal_mode=OFF;PRAGMA synchronous=OFF;
                PRAGMA cache_size=-16384;PRAGMA temp_store=MEMORY;
                CREATE TABLE fts(path TEXT PRIMARY KEY, body_sha TEXT NOT NULL,
                                 body_bytes INTEGER NOT NULL,checked INTEGER NOT NULL DEFAULT 0);''')
            try:
                nf=0; last_fts=-1
                for row in archive_rows(c,fts):
                    if len(row)!=4:raise RuntimeError('Unexpected FTS row shape')
                    rid,_,p,body=row
                    if type(rid)!=int or rid<=last_fts or not isinstance(p,str) or not isinstance(body,str):
                        raise RuntimeError('Corrupted source FTS logical row')
                    last_fts=rid
                    raw=body.encode('utf-8')
                    db.execute('INSERT INTO fts(path,body_sha,body_bytes) VALUES (?,?,?)',
                               (p,digest(raw),len(raw)))
                    nf+=1
                    if nf%50000==0:
                        db.commit(); print(json.dumps({'phase':'archived_fts','rows':nf}),flush=True)
                db.commit()
                if nf!=EXPECTED:raise RuntimeError('FTS body rows missing')
                nc=0;last_cache=-1;equal=0;different=0;missing_fts=0
                cache_empty_fts_nonempty=0
                fts_empty_cache_nonempty=0
                sample=[]
                for row in archive_rows(c,ext):
                    if len(row)!=5:raise RuntimeError('Unexpected extraction cache shape')
                    rid,p,_,_,body=row
                    if type(rid)!=int or rid<=last_cache or not isinstance(p,str) or not isinstance(body,str):
                        raise RuntimeError('Corrupted source extraction logical row')
                    last_cache=rid
                    raw=body.encode('utf-8');sha=digest(raw)
                    old=db.execute('SELECT body_sha,body_bytes FROM fts WHERE path=?',(p,)).fetchone()
                    if old is None:
                        missing_fts+=1
                        if len(sample)<8:sample.append({'kind':'cache_path_not_in_fts','cache_rowid':rid,
                            'path_sha12':hashlib.sha256(p.encode()).hexdigest()[:12]})
                    else:
                        if old[0]==sha:equal+=1
                        else:
                            different+=1
                            if not len(raw) and old[1]:cache_empty_fts_nonempty+=1
                            if len(raw) and not old[1]:fts_empty_cache_nonempty+=1
                            if len(sample)<8:sample.append({'kind':'body_sha_diff','cache_rowid':rid,
                                'path_sha12':hashlib.sha256(p.encode()).hexdigest()[:12],
                                'cache_bytes':len(raw),'fts_bytes':old[1]})
                        db.execute('UPDATE fts SET checked=1 WHERE path=?',(p,))
                    nc+=1
                    if nc%50000==0:
                        db.commit(); print(json.dumps({'phase':'archived_cache','rows':nc,
                            'same':equal,'different':different,'missing_fts':missing_fts}),flush=True)
                db.commit()
                if nc!=EXPECTED:raise RuntimeError('Archive extraction rows missing')
                missing_cache=db.execute('SELECT count(*) FROM fts WHERE checked=0').fetchone()[0]
                if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':
                    raise RuntimeError('Tmpfs diagnostic index integrity failure')
            finally:
                db.close()
        receipt={'event':'verified_immutable_archive_fts_cache_difference_counts',
            'snapshot':SNAP,'fts_count':nf,'cache_count':nc,
            'path_equal':missing_fts==0 and missing_cache==0,
            'identical_texts':equal,'body_differences':different,
            'cache_path_missing_from_fts':missing_fts,
            'fts_path_missing_from_cache':missing_cache,
            'cache_empty_fts_nonempty':cache_empty_fts_nonempty,
            'fts_empty_cache_nonempty':fts_empty_cache_nonempty,
            'sample_hashed':sample,
            'source_original_fts_part_hashes_verified':len(fts['chunks']),
            'source_original_extraction_part_hashes_verified':len(ext['chunks']),
            'safe_for_deletion':False,'production_verified_acl_accepted':False,
            'source_live_updates_verified':False,
            'elapsed_seconds':round(time.monotonic()-start,1)}
        save(receipt)
        print(json.dumps(receipt),flush=True)

if __name__=='__main__':
    main()
