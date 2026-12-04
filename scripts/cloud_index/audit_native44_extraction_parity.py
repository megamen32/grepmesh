#!/usr/bin/env python3
"""Exact one-to-one historical FTS vs extraction/OCR cache parity.

Reads both immutable complete tables from a single verified private server-44
snapshot; compares every original path and uncompressed UTF-8 text SHA-256.
The temporary path->SHA lookup uses SQLite ONLY in verified tmpfs, removed on
exit. No native index, cloud objects, mesh routes, secrets, or ACLs are changed.
Even a successful audit is not authorization to remove a native database.
"""
import fcntl
import hashlib
import json
import os
import pathlib
import sqlite3
import tempfile
import time

from cloud_index import CloudStore, digest, ensure_tmpfs
from reindex_native_archive import archive_rows, get_manifest

HOST='server-44'
SNAPSHOT='20261031T214414Z-ae84d605'
ROOT=pathlib.Path('/run/user/1000/grepmesh-archive44-extraction-audit')
RECEIPT=pathlib.Path('/home/roomhacker/.local/state/grepmesh-native44-extraction-parity.json')

def persist(data):
    RECEIPT.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    temp=RECEIPT.with_name(RECEIPT.name+'.tmp.'+str(os.getpid()))
    fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,'w') as handle:
        json.dump(data,handle,sort_keys=True)
        handle.write('\n')
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp,RECEIPT)

def main():
    if os.getenv('GREPMESH_CLOUD_GATEWAY')!='local':
        raise RuntimeError('Requires original private read-only cloud gateway')
    ensure_tmpfs(ROOT)
    with (ROOT/'audit.lock').open('a+b') as locked:
        fcntl.flock(locked,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if RECEIPT.exists():
            r=json.loads(RECEIPT.read_text())
            if (r.get('snapshot')==SNAPSHOT
                    and r.get('indexed_original_documents')==849796
                    and r.get('cached_original_documents')==849796
                    and r.get('every_path_and_text_sha_equal') is True
                    and r.get('safe_for_deletion') is False):
                print(json.dumps({'event':'original_cache_parity_already_verified',
                                  'documents':849796,'safe_for_deletion':False}),flush=True)
                return
            raise RuntimeError('Existing cache parity audit receipt invalid')
        cloud=CloudStore()
        manifest=get_manifest(cloud,HOST,SNAPSHOT)
        fts=manifest['tables']['grepmesh_documents_content']
        ext=manifest['tables']['grepmesh_extraction_cache']
        if fts['rows']!=849796 or ext['rows']!=849796:
            raise RuntimeError('Historical archive source counts changed')
        started=time.monotonic()
        with tempfile.TemporaryDirectory(dir=ROOT,prefix='parity-') as temp:
            path=pathlib.Path(temp)/'read-only-audit-lookup.sqlite'
            c=sqlite3.connect(path)
            try:
                c.executescript('''PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
                    PRAGMA temp_store=MEMORY; PRAGMA cache_size=-32768;
                    CREATE TABLE original(path TEXT PRIMARY KEY, body_sha TEXT NOT NULL,
                        checked INTEGER NOT NULL DEFAULT 0);''')
                original=0
                original_rowid=-1
                for row in archive_rows(cloud,fts):
                    if len(row)!=4:
                        raise RuntimeError('Native FTS archive row structure changed')
                    rowid,_,name,body=row
                    if (type(rowid) is not int or rowid<=original_rowid
                            or not isinstance(name,str) or not name.startswith('/')
                            or not isinstance(body,str)):
                        raise RuntimeError('Native FTS archive row identity malformed')
                    original_rowid=rowid
                    c.execute('INSERT INTO original(path,body_sha) VALUES (?,?)',
                              (name,digest(body.encode('utf-8'))))
                    original+=1
                    if original%50000==0:
                        c.commit()
                        print(json.dumps({'phase':'original_fts','rows':original,
                            'elapsed_s':round(time.monotonic()-started,1)}),flush=True)
                c.commit()
                if original!=849796:
                    raise RuntimeError('Native FTS archive rows were lost')
                cached=0
                cache_rowid=-1
                for row in archive_rows(cloud,ext):
                    if len(row)!=5:
                        raise RuntimeError('Native extraction cache archive row structure changed')
                    rowid,name,_size,_mtime,body=row
                    if (type(rowid) is not int or rowid<=cache_rowid
                            or not isinstance(name,str) or not name.startswith('/')
                            or not isinstance(body,str)):
                        raise RuntimeError('Native extraction cache row identity malformed')
                    cache_rowid=rowid
                    sha=digest(body.encode('utf-8'))
                    found=c.execute('UPDATE original SET checked=1 WHERE path=? AND body_sha=? AND checked=0',
                                    (name,sha))
                    if found.rowcount!=1:
                        # Never include private source paths in logs.
                        raise RuntimeError('Archived extraction cache differs from indexed original text')
                    cached+=1
                    if cached%50000==0:
                        c.commit()
                        print(json.dumps({'phase':'original_extraction_cache','rows':cached,
                            'elapsed_s':round(time.monotonic()-started,1)}),flush=True)
                c.commit()
                if cached!=849796:
                    raise RuntimeError('Archived extraction cache rows missing')
                if c.execute('SELECT COUNT(*) FROM original WHERE checked=0').fetchone()[0]:
                    raise RuntimeError('FTS historical texts missing in archived extraction cache')
                if c.execute('PRAGMA quick_check').fetchone()[0]!='ok':
                    raise RuntimeError('Temporary exact parity audit SQLite checksum failure')
            finally:
                c.close()
        result={'event':'verified_native44_extraction_cache_exact_parity',
            'source':HOST,'snapshot':SNAPSHOT,
            'indexed_original_documents':original,
            'cached_original_documents':cached,
            'every_path_and_text_sha_equal':True,
            'original_fts_table_chunks_verified':len(fts['chunks']),
            'original_extraction_cache_chunks_verified':len(ext['chunks']),
            'ocr_attempts_in_completed_archive':manifest['tables']['grepmesh_ocr_attempts']['rows'],
            'ocr_empty_results_in_completed_archive':manifest['tables']['grepmesh_ocr_empty_results']['rows'],
            'current_live_source_parity':False,
            'fresh_ocr_indexer_verified':False,
            'production_verified_acl_accepted':False,
            'safe_for_deletion':False,'ssd_reclaimed_bytes':0,
            'elapsed_s':round(time.monotonic()-started,1)}
        persist(result)
        print(json.dumps(result),flush=True)

if __name__=='__main__':
    main()
