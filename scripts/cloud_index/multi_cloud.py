#!/usr/bin/env python3
"""Federated cloud text search over explicit, independently versioned scopes.

The same GrepMesh MCP host serves multiple roots, avoiding one discovery
peer per cloud corpus. Every scope's durable shards remain in Yandex.Disk,
while each reader uses only bounded tmpfs cache. No native index is changed.
"""
from __future__ import annotations
import argparse, contextlib, fnmatch, hashlib, json, os, re, threading, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from gram_filter import query_bits
from shard_scan import Here, ScanPool
from shards_ahead import SECTIONS_AHEAD
from superseded_cache import drop as drop_superseded
from cloud_index import CloudStore, Reader, sre_literal_required, incomplete_note, SharedShardCache, ensure_tmpfs, safe_scope, serve, MIB, MAX_RESULTS, HOST, \
    compile_bounded_regex, regex_match_positions
from oversize_support import OversizeIndex, oversize_pointer_key

def in_view(path, root, authorized_roots, path_globs):
    """Whether a query over this root may show this path."""
    def under(top):return path==top or path.startswith(top.rstrip('/')+'/')
    return (under(root) and (authorized_roots is None or any(map(under,authorized_roots)))
            and (not path_globs or any(fnmatch.fnmatchcase(path,g) for g in path_globs)))


def phrase_search(query, glob, regex):
    # Keep the existing routing for path, regex and short text searches.
    return not (glob or regex) and len(query)<=2048 and len(query.split(None,2)) == 3


def partition_candidates(parts, cached):
    # Partition by observed cache residency, stably.
    warm,cold=[],[]
    for part in parts:
        (warm if part['sha256'] in cached else cold).append(part)
    return warm,cold


def phrase_hits(results):
    # Prefer verified text matches to path-only matches.
    return sorted(results,key=lambda hit: hit['line_number'] == 0)


def route_frozen_readers(readers, path):
    """Narrow only complete, explicitly identified frozen partition sets.

    Incomplete sets retain the ordinary search path: a partial set is never
    assumed to prove where a document does or does not exist.
    """
    groups={}
    for reader in readers:
        match=re.fullmatch(r'frozen(100|88|44)-20261105-b(\d\d)',reader.scope)
        if not match:continue
        host,number=match.group(1),int(match.group(2))
        expected=32 if host=='100' else 16
        if reader.manifest['source_host']!='server-'+host or reader.manifest['source_root']!='/':continue
        groups.setdefault(host,{})[number]=reader
    selected={}
    for host,buckets in groups.items():
        count=32 if host=='100' else 16
        if set(buckets)==set(range(count)):
            bucket=int.from_bytes(hashlib.sha256(path.encode('utf-8')).digest()[:8],'big')%count
            selected[host]=buckets[bucket]
    return [reader for reader in readers if not any(
        reader in groups[host].values() and reader is not selected[host]
        for host in selected)]

def route_live_readers(readers, path):
    """Hash-route only explicitly sized, complete live snapshot partitions."""
    groups={}
    for reader in readers:
        match=re.fullmatch(r'(live-.+)-b(\d{2,})',reader.scope)
        if match:
            groups.setdefault(match.group(1),[]).append((int(match.group(2)),reader))
    skipped=set()
    for group,entries in groups.items():
        first=entries[0][1]
        count=getattr(first,'partition_count',None)
        if type(count) is not int or not 1<=count<=128:continue
        host=first.manifest['source_host'];root=first.manifest['source_root']
        if not group.startswith('live-'+host+'-'):continue
        if len(entries)!=count or {i for i,_ in entries}!=set(range(count)):continue
        if any(getattr(r,'partition_count',None)!=count
               or type(getattr(r,'partition_count',None)) is not int
               or r.manifest['source_host']!=host or r.manifest['source_root']!=root
               for _,r in entries):continue
        bucket=int.from_bytes(hashlib.sha256(path.encode('utf-8')).digest()[:8],'big')%count
        skipped.update(id(r) for i,r in entries if i!=bucket)
    return [r for r in readers if id(r) not in skipped]

class MultiReader:
    def __init__(self, store, root, scopes, cache_mib=512, scan_processes=0):
        if not 1 <= len(scopes) <= 128:
            raise ValueError('An explicit list of 1..128 scopes is required')
        self.store=store
        self.root=Path(root)
        self.scope='cloud-text-federation'
        self.readers=[]
        self.limit=cache_mib*MIB
        quota=self.limit//len(scopes)
        self.shared_cache=None
        if quota < 64*MIB and self.limit >= 64*MIB:
            self.shared_cache=SharedShardCache(self.limit)
            quota=self.limit
        if quota < 4*MIB:
            raise ValueError('Give each scope at least 4 MiB of bounded cache')
        self.scans=ScanPool(scan_processes) if scan_processes else Here()
        seen=set()
        self.oversize=[]
        for entry in scopes:
            scope=safe_scope(entry['scope'])
            source_host=entry['source_host']
            source_root=entry['source_root']
            if scope in seen:raise ValueError('Duplicate scope')
            if not source_host or not Path(source_root).is_absolute() or '..' in Path(source_root).parts:
                raise ValueError('Invalid cloud source admission')
            seen.add(scope)
            self.readers.append(Reader(store,root,scope,quota,source_host,source_root,
                                       quadgram_overlay=entry.get('quadgram_overlay'), shared_cache=self.shared_cache,
                                       gram_spec=entry.get('gram_filter'), scans=self.scans))
            self.readers[-1].partition_count=entry.get('partition_count')
            spec=entry.get('oversize')
            if spec is not None:
                # Historical bodies above the 1 MiB shard limit live in a
                # separate per-snapshot oversize index; admissibility is the
                # scope's own source root, so federated reads stay scoped.
                try:pointer=oversize_pointer_key(spec['host'],spec['snapshot'])
                except (KeyError,TypeError,ValueError) as error:
                    raise ValueError('Invalid oversize admission') from error
                if spec['host'] != source_host:
                    raise ValueError('Oversize source_host does not match scope')
                if spec.get('pointer_key') and spec['pointer_key']!=pointer:
                    raise ValueError('Oversize pointer mismatch')
                self.oversize.append({'scope':scope,'source_root':source_root,
                                      'source_host':source_host,
                                      'host':spec['host'],
                                      'snapshot':spec['snapshot'],
                                      'pointer_key':pointer,'index':None,
                                      'gram_filter':spec.get('gram_filter')})
        self.manifest=None

    def _oversize_index(self,entry):
        """Lazy-load one oversize index; failures stay honest on first use."""
        if entry['index'] is None:
            entry['index']=OversizeIndex(self.store,entry['host'],entry['snapshot'],entry['gram_filter'])
        return entry['index']

    @property
    def used(self):
        return self.shared_cache.used if self.shared_cache is not None else sum(x.used for x in self.readers)

    @property
    def locations(self):
        return [{'host':HOST,'name':r.scope,'path':r.manifest['source_root']}
                for r in self.readers]

    def refresh(self):
        def start_reader(reader):
            m=reader.refresh()
            # Admission is based on real descriptors, not the largest shard
            # the format could theoretically contain. Reject the whole
            # federation before serving if any scope cannot be searched.
            descriptors=m['parts']+([m['path_index']] if m.get('path_index') else [])
            if any(part['raw_bytes'] > reader.limit for part in descriptors):
                raise ValueError(reader.scope+': cache quota below largest shard')
            # Hot path-only indexes are independent per scope and stay in tmpfs.
            if m.get('path_index'):reader.load(m['path_index'])
            return m
        # Initialize independent scopes concurrently before accepting requests.
        # A failed manifest or hash aborts startup rather than dropping coverage.
        with ThreadPoolExecutor(max_workers=min(4,len(self.readers))) as pool:
            manifests=list(pool.map(start_reader,self.readers))
        # Every scope loaded, so nobody goes back to an older generation.
        try:
            freed=drop_superseded(self.root,[reader.scope for reader in self.readers])
            if freed:print(f'freed {freed>>20} MiB of superseded archive caches',flush=True)
        except OSError as error:print(f'superseded archive caches stay: {error}',flush=True)
        self.manifest={
            'scope':self.scope,'source_root':'/',
            'source_host':'multiple','documents':sum(x['documents'] for x in manifests),
            'parts':[part for m in manifests for part in m['parts']],
            'policy':'explicit cloud-scoped text sources only; per-source coverage in locations',
            'generated_at':max(m['generated_at'] for m in manifests),
            'oversize_entries':[{'scope':e['scope'],'host':e['host'],
                                 'snapshot':e['snapshot'],
                                 'pointer_key':e['pointer_key']}
                                for e in self.oversize],
        }
        # The list and filters of a host's large documents take up to 44 s to
        # load. Start now, so that neither startup nor the first query waits.
        for entry in self.oversize:
            threading.Thread(target=self._warm_oversize,args=(self._oversize_index(entry),),
                             name='grepmesh-warm-oversize',daemon=True).start()
        return self.manifest

    @staticmethod
    def _warm_oversize(index):
        try:
            with index.lock:index._require()
        except Exception:pass  # the query that needs this list loads it again and reports

    def read_text(self,path,start_line=1,end_line=None,authorized_roots=None,deadline_seconds=25,
                  byte_offset=None,byte_limit=None,expected_body_sha256=None,source_host=None):
        """Exact historical read. Hash-route the original 8-way archive, never fan out."""
        if not isinstance(path,str) or not path.startswith('/') or '..' in Path(path).parts:
            raise ValueError('Absolute historical path required')
        if self.manifest is None:self.refresh()
        def contains(root):
            return path==root or path.startswith(root.rstrip('/')+'/')
        candidates=[r for r in self.readers if contains(r.manifest['source_root'])]
        oversize=[e for e in self.oversize if contains(e['source_root'])]
        hosts={r.manifest['source_host'] for r in candidates} | {e['source_host'] for e in oversize}
        if source_host is not None and (not isinstance(source_host,str) or source_host not in hosts):
            raise ValueError('source_host does not admit this path')
        if source_host is None and len(hosts)>1:
            raise ValueError('source_host is required for a path present in multiple sources')
        if source_host is not None:
            candidates=[r for r in candidates if r.manifest['source_host']==source_host]
            oversize=[e for e in oversize if e['source_host']==source_host]
        # The 16-way server-100 provisional corpus is private and hash-routed;
        # a cold historical path must never require 16 cloud shard downloads.
        # Keep the existing 8-way server-44 behavior exactly unchanged.
        rolling={int(r.scope.rsplit('-',1)[-1]):r for r in candidates
                 if r.scope.startswith('rolling100-20261031t233108z-5732b979-')
                 and r.scope.rsplit('-',1)[-1].isdigit()}
        legacy={int(r.scope.rsplit('-',1)[-1]):r for r in candidates
                if r.scope.startswith('legacy-server44-') and r.scope.rsplit('-',1)[-1].isdigit()}
        if len(rolling)==16 and set(rolling)==set(range(16)):
            import hashlib
            bucket=hashlib.sha256(path.encode('utf-8')).digest()[0]%16
            selected=[rolling[bucket]]
        elif len(legacy)==8 and set(legacy)==set(range(8)):
            import hashlib
            bucket=hashlib.sha256(path.encode('utf-8')).digest()[0]%8
            selected=[legacy[bucket]]
        else:
            selected=sorted(candidates,
                            key=lambda r:len(r.manifest['source_root']),reverse=True)
            selected=route_live_readers(route_frozen_readers(selected,path),path)
        started=time.monotonic()
        for reader in selected:
            remaining=deadline_seconds-(time.monotonic()-started)
            if remaining<=0:raise TimeoutError('Global historical read deadline')
            try:
                result=reader.read_text(path,start_line,end_line,
                                        authorized_roots=authorized_roots,
                                        deadline_seconds=remaining)
                if byte_offset is not None or byte_limit is not None or expected_body_sha256 is not None:
                    raise ValueError('Byte ranges are available only for oversized documents')
                return result
            except FileNotFoundError:
                continue
        # Route miss: oversized historical bodies live outside the search
        # shards, so consult each scope's lazily-loaded oversize index. A
        # path stays scoped to the admitting source root; nothing fans out.
        for entry in oversize:
            root=entry['source_root']
            if not (path==root or path.startswith(root.rstrip('/')+'/')):continue
            remaining=deadline_seconds-(time.monotonic()-started)
            if remaining<=0:raise TimeoutError('Global historical read deadline')
            try:
                return self._oversize_index(entry).read_text(
                    path,start_line,end_line,authorized_roots=authorized_roots,
                    deadline_seconds=remaining,byte_offset=byte_offset,
                    byte_limit=byte_limit,expected_body_sha256=expected_body_sha256)
            except FileNotFoundError:
                continue
        raise FileNotFoundError('Historical path is not in searchable cloud scopes')

    def _oversize_query_hits(self,entry,query,remaining_hits,glob,case_sensitive,
                             path_globs,authorized_roots,deadline,regex=False,
                             compiled=None):
        """Scan one scope's oversize index; returns (hits, warnings)."""
        warnings=[];hits=[]
        try:
            index=self._oversize_index(entry)
        except Exception as error:
            return [],[entry['scope']+': '+type(error).__name__+': '+str(error)[:140]]
        try:
            with index.lock,contextlib.ExitStack() as stack:
                index._require()
                root=entry['source_root']
                needle='' if glob else (query if case_sensitive else query.casefold())
                records=[r for r in sorted(index.by_path.values(),key=lambda r:r['path'])
                         if in_view(r['path'],root,authorized_roots,path_globs)]
                literal='' if glob else (sre_literal_required(query) or '') if regex else query
                wanted=query_bits(literal)
                # The same body is often stored under many paths: scan it once.
                bodies={r['body_sha256']:r for r in reversed(records)}
                to_scan=[] if glob else [r for r in records if bodies[r['body_sha256']] is r
                                         and index.may_contain(r,wanted)]
                known={}
                stack.enter_context(index.reading_ahead(to_scan))
                for record in records:
                    if time.monotonic()>=deadline:
                        warnings.append(entry['scope']+
                            ': oversize scan deadline; remaining documents not searched')
                        break
                    path=record['path']
                    if glob:
                        probe=query.casefold()
                        if not (fnmatch.fnmatchcase(path.casefold(),probe) or
                                fnmatch.fnmatchcase(Path(path).name.casefold(),probe)):
                            continue
                        line,column,text=0,0,''
                    else:
                        body=record['body_sha256']
                        if body in known:found=known[body]
                        elif not index.may_contain(record,wanted):found=None
                        elif regex:
                            if compiled is None:
                                compiled=compile_bounded_regex(query)
                                if compiled is None:
                                    return [],warnings
                            found=index.first_match(record,deadline,
                                regex_pair=compiled)
                        else:
                            found=index.first_match(record,deadline,
                                needle=needle,case_sensitive=case_sensitive)
                        known[body]=found
                        if found is None:
                            if regex:
                                # The oversized path obeys the same regex
                                # and deadline as ordinary FTS path matches.
                                remaining=deadline-time.monotonic()
                                if remaining<=0:
                                    raise TimeoutError('Oversize regex path deadline')
                                std_pattern,hard_pattern=compiled
                                path_match=(hard_pattern.search(path,timeout=remaining)
                                            if hard_pattern is not None
                                            else std_pattern.search(path))
                                if path_match is None:continue
                            else:
                                probe=needle
                                python_path=path if case_sensitive else path.casefold()
                                if not (probe and probe in python_path):continue
                            line,column,text=0,0,'[path match] '+path
                        else:
                            line,column,text=found
                    hits.append({'host_id':HOST,'source_host':entry['source_host'],
                                 'path':path,'line_number':line,'column':column,
                                 'context':[],'text':text[:3000],
                                 'size':record['size_bytes'],'modified_ms':None,
                                 'created_ms':None,'body_sha256':record['body_sha256'],
                                 'snapshot_at':index.manifest['generated_at']})
                    if len(hits)>remaining_hits:break
        except TimeoutError:
            warnings.append(entry['scope']+
                ': oversize scan deadline; remaining documents not searched')
        except Exception as error:
            warnings.append(entry['scope']+': '+type(error).__name__+': '+str(error)[:160])
        return hits,warnings

    def close(self):self.scans.close()
    def query(self,query,limit=20,glob=False,case_sensitive=False,roots=None,
              path_globs=None,deadline_seconds=55,authorized_roots=None,regex=False):
        if self.manifest is None:self.refresh()
        if regex and compile_bounded_regex(query) is None:
            raise ValueError('Invalid regular expression: not an empty result')
        limit=max(1,min(int(limit),MAX_RESULTS))
        selected=[]
        for r in self.readers:
            source=r.manifest['source_root']
            if roots and not any(
                x in ('*','local',self.scope,r.scope,source)
                or (isinstance(x,str) and x.startswith(source.rstrip('/')+'/'))
                or (isinstance(x,str) and source.startswith(x.rstrip('/')+'/'))
                for x in roots):
                continue
            selected.append(r)
        if not selected and roots:
            raise ValueError('Requested root is outside the cloud corpus set')
        results=[];seen=set();warnings=[];truncated=False;cloud_fetches=0
        total=missed=unopened=skipped=0
        started=time.monotonic()
        prefer_warm=phrase_search(query,glob,regex)
        def read_scope(reader,budget,parts=None):
            try:
                result=reader.query(
                    query,limit=limit+1,glob=glob,case_sensitive=case_sensitive,
                    roots=None if not roots or any(x in ('local','*',self.scope) for x in roots) else roots,
                    path_globs=path_globs,deadline_seconds=budget,
                    authorized_roots=authorized_roots,regex=regex,candidate_parts=parts)
                return reader.scope,result
            except Exception as error:
                return reader.scope,error
        def add_result(name,out,parts=None):
            nonlocal cloud_fetches,truncated,total,missed,unopened,skipped
            if isinstance(out,Exception):
                if parts is None:unopened+=1
                else:total+=len(parts);missed+=len(parts)
                warnings.append(name+': '+type(out).__name__+': '+str(out)[:160])
                return
            total+=out.get('shards_total',0);missed+=out.get('shards_missed',0)
            skipped+=out.get('shards_skipped_at_limit',0)
            cloud_fetches+=out['cloud_fetches']
            truncated |= bool(out['truncated'])
            if out['partial']:
                warnings.extend(name+': '+str(s) for s in out.get('warnings',[]))
            for hit in out['results']:
                ident=(hit['source_host'],hit['path'])
                if ident not in seen:
                    seen.add(ident);results.append(hit)
        def read_with_shared_deadline(reader,parts=None):
            budget=deadline_seconds-(time.monotonic()-started)
            if budget<=0:
                return reader.scope,TimeoutError('Global cloud text deadline; scope not searched')
            return read_scope(reader,budget,parts)
        if selected:
            # Sections download side by side and are searched one at a time. Each receives the
            # remaining global budget, never a fresh per-scope deadline.
            if glob:
                # Path SQL uses Python casefold callbacks. Parallel SQLite scans
                # contend on the GIL; the warm archive is faster on one thread.
                for reader in selected:
                    name,out=read_with_shared_deadline(reader)
                    add_result(name,out)
            elif prefer_warm:
                # Do not download or unpack cold shards while RAM can already
                # supply the requested hits. The normal verification path still
                # handles a warm candidate evicted before it is searched.
                warm,cold=[],[]
                for reader in selected:
                    parts=reader.candidates(reader.manifest,query,False)
                    resident,missing=partition_candidates(parts,reader.cache)
                    if resident:warm.append((reader,resident))
                    if missing:cold.append((reader,missing))
                planned=sum(len(parts) for _,parts in warm+cold)
                considered=0
                def scan_plan(item):
                    reader,parts=item
                    return parts,read_with_shared_deadline(reader,parts)
                pool=ThreadPoolExecutor(max_workers=min(SECTIONS_AHEAD,len(selected)))
                try:
                    for wave in (warm,cold):
                        if len(results)>limit:break
                        for parts,(name,out) in pool.map(scan_plan,wave):
                            considered+=len(parts)
                            add_result(name,out,parts)
                            if len(results)>limit:break
                finally:pool.shutdown(wait=False,cancel_futures=True)
                skipped+=planned-considered
            else:
                # Results keep scope order, so once there are enough of them the
                # scopes still waiting cannot change the answer.
                pool=ThreadPoolExecutor(max_workers=min(SECTIONS_AHEAD,len(selected)))
                try:
                    for name,out in pool.map(read_with_shared_deadline,selected):
                        add_result(name,out)
                        if len(results)>limit:break
                finally:pool.shutdown(wait=False,cancel_futures=True)
        truncated |= len(results)>limit
        if self.oversize:
            if len(results)>=limit:
                truncated=True
                warnings.append('Hit limit reached; oversized bodies not searched')
            else:
                budget=deadline_seconds-(time.monotonic()-started)
                if budget<=0:
                    truncated=True
                    warnings.append('Global cloud text deadline; oversized bodies not searched')
                else:
                    deadline=started+deadline_seconds
                    for entry in self.oversize:
                        if len(results)>=limit:
                            truncated=True
                            warnings.append('Hit limit reached; remaining oversized documents not searched')
                            break
                        if time.monotonic()>=deadline:
                            truncated=True
                            warnings.append('Global cloud text deadline; remaining oversized documents not searched')
                            break
                        source=entry['source_root']
                        if roots and not any(
                            x in ('*','local',self.scope,entry['scope'],source)
                            or (isinstance(x,str) and x.startswith(source.rstrip('/')+'/'))
                            or (isinstance(x,str) and source.startswith(x.rstrip('/')+'/'))
                            for x in roots):
                            continue
                        gets0=self.store.gets
                        hits,extra=self._oversize_query_hits(
                            entry,query,limit-len(results),glob,case_sensitive,
                            path_globs,authorized_roots,deadline,regex=regex)
                        cloud_fetches+=self.store.gets-gets0
                        warnings.extend(extra)
                        for hit in hits:
                            ident=(hit['source_host'],hit['path'])
                            if ident not in seen:
                                seen.add(ident);results.append(hit)
        if prefer_warm:
            results=phrase_hits(results)
            if skipped:
                warnings.insert(0,f'Hit limit reached; results from {skipped} candidate archive shards not included')
        note=incomplete_note(missed,total,unopened)
        if note:warnings.insert(0,note)
        elapsed_ms=round((time.monotonic()-started)*1000,2)
        return {
            'results':results[:limit],'partial':bool(warnings),'truncated':truncated,
            'warnings':warnings,'content_indexed':True,'scope':self.scope,
            'source_documents':self.manifest['documents'],
            'cache_bytes':self.used,'cache_limit_bytes':self.limit,
            'cloud_fetches':cloud_fetches,'elapsed_ms':round(elapsed_ms,2),
            'complete_for_policy':True,
        }

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('action',choices=['serve'])
    ap.add_argument('--config',type=Path,required=True)
    ap.add_argument('--root',type=Path,default=Path('/run/user')/str(os.getuid())/'grepmesh-cloud-index')
    ap.add_argument('--cache-mib',type=int,default=512)
    ap.add_argument('--scan-processes',type=int,default=8)
    ap.add_argument('--port',type=int,default=19435)
    args=ap.parse_args()
    ensure_tmpfs(args.root)
    scopes=json.loads(args.config.read_text())
    if not isinstance(scopes,list):raise ValueError('Cloud scope configuration must be a list')
    reader=MultiReader(CloudStore(),args.root,scopes,args.cache_mib,args.scan_processes)
    serve(reader,args.port)

if __name__=='__main__':main()
