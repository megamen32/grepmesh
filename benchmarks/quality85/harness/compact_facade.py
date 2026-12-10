#!/usr/bin/env python3
"""V2 equal physical-line context adapter; frozen V1 remains replayable."""
import hashlib
from pathlib import Path
import facade as v1


class CompactFacade(v1.Facade):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.search_bytes=0
        self.returned_paths=set()

    def source(self,path):
        relative=self.relative(path)
        raw=(v1.FIXTURE/relative).read_bytes()
        assert hashlib.sha256(raw).hexdigest()==self.files[relative]['sha256'],'frozen source drift'
        return relative,raw.decode('utf-8').splitlines()

    def physical(self,relative,lines,start,end):
        text='\n'.join(f'{n}: {lines[n-1]}' for n in range(start,end+1))
        self.source_bytes+=len(text.encode())
        return {'path':str(Path(self.manifest['root'])/relative),'start_line':start,
                'end_line':end,'text':text,'source_sha256':self.files[relative]['sha256'],
                'freshness':'fixture_source_verified'}

    def passage(self,path,start,end):
        relative,lines=self.source(path)
        if relative not in self.returned_paths:
            raise ValueError('read_text requires a path previously returned by search')
        start=int(start);end=int(end)
        if not 1<=start<=end<=len(lines):raise ValueError('invalid physical source range')
        remaining=16384-self.source_bytes
        accepted=[]
        for n in range(start,end+1):
            candidate='\n'.join(accepted+[f'{n}: {lines[n-1]}'])
            if len(candidate.encode())>remaining:break
            accepted.append(f'{n}: {lines[n-1]}')
        if not accepted:raise ValueError('source budget exhausted: no complete requested line fits')
        result=self.physical(relative,lines,start,start+len(accepted)-1)
        result['truncated']=result['end_line']<end
        result['budget_exhausted']=self.source_bytes>=16384 or result['truncated']
        return result

    def search(self,query):
        if self.native is None:self.native=v1.Native(self.engine,self.endpoint,self.index)
        data=self.native.search(query)
        hits=data.get('results',[]) if self.engine=='grepmesh' else data.get('hits',{}).get('hits',[])
        results=[];omitted=[];before=self.source_bytes
        for rank,hit in enumerate(hits[:5],1):
            source=hit.get('_source',hit)
            path=source.get('ax_path') or source.get('path')
            relative,lines=self.source(path)
            self.returned_paths.add(relative)
            # Native XERJ _passage offsets are character offsets, never line bounds.
            anchor=(hit.get('match_line') or source.get('match_line') or source.get('start_line',1)) if self.engine=='xerj' else hit.get('line_number',source.get('line_number',source.get('start_line',1)))
            anchor=int(anchor)
            if not 1<=anchor<=len(lines):
                omitted.append({'rank':rank,'path':str(Path(self.manifest['root'])/relative),'reason':'native_anchor_outside_source'})
                continue
            cap=min(1024,5120-(self.source_bytes-before),8192-self.search_bytes,16384-self.source_bytes)
            start=end=anchor
            size=lambda a,b:len('\n'.join(f'{n}: {lines[n-1]}' for n in range(a,b+1)).encode())
            if size(start,end)>cap:
                omitted.append({'rank':rank,'path':str(Path(self.manifest['root'])/relative),
                                'start_line':anchor,'end_line':anchor,'match_line':anchor,
                                'text_omitted':True,'evidence':False,
                                'reason':'budget_exhausted' if cap<1024 else 'anchor_line_exceeds_window'})
                continue
            # Grow around the native match, never take a prefix that loses it.
            while True:
                options=[]
                if start>1:options.append((start-1,end))
                if end<len(lines):options.append((start,end+1))
                options.sort(key=lambda pair:abs((anchor-pair[0])-(pair[1]-anchor)))
                next_span=next((span for span in options if size(*span)<=cap),None)
                if next_span is None:break
                start,end=next_span
            result=self.physical(relative,lines,start,end)
            self.search_bytes+=len(result['text'].encode())
            result.update(rank=rank,match_line=anchor,truncated=start>1 or end<len(lines))
            results.append(result)
        return {'results':results,'omitted':omitted,
                'partial':bool(data.get('partial',False) or data.get('timed_out',False)),
                'budget_exhausted':self.search_bytes>=8192 or any(x['reason']=='budget_exhausted' for x in omitted),
                'search_source_bytes_remaining':8192-self.search_bytes,
                'source_bytes_remaining':16384-self.source_bytes}

if __name__=='__main__':
    v1.Facade=CompactFacade
    v1.main()
