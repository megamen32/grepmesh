import sys,json,tempfile,unittest,hashlib
from unittest import mock
from pathlib import Path
import cloud_index as ci
def stream(docs):
    h=hashlib.sha256(); yield json.dumps({'kind':'begin','format':1,'source_host':'h','source_root':'/','policy':'p'})+'\n'
    for p,b in docs:
        s=ci.digest(b.encode()); h.update(ci.json_bytes([p,s])); yield json.dumps({'kind':'document','path':p,'body':b,'size':len(b),'mtime_ns':0,'sha256':s})+'\n'
    yield json.dumps({'kind':'end','count':len(docs),'logical_sha256':h.hexdigest(),'complete_for_policy':True,'skipped':{}})+'\n'
class ReadExactShard(unittest.TestCase):
    def setUp(self):
        self.d=tempfile.TemporaryDirectory(); self.addCleanup(self.d.cleanup); d=Path(self.d.name)
        # Every body mentions every path, so no filter can rule a shard out.
        paths=[f'/r/file-{i:02}.txt' for i in range(30)]; allp='\n'.join(paths)
        self.docs=[(p,f'body {i}\n{allp}') for i,p in enumerate(paths)]
        self.store=ci.MemoryStore(); m=ci.Publisher(self.store,d,8*1024*1024,1).publish('s',stream(self.docs))
        self.assertEqual(len(m['parts']),30)
        self.r=ci.Reader(self.store,d,'s'); self.r.refresh(); self.store.gets=0
    def test_reading_the_last_file_downloads_one_shard(self):
        out=self.r.read_text('/r/file-29.txt',1,1)
        self.assertEqual(out['chunks'][0]['lines'][0]['text'],'body 29'); self.assertLessEqual(self.store.gets,2)
    def test_every_file_is_read_from_its_own_shard(self):
        for i,(p,_) in enumerate(self.docs): self.assertEqual(self.r.read_text(p,1,1)['chunks'][0]['lines'][0]['text'],f'body {i}')
    def test_a_missing_file_needs_no_shard(self):
        with self.assertRaises(FileNotFoundError): self.r.read_text('/r/file-2')
        self.assertLessEqual(self.store.gets,1)
    def test_an_unavailable_path_index_falls_back_to_the_scan(self):
        del self.store.objects[self.r.manifest['path_index']['key']]
        self.assertEqual(self.r.read_text('/r/file-03.txt',1,1)['chunks'][0]['lines'][0]['text'],'body 3')

if __name__ == '__main__':
    unittest.main()
