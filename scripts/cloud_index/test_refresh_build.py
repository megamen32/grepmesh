import sys,gzip,json,tempfile,unittest
from pathlib import Path
from unittest import mock
import refresh_source as r
class RefreshBuild(unittest.TestCase):
    def test_partitions_are_released_as_soon_as_they_are_indexed(self):
        with tempfile.TemporaryDirectory() as d:
            d=Path(d)
            for n in ('0','1','2','oversize'):
                with gzip.open(d/(n+'.gz'),'wt') as f: f.write('{}\n')
            left=[]
            class P:
                gram_spec={'key':'k','sha256':'s'}
                def __init__(s,*a,**k): pass
                def publish(s,scope,stream): list(stream); left.append(sorted(p.name for p in d.glob('*.gz')))
            with mock.patch.object(r,'Publisher',P), mock.patch.object(r,'publish_oversize',lambda *a,**k: list(a[3]) and {'gram_filter':'big'}):
                e=r.build(None,d,{'generation':'g'*8,'oversized':1},'h','/',3)
            self.assertEqual([x['gram_filter'] for x in e],[P.gram_spec]*3); self.assertEqual(e[0]['oversize']['gram_filter'],'big')
            self.assertEqual([len(x) for x in left],[4,3,2])
            self.assertEqual(list(d.glob('*.gz')),[])

if __name__ == '__main__':
    unittest.main()
