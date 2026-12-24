import sys,tempfile,unittest,json,io,gzip
from pathlib import Path
from unittest import mock
import refresh_source as r, cloud_outbox
class RefreshOutbox(unittest.TestCase):
    def run_main(self,limit):
        with tempfile.TemporaryDirectory() as d:
            d=Path(d); (d/'root').mkdir(); (d/'scopes.json').write_text('[]')
            seen={}
            def build(staging,scratch,receipt,*a):
                f=scratch/'upload'/'scopes'/'s'/'latest.json'; f.parent.mkdir(parents=True); f.write_text('x'*100)
                return [{'scope':'s','source_host':'h'}]
            def deliver(args,directory,entries): seen['files']=[p.name for p in Path(directory).rglob('*') if p.is_file()]
            real=cloud_outbox.Outbox
            out=io.StringIO()
            with mock.patch.object(r,'ensure_tmpfs',lambda *a:None), mock.patch.object(r,'partition',lambda *a:{'generation':'g','oversized':0}), \
                 mock.patch.object(r,'build',build), mock.patch.object(r,'deliver',deliver), mock.patch.object(r,'StagingStore',mock.Mock(return_value=mock.Mock(puts=1))), \
                 mock.patch.object(r,'Outbox',lambda root,host: real(root,host,max_bytes=limit)), mock.patch('sys.stdout',out), \
                 mock.patch('sys.argv',['x','--host','h','--source-root','/','--root',str(d/'root'),'--reader-config',str(d/'scopes.json'),'--outbox-dir',str(d/'outbox')]):
                r.main()
            return seen, json.loads(out.getvalue().strip().splitlines()[-1])
    def test_a_packet_over_the_outbox_limit_is_still_published(self):
        seen,res=self.run_main(10)
        self.assertEqual(seen['files'],['latest.json']); self.assertEqual(res['action'],'published'); self.assertFalse(res['outbox_pending'])
    def test_a_normal_packet_goes_through_the_outbox(self):
        seen,res=self.run_main(10**6)
        self.assertEqual(seen['files'],['latest.json']); self.assertTrue(res['outbox_pending'])

if __name__ == '__main__':
    unittest.main()
