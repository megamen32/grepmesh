"""Guard the preregistered acceptance boundaries without invoking a judge."""
import contextlib,copy,io,json,pathlib,tempfile,unittest
import grade
class Gates(unittest.TestCase):
 def setUp(self):
  tasks=grade.read(grade.BASE/'contract/tasks.json')['tasks'];self.rows=[]
  for engine in ['grepmesh','xerj']:
   for p in [1,2]:
    for t in tasks:
     self.rows.append(dict(blind_id=str(len(self.rows)),trial_id=f'{engine}-{p}-{t["id"]}',task_id=t['id'],engine=engine,**{'pass':p},answerable=t['answerable'],**{'class':t['class']},deterministic_errors=[],answer_sha256='test'))
 def run_rows(self,rows,fail=()):
  with tempfile.TemporaryDirectory(prefix='quality85-grading-gates-')as d:
   d=pathlib.Path(d);grade.write(d/'mapping.private.json',rows)
   grade.write(d/'grades.blind.json',[dict(blind_id=x['blind_id'],verdict='FAIL'if x['blind_id']in fail else'PASS',reason_code='supported',explanation='private')for x in rows])
   with contextlib.redirect_stdout(io.StringIO()):grade.finalize(d,d/'public.json')
   return grade.read(d/'public.json')
 def test_complete_and_missing(self):
  self.assertTrue(self.run_rows(self.rows)['gates']['grepmesh']['accepted'])
  r=self.run_rows(self.rows[:-1]);self.assertFalse(r['complete96']);self.assertFalse(r['gates']['xerj']['accepted'])
 def test_duplicate_not_replacement(self):
  r=copy.deepcopy(self.rows);r[-1]['task_id']=r[-2]['task_id']
  self.assertFalse(self.run_rows(r)['gates']['xerj']['accepted'])
 def test_natural_language_floor(self):
  ids=[x['blind_id']for x in self.rows if x['engine']=='grepmesh'and x['pass']==1 and x['class']=='natural_language'][:2]
  self.assertFalse(self.run_rows(self.rows,ids)['gates']['grepmesh']['accepted'])
 def test_negative_floor_and_protocol_fail(self):
  row=next(x for x in self.rows if x['engine']=='grepmesh'and not x['answerable'])
  row['deterministic_errors']=['tool_error']
  r=self.run_rows(self.rows);self.assertFalse(r['gates']['grepmesh']['accepted']);self.assertTrue(r['gates']['xerj']['accepted'])
 def test_positive_34_boundary(self):
  ids=[x['blind_id']for x in self.rows if x['engine']=='grepmesh'and x['answerable']and x['class']!='natural_language']
  self.assertTrue(self.run_rows(self.rows,ids[:6])['gates']['grepmesh']['accepted'])
  self.assertFalse(self.run_rows(self.rows,ids[:7])['gates']['grepmesh']['accepted'])
if __name__=='__main__':unittest.main()
