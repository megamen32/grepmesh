#!/usr/bin/env python3
"""Verify error/budget observability without model inference or source mutation."""
import hashlib,json,tempfile
from pathlib import Path
from facade import Facade,ROOT


def main():
    with tempfile.TemporaryDirectory(prefix='quality85-preflight-') as directory:
        log=Path(directory)/'calls.jsonl'
        facade=Facade('grepmesh','http://127.0.0.1:1/mcp','unused',str(log))
        for n in range(8):facade.tool('read_text',{'path':'AGENTS.md','start_line':1,'end_line':1})
        try:facade.tool('read_text',{'path':'AGENTS.md','start_line':1,'end_line':1})
        except ValueError:pass
        else:raise AssertionError('ninth call was not rejected')
        rows=[json.loads(x) for x in log.read_text().splitlines()]
        assert len(rows)==9 and rows[-1]['budget_rejected'] and rows[-1]['outcome']=='error'
        errorlog=Path(directory)/'errors.jsonl'
        broken=Facade('grepmesh','http://127.0.0.1:1/mcp','unused',str(errorlog))
        try:broken.tool('search',{'query':'transport preflight'})
        except Exception:pass
        else:raise AssertionError('closed endpoint unexpectedly succeeded')
        errors=[json.loads(x) for x in errorlog.read_text().splitlines()]
        assert len(errors)==1 and errors[0]['outcome']=='error' and errors[0]['error']
    versions={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(Path(__file__).parent.iterdir()) if p.suffix in ['.py','.md']}
    receipt={'budget_observability':{'attempted':9,'completed':8,'errors':1,'ninth_call_rejected':True},
             'transport_error_recorded':True,'harness_files_sha256':versions}
    output=ROOT/'benchmarks/quality85/runs/harness-preflight.json'
    output.write_text(json.dumps(receipt,indent=2)+'\n')
    print(json.dumps(receipt))


if __name__=='__main__':main()
