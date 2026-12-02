"""Untimed full-output gate for all 13 methods plus both no-text layouts."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import runtime as r
from benchmark_recovery import prepare,oracle
from test_benchmark_recovery import fixture
from trajectory_core import dumps

def main():
    base=Path('/experiment/gate_fixture_'+os.environ.get('GATE_ATTEMPT','1'));base.mkdir(exist_ok=False)
    source=base/'source.jsonl';source.write_text('\n'.join(dumps(c) for c in fixture())+'\n')
    stage=base/'stage';prepare(source,stage)
    queries=r.read(stage/'workload.json')['queries'];truth={q['qid']:oracle(source,q) for q in queries}
    methods=['ts_dag','ts_flat','postgres_shared','postgres','duckdb','parquet','file_zstd',*r.old.paper.METHODS,'ts_dag_no_text','ts_flat_no_text']
    checks=[]
    for method in methods:
        r.event('correctness_gate',method=method)
        context=r.old.postgres(stage) if method.startswith('postgres') else contextlib.nullcontext()
        with context:
            if method.startswith('ts_'):
                store=stage/'stores'/method;store.parent.mkdir(exist_ok=True)
                args=['trajstore','create','--store',str(store),'--mechanism',method.replace('_no_text','')]
                if method.endswith('_no_text'):args+=['--no-text-index']
                subprocess.run(args,check=True)
                subprocess.run(['trajstore','import','--store',str(store),'--input',str(stage/'canonical.jsonl'),'--batch-records','3'],check=True)
                subprocess.run(['trajstore','repack-index','--store',str(store)],check=True)
                worker=r.common.ResidentWorker(store,'auto',True,budget=0 if method.endswith('_no_text') else 2048,lookup=8 if method.endswith('_no_text') else 512)
                original_null=worker.null
            else:
                if method.startswith('postgres'):
                    with r.old.generic.psycopg.connect() as c:c.execute('CREATE EXTENSION IF NOT EXISTS pg_trgm')
                (r.old.paper.build if method in r.old.paper.METHODS else r.old.generic.build)(stage,method)
                worker=r.old.open_store(stage,method,'content_first');original_null=None
            try:
                for q in queries:
                    with tempfile.TemporaryFile() as out:
                        output,stats=r.query_once(method,worker,q,out);out.seek(0);raw=out.read()
                    actual=dict(bytes=len(raw),rows=raw.count(b'\n'),sha256=hashlib.sha256(raw).hexdigest())
                    passed=actual==truth[q['qid']] and all(actual[k]==output[k] for k in ['bytes','rows'])
                    checks.append(dict(method=method,qid=q['qid'],template=q['template'],passed=passed,actual=actual,expected=truth[q['qid']]))
                    r.save(r.OUT/'gate_checks.json',checks)
                    assert passed,checks[-1]
            finally:
                if original_null is not None:worker.null=original_null
                worker.close()
    r.save(r.OUT/'gate.json',dict(passed=True,methods=methods,checks=len(checks),queries=len(queries),resources=r.common.limits(),performance_measurement=False))

if __name__=='__main__':main()
