#!/usr/bin/env python3
"""Prepare identical complete records and validate every backend against source values.

This is a correctness/recovery runner, not a resource-controlled paper benchmark.
It never overwrites a stage, store or report, and never ranks invalid answers.
"""
from __future__ import annotations
import argparse
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
import tempfile
import time

from trajectory_core import (META_COLS, Sink, assemble, digest, dumps, emit_hits,
    file_hash, full_row, input_parts, loads, matches, normalize, public_meta, save)
from trajectory_prepare import CALL_SCHEMA, PART_SCHEMA, MEMBER_SCHEMA, Writer, parquet_rows
from trajectory_analytics import ANALYTICAL, CONTRACT, FACT_COLS, TOOL_COLS, facts, reference

VERSION = "recovery-canonical-v1"
FILES = ["canonical.jsonl", "calls.parquet", "parts.parquet", "members.parquet",
         "analytics_calls.parquet", "tool_usage.parquet"]


def canonical_row(c):
    required = {"source", "trajectory_key", "call_key", "source_sequence", "valid", "external_cid", "input", "output", "metadata"}
    if required - c.keys():
        raise ValueError(f"incomplete canonical record: {sorted(required-c.keys())}; resolve attachments before preparation")
    for key in ["input", "output"]:
        v = c[key]
        if isinstance(v, dict) and {"path", "json_pointer"} <= v.keys() and v.keys() <= {"path", "json_pointer", "raw_value_sha256"}:
            raise ValueError(f"unresolved {key} reference; full payload is required")
    for key in ["external_cid", "source_sequence"]:
        if type(c[key]) is not int or c[key] < (1 if key == "external_cid" else 0):
            raise ValueError(f"invalid {key}")
    if type(c["valid"]) is not bool or any(not isinstance(c[k], str) for k in ["source", "trajectory_key", "call_key"]):
        raise ValueError("invalid canonical metadata types")
    record = dict(source=c["source"],rid=c["trajectory_key"],call_key=c["call_key"],seq=c["source_sequence"],
                  stamp=c.get("timestamp"),valid=c["valid"],input=c["input"],output=c["output"],metadata=c["metadata"])
    return normalize(record, c["external_cid"])


def source_records(path):
    with Path(path).open() as f:
        for line in f:
            if not line.strip(): continue
            c=loads(line)
            yield canonical_row(c), c["input"], c["output"], c["metadata"]


def prepare(source, root):
    import pyarrow as pa
    root=Path(root);source=Path(source)
    root.mkdir(parents=True,exist_ok=False)
    (root/"INCOMPLETE").write_text("Preparation has not passed all checks.\n")
    started=time.perf_counter()
    schemas={"calls":CALL_SCHEMA,"parts":PART_SCHEMA,"members":MEMBER_SCHEMA,
             "analytics_calls":pa.schema([(c,pa.string() if c in {"model","status"} else pa.int64()) for c in FACT_COLS]),
             "tool_usage":pa.schema([(c,pa.string() if c=="tool_name" else pa.int64()) for c in TOOL_COLS])}
    writers={name:Writer(root/f"{name}.parquet",schema) for name,schema in schemas.items()}
    counts=defaultdict(int); source_hash=hashlib.sha256(); metas=[]; next_bid=0
    # Only staging bookkeeping lives here; no body dictionary grows with dataset size.
    with tempfile.TemporaryDirectory(prefix="recovery-parts-") as tmp:
        con=sqlite3.connect(str(Path(tmp)/"dictionary.sqlite"))
        con.execute("PRAGMA cache_size=-16384")
        con.execute("CREATE TABLE parts (digest TEXT PRIMARY KEY,bid INTEGER,payload TEXT)")
        con.execute("CREATE TABLE ids (cid INTEGER PRIMARY KEY,source TEXT,call_key TEXT,UNIQUE(source,call_key))")
        try:
            with source.open('rb') as f, (root/"canonical.jsonl").open('w') as native:
                for raw in f:
                    source_hash.update(raw)
                    if not raw.strip():continue
                    c=loads(raw);row=canonical_row(c)
                    con.execute("INSERT INTO ids VALUES (?,?,?)",[row['cid'],row['source'],row['call_key']])
                    # Preserve IDs verbatim for every backend. No source-prefix rewrites.
                    native.write(dumps(c)+'\n')
                    writers['calls'].add(row,sum(len(row[k].encode()) for k in ['input','output','metadata']))
                    parts=[]
                    for pk,name,pos,value in input_parts(c['input']):
                        payload=dumps(value);h=digest(payload);size=len(payload.encode())
                        old=con.execute("SELECT bid,payload FROM parts WHERE digest=?",[h]).fetchone()
                        if old:
                            bid, prior=old
                            if prior!=payload:raise ValueError("input-part hash collision")
                        else:
                            next_bid+=1;bid=next_bid
                            con.execute("INSERT INTO parts VALUES (?,?,?)",[h,bid,payload])
                            writers['parts'].add(dict(bid=bid,digest=h,nbytes=size,payload=payload),size)
                        writers['members'].add(dict(cid=row['cid'],part_kind=pk,field_name=name,pos=pos,bid=bid))
                        parts.append((pk,name,pos,payload));counts['member_occurrences']+=1
                    if assemble(row['kind'],parts)!=row['input']:raise ValueError("input reconstruction mismatch")
                    fact,tools=facts(c['input'],c['output'],c['metadata'])
                    writers['analytics_calls'].add(dict(cid=row['cid'],**fact))
                    for name,n in sorted(tools.items()):
                        writers['tool_usage'].add(dict(cid=row['cid'],tool_name=name,occurrences=n))
                    metas.append(public_meta(row));counts['calls']+=1
                    for key in ['input','output','metadata']:counts[key+'_bytes']+=len(row[key].encode())
                    if counts['calls']%128==0:con.commit()
        finally:
            for w in writers.values():w.close()
            con.close()
    if not counts['calls']:raise ValueError("empty canonical input")
    save(root/'manifest.json',dict(version=VERSION,analytics_contract=CONTRACT,complete=True,
        source=str(source.resolve()),source_sha256=source_hash.hexdigest(),**counts,unique_parts=next_bid,
        preparation_seconds=time.perf_counter()-started,
        files={name:dict(bytes=(root/name).stat().st_size,sha256=file_hash(root/name)) for name in FILES}))
    save(root/'workload.json',make_workload(root,metas))
    (root/'INCOMPLETE').unlink()
    return json.loads((root/'manifest.json').read_text())


def verify_stage(root):
    root=Path(root)
    if (root/'INCOMPLETE').exists():raise ValueError('incomplete stage')
    manifest=json.loads((root/'manifest.json').read_text())
    if manifest.get('version')!=VERSION or manifest.get('analytics_contract')!=CONTRACT or not manifest.get('complete'):
        raise ValueError('unvalidated or incompatible stage; legacy e1 stores must be rebuilt in a new directory')
    for name in FILES:
        if file_hash(root/name)!=manifest['files'][name]['sha256']:
            raise ValueError(f'stage changed: {name}')
    return manifest


def make_workload(root, metas):
    queries=[]
    for source in sorted({m['source'] for m in metas}):
        rows=sorted([m for m in metas if m['source']==source],key=lambda r:r['cid'])
        r=rows[0];rid=r['rid'];cid=r['cid']
        def add(t,mode='',**args):queries.append(dict(qid=f'q{len(queries):03d}',template=t,mode=mode,source=source,**args))
        add('T01','recorded_calls_complete');add('T01','recorded_calls_complete',rid=rid);add('T02','metadata',rid=rid)
        add('T06','full',cid=cid);add('T06','tail',cid=cid,k=2);add('T06','tail',cid=cid,k=0)
        for word in ['error','function','__recovery_absent_7ff81__','a','针']:
            add('T03','input_string_leaves',needle=word)
        add('T08','session_input_string_leaves',rid=rid,needle='error')
        add('T10','per_trajectory_observed_call_counts');add('T11','input_part_reuse')
        add('T10','per_trajectory_observed_call_counts',rid=rid,min_seq=r['seq'],valid_only=True)
        add('T11','input_part_reuse',cid=cid,valid_only=True)
        cids={m['cid'] for m in rows}
        names=sorted({r['tool_name'] for r in parquet_rows(root/'tool_usage.parquet') if r['cid'] in cids})
        models=sorted({r['model'] for r in parquet_rows(root/'analytics_calls.parquet') if r['cid'] in cids and r['model'] is not None})
        statuses=sorted({r['status'] for r in parquet_rows(root/'analytics_calls.parquet') if r['cid'] in cids and r['status'] is not None})
        a=names[0] if names else '__absent_tool__';b=names[-1] if names else '__other_tool__'
        for n in [0,1,2]:add('T12',tool_name=a,threshold=n)
        add('T12',tool_name=a,threshold=1,cid=cid,valid_only=True)
        add('T13');add('T20')
        for t in ['T14','T21']:
            for n in [0,1,2]:add(t,min_turns=n)
        add('T15',status_list=statuses);add('T22',status_codes=statuses)
        add('T16',model_name=models[0] if models else '__absent_model__')
        add('T16',model_name='__absent_model__')
        add('T17',tool_a=a,tool_b=b);add('T17',tool_a=a,tool_b=a)
        for n in [0,1,2]:add('T18',min_tools=n)
        add('T19',limit=10)
    return dict(contract=CONTRACT,kind='correctness_recovery',queries=queries,
        parameter_policy='source identifiers and sorted distinct analytic values; literals fixed before engine timing')


def selected(row,q):
    return (row['source']==q['source'] and
        all(q.get(k) is None or row[field]==q[k] for k,field in [('cid','cid'),('rid','rid')]) and
        (q.get('min_seq') is None or row['seq']>=q['min_seq']) and
        (q.get('max_seq') is None or row['seq']<=q['max_seq']) and
        (not q.get('valid_only') or row['valid']))


def oracle(path,q):
    sink=Sink(verify=True);t=q['template']
    if t in ANALYTICAL:
        for row in reference(source_records(path),q):sink.write(dumps(row)+'\n')
        return sink.result()
    # Results and group memberships spill to SQLite instead of retaining huge outputs.
    with tempfile.TemporaryDirectory(prefix='recovery-oracle-') as tmp:
        db=sqlite3.connect(str(Path(tmp)/'rows.sqlite'))
        db.execute('PRAGMA cache_size=-16384')
        db.execute('CREATE TABLE output (cid INTEGER,path TEXT,offset INTEGER,payload BLOB)')
        db.execute('CREATE TABLE reuse (digest TEXT,nbytes INTEGER,rid TEXT)')
        totals=defaultdict(lambda:[0,0,0])
        for row,inp,out,meta in source_records(path):
            if not selected(row,q):continue
            if t in {'T01','T02'}:
                data=dumps(public_meta(row))+'\n' if q['mode']=='metadata' else full_row(row)
                db.execute('INSERT INTO output VALUES (?,?,?,?)',[row['cid'],'',0,data])
            elif t=='T06':
                value=inp if q['mode']=='full' else ([] if q['k']==0 else (inp if isinstance(inp,list) else inp['messages'])[-q['k']:])
                db.execute('INSERT INTO output VALUES (?,?,?,?)',[row['cid'],'',0,dumps(value)+'\n'])
            elif t in {'T03','T08'}:
                if not q['needle']:raise ValueError('empty search literal')
                for path,off in matches(inp,q['needle']):
                    db.execute('INSERT INTO output VALUES (?,?,?,?)',[row['cid'],path,off,dumps(dict(cid=row['cid'],path=path,offset=off))+'\n'])
            elif t=='T10':
                a=totals[row['rid']];a[0]+=1;a[1]+=int(row['valid']);a[2]+=row['input_bytes']
            elif t=='T11':
                units=inp if isinstance(inp,list) else list(inp['messages'])+[v for k,v in inp.items() if k!='messages']
                for value in units:
                    data=dumps(value).encode();db.execute('INSERT INTO reuse VALUES (?,?,?)',[hashlib.sha256(data).hexdigest(),len(data),row['rid']])
            else:raise ValueError(f'unsupported template: {t}')
        if t=='T10':
            for rid,(calls,valid,size) in sorted(totals.items()):sink.write(dumps(dict(rid=rid,calls=calls,valid_inputs=valid,input_bytes=size))+'\n')
        elif t=='T11':
            for h,size,n,runs in db.execute('SELECT digest,nbytes,COUNT(*),COUNT(DISTINCT rid) FROM reuse GROUP BY digest,nbytes ORDER BY digest'):
                sink.write(dumps(dict(digest=h,nbytes=size,occurrences=n,trajectories=runs))+'\n')
        else:
            for data, in db.execute('SELECT payload FROM output ORDER BY cid,path,offset'):sink.write(data)
        db.close()
    return sink.result()


class Native:
    def __init__(self,binary,path,plan,prepare_analytics=True,retain_cache=True):
        self.stderr=tempfile.TemporaryFile()
        args=[str(binary),'benchmark-worker','--store',str(path),'--plan',plan]
        if retain_cache:args.append('--retain-cache')
        if prepare_analytics:args.append('--prepare-analytics')
        self.process=subprocess.Popen(args,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.stderr)
        try:
            self.ready=json.loads(self.process.stdout.readline())
            if not self.ready.get('ready'):raise RuntimeError('native worker did not become ready')
        except Exception:
            self.process.stdin.close();self.process.stdout.close()
            if self.process.poll() is None:self.process.terminate()
            self.process.wait();self.stderr.seek(0);error=self.stderr.read().decode(errors='replace');self.stderr.close()
            raise RuntimeError('native worker startup failed: '+error)

    def exact(self,n):
        data=bytearray()
        while len(data)<n:
            chunk=self.process.stdout.read(n-len(data))
            if not chunk:raise RuntimeError('native worker closed a frame')
            data.extend(chunk)
        return data
    def query(self,q):
        self.process.stdin.write((dumps(q)+'\n').encode());self.process.stdin.flush()
        h=hashlib.sha256();size=rows=0
        while True:
            n=struct.unpack('<I',self.exact(4))[0]
            if n==0:break
            block=self.exact(n);h.update(block);size+=n;rows+=block.count(b'\n')
        status=json.loads(self.exact(struct.unpack('<I',self.exact(4))[0]))
        if not status.get('ok'):raise RuntimeError(status)
        if status['stats']['rows']!=rows or status['stats']['bytes']!=size:raise ValueError('framing/statistics mismatch')
        return dict(rows=rows,bytes=size,sha256=h.hexdigest()),status['stats']
    def close(self):
        self.process.stdin.close();code=self.process.wait();self.process.stdout.close();self.stderr.close()
        if code:raise RuntimeError(f'native worker exit {code}')


def check(root,binary,out,methods,plan='auto'):
    from trajectory_backends import Store,build
    root=Path(root);binary=Path(binary).resolve();out=Path(out)
    manifest=verify_stage(root);out.mkdir(parents=True,exist_ok=False)
    workload=json.loads((root/'workload.json').read_text());queries=workload['queries']
    if not queries or len({q['qid'] for q in queries})!=len(queries):raise ValueError('empty workload or duplicate query IDs')
    if len(set(methods))!=len(methods):raise ValueError('duplicate methods')
    expected={q['qid']:oracle(root/'canonical.jsonl',q) for q in queries}
    save(out/'oracle.json',expected)
    report=dict(version=VERSION,purpose='correctness_recovery',performance_comparable=False,
        reason='Not a controlled 8-core/16-GiB performance run; wall times are validation diagnostics including hashing.',
        stage_manifest_sha256=file_hash(root/'manifest.json'),workload_sha256=file_hash(root/'workload.json'),
        native_binary_sha256=file_hash(binary),
        expected_queries=len(queries),
        adapter_sha256={p.name:file_hash(p) for p in [Path(__file__),Path(__file__).with_name('trajectory_analytics.py'),Path(__file__).with_name('trajectory_backends.py'),Path(__file__).with_name('trajectory_core.py'),Path(__file__).with_name('analytical_tables.py')]},
        methods={},checks=[],passed=False)
    for method in methods:
        opened=None;begin=time.perf_counter()
        try:
            if method in {'dag','flat'}:
                path=root/'stores'/('trajstore_'+method)
                if path.exists():raise ValueError(f'refusing to use unbound existing store: {path}')
                path.parent.mkdir(exist_ok=True)
                log=(out/(method+'_build.log')).open('wb')
                try:
                    subprocess.run([str(binary),'create','--store',str(path),'--mechanism','ts_'+method],stdout=log,stderr=log,check=True)
                    subprocess.run([str(binary),'import','--store',str(path),'--input',str(root/'canonical.jsonl'),'--batch-records','128'],stdout=log,stderr=log,check=True)
                finally:log.close()
                build_s=time.perf_counter()-begin;opening=time.perf_counter();opened=Native(binary,path,plan)
                info=dict(build_seconds=build_s,launch_to_ready_seconds=time.perf_counter()-opening,**opened.ready)
            else:
                info=build(root,method);opening=time.perf_counter();opened=Store(root,method)
                info['open_seconds']=time.perf_counter()-opening
            report['methods'][method]=dict(status='checking',**info)
            for q in queries:
                start=time.perf_counter()
                try:
                    if isinstance(opened,Native):actual,stats=opened.query(q)
                    else:
                        sink=Sink(verify=True);opened.query(q,sink);actual=sink.result();stats={}
                    ok=actual==expected[q['qid']]
                    record=dict(method=method,qid=q['qid'],template=q['template'],passed=ok,actual=actual,expected=expected[q['qid']],stats=stats,
                                validation_wall_seconds=time.perf_counter()-start)
                except Exception as e:
                    if not isinstance(opened,Native) and opened.pg:
                        opened.con.rollback()
                    record=dict(method=method,qid=q['qid'],template=q['template'],passed=False,error=str(e))
                report['checks'].append(record)
            passed=all(r['passed'] for r in report['checks'] if r['method']==method)
            report['methods'][method]['status']='passed' if passed else 'failed'
        except Exception as e:report['methods'][method]=dict(status='failed',error=str(e))
        finally:
            if opened is not None:
                try:opened.close()
                except Exception as e:report['methods'][method]['status']='failed';report['methods'][method]['close_error']=str(e)
            save(out/'validation.json',report)
    report['passed']=bool(methods) and all(report['methods'][m]['status']=='passed' for m in methods)
    save(out/'validation.json',report)
    return report


def validated_report(result):
    if result.get('version') != VERSION or not result.get('passed') or not result.get('methods') or not result.get('expected_queries'):
        return False
    checks = result.get('checks', [])
    methods = result['methods']
    if len(checks) != len(methods) * result['expected_queries']:
        return False
    if any(m.get('status') != 'passed' for m in methods.values()):
        return False
    keys = {(r.get('method'), r.get('qid')) for r in checks}
    return len(keys) == len(checks) and all(r.get('method') in methods and r.get('passed') and r.get('actual') is not None and r.get('actual') == r.get('expected') for r in checks)


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__);sub=ap.add_subparsers(dest='command',required=True)
    p=sub.add_parser('prepare');p.add_argument('--input',required=True,type=Path);p.add_argument('--dest',required=True,type=Path)
    p=sub.add_parser('check');p.add_argument('--root',required=True,type=Path);p.add_argument('--binary',required=True,type=Path)
    p.add_argument('--output',required=True,type=Path);p.add_argument('--methods',nargs='+',choices=['dag','flat','file_zstd','duckdb','parquet','postgres','postgres_shared'],default=['dag','flat','file_zstd','duckdb','parquet'])
    p.add_argument('--plan',choices=['auto','scope_first','content_first','content_placements'],default='auto')
    p=sub.add_parser('report');p.add_argument('--validation',required=True,type=Path)
    args=ap.parse_args(argv)
    if args.command=='prepare':result=prepare(args.input,args.dest);print(json.dumps(result,ensure_ascii=False,indent=2))
    elif args.command=='check':
        result=check(args.root,args.binary,args.output,args.methods,args.plan)
        print(json.dumps(dict(passed=result['passed'],checks=len(result['checks']),output=str(args.output)),indent=2))
        if not result['passed']:raise SystemExit(1)
    else:
        result=json.loads(args.validation.read_text())
        if not validated_report(result):
            raise SystemExit('Refusing an unvalidated comparison: inspect mismatches and rebuild from identical full records.')
        print(f"Correctness checks passed: {len(result['checks'])}. This report contains no performance ranking.")

if __name__=='__main__':main()
