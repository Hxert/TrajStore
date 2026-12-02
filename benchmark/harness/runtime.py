"""One build and one query pass per configuration. Never retries a request."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import time

import psutil
import resident_common as common
import baseline as old
sys.path.insert(0, '/workspace/experiments/private_scale_v1')
from native_conversion import make_native_jsonl

OUT = Path('/report')
STAGE = Path('/source/prepared/seed_1701_n001000')
QUERIES = Path('/inputs')
WORK = Path('/experiment/jobs')
read, save, event = common.read, common.save, common.event

def memory(worker=None, full=False):
    m = common.snapshot(worker); rss = pss = 0; pss_ok = full
    for p in [psutil.Process(), *psutil.Process().children(recursive=True)]:
        try:
            rss += p.memory_info().rss
            if full:
                try: pss += p.memory_full_info().pss
                except (psutil.AccessDenied, AttributeError): pss_ok = False
        except psutil.NoSuchProcess: pass
    m.update(all_process_rss_sum_bytes=rss, all_process_pss_bytes=pss if pss_ok else None)
    return m

class Observer:
    def __enter__(self):
        self.process = subprocess.Popen([sys.executable, '/workspace/observer.py', str(os.getpid())])
        while not (OUT / 'observer_ready.json').exists():
            assert self.process.poll() is None
            time.sleep(.01)
        return self
    def __exit__(self, *args):
        (OUT / 'observer_stop').touch()
        assert self.process.wait() == 0
        assert not read(OUT / 'memory_summary.json')['errors']

def inventory(path):
    return {str(p.relative_to(path)):dict(bytes=p.stat().st_size, allocated_bytes=p.stat().st_blocks*512)
            for p in sorted(path.rglob('*')) if p.is_file()}

def native(args, name, binary='trajstore'):
    with (OUT / (name + '.stdout')).open('xb') as out, (OUT / (name + '.stderr')).open('xb') as err:
        p = subprocess.run([binary, *map(str,args)], stdout=out, stderr=err)
    if p.returncode:
        raise RuntimeError(f'{name} exited {p.returncode}; inspect retained stderr')
    return (OUT / (name + '.stdout')).read_bytes()

@contextlib.contextmanager
def phase(result, name):
    event(name); before = memory(); t = time.perf_counter()
    try: yield
    finally:
        result['stages'].append(dict(phase=name, seconds=time.perf_counter()-t, before=before, after=memory()))
        save(OUT / 'build_progress.json', result)

def build(method):
    job = WORK / method; job.mkdir(parents=True, exist_ok=False)
    (job / 'calls.parquet').symlink_to(STAGE / 'calls.parquet')
    expected = read(STAGE / 'prepared.json')
    mechanism = method.replace('_no_text', '')
    result = dict(status='running', method=method, tier=1000, source_calls=expected['calls'], stages=[])
    event('build_initializing', method=method)
    with Observer():
        start = time.perf_counter()
        if method.startswith('ts_'):
            store = job / 'store'
            with phase(result, 'format_conversion'): result['conversion'] = make_native_jsonl(job)
            with phase(result, 'create'):
                native(['create','--store',store,'--mechanism',mechanism] + (['--no-text-index'] if method.endswith('_no_text') else []), 'create')
            with phase(result, 'import'):
                commits = native(['import','--store',store,'--input',job/'calls.jsonl','--batch-records','1000'], 'import')
            with phase(result, 'repack_index'):
                result['repack'] = json.loads(native(['repack-index','--store',store], 'repack'))
            with phase(result, 'inspect'):
                result['inspection'] = json.loads(native(['inspect','--store',store], 'inspect'))
                files = inventory(store)
            assert result['inspection']['calls'] == expected['calls']
            assert result['inspection']['trajectories'] == 1000
            receipts = [json.loads(line) for line in commits.splitlines()]
            assert sum(len(x['call_ids']) for x in receipts) == expected['calls']
            result.update(store_bytes=sum(x['bytes'] for x in files.values()), files=files,
                commits=len(receipts), staging_jsonl_bytes=(job/'calls.jsonl').stat().st_size)
        else:
            # The dictionary is built once for this method and charged to its ready time.
            # Exit releases Arrow/conversion arenas before database import, as for native.
            with phase(result, 'parts_conversion'):
                with (OUT/'parts.log').open('x') as log:
                    p=subprocess.run([sys.executable,__file__,'parts','--method',method], stdout=log, stderr=subprocess.STDOUT)
                assert p.returncode == 0, f'parts conversion exited {p.returncode}'
            context = old.postgres(job) if method.startswith('postgres') else contextlib.nullcontext()
            with phase(result,'database_build'):
                with context:
                    if method.startswith('postgres'):
                        with old.generic.psycopg.connect() as con:
                            con.execute('CREATE EXTENSION IF NOT EXISTS pg_trgm')
                            con.execute('CREATE EXTENSION IF NOT EXISTS pg_stat_statements')
                    builder = old.paper.build if method in old.paper.METHODS else old.generic.build
                    storage = builder(job, method)
                    if method.startswith('postgres'):
                        storage['whole_instance_bytes_including_wal_and_system_catalogs'] = sum(
                            p.stat().st_size for p in (job/'pgdata').rglob('*') if p.is_file())
                    result.update(store_bytes=storage['store_bytes'], storage=storage)
        result.update(status='passed', ready_seconds=time.perf_counter()-start, memory=memory(full=True), resources=common.limits())
        event('build_complete', method=method, ready_seconds=result['ready_seconds'], store_bytes=result['store_bytes'])
    result['memory_observation']=read(OUT/'memory_summary.json')
    save(OUT/'build.json',result)

class SpoolSink:
    def __init__(self, file): self.file=file; self.rows=0; self.bytes=0
    def write(self, value):
        if isinstance(value,str): value=value.encode('utf-8')
        self.file.write(value); self.rows+=1; self.bytes+=len(value)
    def result(self):
        self.file.flush()
        return dict(rows=self.rows,bytes=self.bytes)

def query_once(method, worker, query, spool):
    if method.startswith('ts_'):
        worker.null=spool
        output, stats=worker.query({k:v for k,v in query.items() if k in common.KEYS}, False)
        return output, stats
    sink=SpoolSink(spool); worker.query(query,sink)
    return sink.result(),dict(getattr(worker,'stats',{}))

def session(method, budget=512, cycles=1, sensitivity=False, lookup=64):
    job=WORK/method; queries=read(QUERIES/'workload.json')['queries']; oracle=read(QUERIES/'oracle.json')['queries']
    if sensitivity:
        selected=set(read(QUERIES/'sensitivity_queries.json')['qids']); queries=[q for q in queries if q['qid'] in selected]
    assert queries and len({q['qid'] for q in queries})==len(queries)
    random.Random(1701).shuffle(queries)
    summary=dict(status='running',method=method,tier=1000,plan='auto' if method.startswith('ts_') else 'content_first',page_cache_mib=budget if method.startswith('ts_') else None,sensitivity=sensitivity,lookup_cache_mib=lookup if method.startswith('ts_') else None,
        sessions=1,cycles=cycles,warmup_requests=0,requests=0,full_output_checks=0,
        query_order=[q['qid'] for q in queries],output_sink='buffered_temporary_file',measurements=[])
    scratch=job/'scratch';scratch.mkdir(exist_ok=True)
    event('session_initializing',method=method)
    worker=None; original_null=None
    context=old.postgres(job) if method.startswith('postgres') else contextlib.nullcontext()
    with Observer():
        summary['before_open']=memory(); event('opening',method=method)
        t=time.perf_counter()
        with context:
            server_ready_seconds=time.perf_counter()-t
            worker_start=time.perf_counter()
            worker=(common.ResidentWorker(job/'store','auto',True,budget=budget,prepare=True,lookup=lookup) if method.startswith('ts_')
                    else old.open_store(job,method,'content_first'))
            if method.startswith('ts_'):
                original_null=worker.null
                summary['native_ready']=worker.ready
            summary.update(open_ms=(time.perf_counter()-t)*1000,client_or_worker_open_ms=(time.perf_counter()-worker_start)*1000,
                server_startup_ms=server_ready_seconds*1000 if method.startswith('postgres') else 0,
                open_ready=memory(worker if method.startswith('ts_') else None,True))
            save(OUT/'summary.json',summary)
            try:
                with (OUT/'measurements.jsonl').open('x') as measurements, (OUT/'validation.jsonl').open('x') as validations:
                    for position,q in enumerate(queries * cycles):
                        nw=worker if method.startswith('ts_') else None
                        # Anonymous scratch output is not a retained dataset. It is consumed once,
                        # hashed only after timing, then released by closing its sole descriptor.
                        with tempfile.TemporaryFile(dir=scratch) as spool:
                            event('query',method=method,position=position,qid=q['qid'],template=q['template'])
                            before=memory(nw); start=time.perf_counter()
                            output,stats=query_once(method,worker,q,spool)
                            elapsed=(time.perf_counter()-start)*1000; after=memory(nw)
                            row=dict(position=position,cycle=position//len(queries),query=q,elapsed_ms=elapsed,
                                cpu_ms=(after['cpu_usage_usec']-before['cpu_usage_usec'])/1000,
                                output=output,stats=stats,memory_before=before,memory_after=after)
                            measurements.write(json.dumps(row,ensure_ascii=False)+'\n');measurements.flush()
                            summary['requests']+=1; summary['measurements'].append(dict(qid=q['qid'],elapsed_ms=elapsed))
                            event('output_validation',method=method,qid=q['qid'])
                            validation_start=time.perf_counter(); spool.seek(0); h=hashlib.sha256(); size=rows=0
                            for block in iter(lambda:spool.read(1024*1024),b''):
                                h.update(block);size+=len(block);rows+=block.count(b'\n')
                            actual=dict(bytes=size,rows=rows,sha256=h.hexdigest())
                            passed=actual==oracle[q['qid']] and all(output[k]==actual[k] for k in ['bytes','rows'])
                            validations.write(json.dumps(dict(qid=q['qid'],cycle=position//len(queries),passed=passed,actual=actual,
                                expected=oracle[q['qid']],validation_seconds=time.perf_counter()-validation_start))+'\n');validations.flush()
                            assert passed,(q['qid'],actual,oracle[q['qid']])
                            summary['full_output_checks']+=1
                        save(OUT/'summary.json',summary)
                event('idle_observation',method=method)
                summary['after_queries']=memory(nw,True);time.sleep(2);summary['after_idle_2s']=memory(nw,True)
                summary['status']='passed'
            finally:
                event('closing',method=method)
                if original_null is not None: worker.null=original_null
                worker.close()
                if method.startswith('ts_'):
                    summary['worker_exit_code']=worker.process.returncode
                    assert worker.process.returncode==0
                summary['resources_after']=common.limits();save(OUT/'summary.json',summary)
        summary['after_close']=memory(full=True)
    summary['memory_observation']=read(OUT/'memory_summary.json')
    save(OUT/'summary.json',summary)
    assert summary['requests']==summary['full_output_checks']==len(queries)*cycles
    event('session_complete',method=method,requests=summary['requests'])

def verify(method):
    event('authority_verification',method=method)
    assert method.startswith('ts_')
    value=json.loads(native(['verify','--store',WORK/method/'store'],'verify'))
    save(OUT/'verification.json',dict(status='passed',result=value))

def main():
    p=argparse.ArgumentParser();p.add_argument('action',choices=['build','session','parts','verify']);p.add_argument('--method',required=True);p.add_argument('--budget',type=int,default=512);p.add_argument('--lookup',type=int,default=64);p.add_argument('--cycles',type=int,default=1);p.add_argument('--sensitivity',action='store_true');a=p.parse_args()
    save(OUT/'resources.json',common.limits())
    if a.action=='parts':old.make_parts(WORK/a.method);return
    try:
        if a.action=='session':session(a.method,a.budget,a.cycles,a.sensitivity,a.lookup)
        else:globals()[a.action](a.method)
    except BaseException as e:
        save(OUT/'failure.json',dict(error=repr(e),context=dict(common.CONTEXT),memory=memory(),resources=common.limits()))
        raise

if __name__=='__main__':main()
