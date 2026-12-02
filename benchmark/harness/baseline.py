"""Matched persistent baseline workers; PostgreSQL and client share one 16 GiB cgroup."""
import argparse, contextlib, hashlib, importlib.util, json, os, random, shutil, subprocess, sys, threading, time
from pathlib import Path
import psutil
sys.path.insert(0,'/baseline/scripts')
import trajectory_backends as generic
import trajectory_paper_backends as paper
from trajectory_core import Sink
from trajectory_paths import ScopedStore
from trajectory_prepare import Writer, PART_SCHEMA, MEMBER_SCHEMA, parquet_rows
from trajectory_core import input_parts,loads,dumps
import resident_common as common
from matched_workload import select
OUT=Path('/report'); WORK=Path('/experiment/baselines')
read,save=common.read,common.save

def memory(full=False):
 p=psutil.Process();children=p.children(recursive=True);rss=pss=0;pss_ok=True
 for x in [p,*children]:
  try:
   rss+=x.memory_info().rss
   if full:
    try:pss+=x.memory_full_info().pss
    except (psutil.AccessDenied,AttributeError):pss_ok=False
  except psutil.NoSuchProcess:pass
 d=common.snapshot();d.update(all_process_rss_sum_bytes=rss,all_process_pss_bytes=pss if pss_ok and full else None,server_and_client_in_same_cgroup=True)
 return d

class Observer:
 def __init__(self,name):
  self.name=name
 def __enter__(self):
  self.process=subprocess.Popen([sys.executable,'/workspace/observe_baseline.py',str(os.getpid()),self.name])
  while not (OUT/(self.name+'_sampler_ready.json')).exists():
   assert self.process.poll() is None,'sampler exited before ready';time.sleep(.01)
  return self
 def __exit__(self,*args):
  (OUT/(self.name+'_sampler_stop')).touch();assert self.process.wait()==0
  result=read(OUT/(self.name+'_memory_summary.json'));self.peak=result['peak'];self.samples=result['samples'];self.errors=result['errors']
  assert not self.errors,self.errors

@contextlib.contextmanager
def postgres(job):
 data=job/'pgdata';socket=job/'socket';socket.mkdir(exist_ok=True)
 uid=__import__('pwd').getpwnam('postgres').pw_uid;gid=__import__('pwd').getpwnam('postgres').pw_gid
 os.chown(socket,uid,gid)
 bindir=Path('/usr/lib/postgresql/18/bin')
 def aspg(*args,**kw):return subprocess.run(['runuser','-u','postgres','--',*map(str,args)],check=True,**kw)
 if not data.exists():
  data.mkdir();os.chown(data,uid,gid)
  with (OUT/'initdb.log').open('w') as f:aspg(bindir/'initdb','-D',data,'-U','trajstore','-A','trust','--encoding=UTF8','--data-checksums',stdout=f,stderr=subprocess.STDOUT)
 log=(OUT/'postgres.log').open('a')
 command=['runuser','-u','postgres','--',str(bindir/'postgres'),'-D',str(data),'-k',str(socket),'-c','listen_addresses=',
  '-c','shared_buffers=3GB','-c','work_mem=64MB','-c','maintenance_work_mem=512MB','-c','max_connections=24',
  '-c','max_parallel_workers=8','-c','max_parallel_workers_per_gather=8','-c','max_parallel_maintenance_workers=8',
  '-c','shared_preload_libraries=pg_stat_statements','-c','track_io_timing=on','-c','timezone=UTC']
 proc=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT)
 startup=time.perf_counter()
 os.environ.update(PGHOST=str(socket),PGUSER='trajstore',PGDATABASE='postgres')
 try:
  while True:
   if proc.poll() is not None:raise RuntimeError('PostgreSQL exited during startup')
   try:
    con=generic.psycopg.connect();con.close();break
   except generic.psycopg.OperationalError:time.sleep(.1)
  save(OUT/'server_ready.json',dict(startup_seconds=time.perf_counter()-startup,memory=memory(True),configuration=command,client_and_server_memory_limit_bytes=16*2**30))
  yield
 finally:
  aspg(bindir/'pg_ctl','-D',data,'stop','-m','fast',stdout=log,stderr=subprocess.STDOUT)
  proc.wait();log.close();assert proc.returncode==0

def make_parts(root):
 import sqlite3
 from trajectory_core import digest
 db=root/'construction_dictionary.sqlite';con=sqlite3.connect(db);con.execute('PRAGMA cache_size=-32768');con.execute('CREATE TABLE parts (digest TEXT PRIMARY KEY,bid INTEGER,payload BLOB) WITHOUT ROWID')
 import pyarrow as pa
 from trajectory_analytics import facts,FACT_COLS,TOOL_COLS
 aw=Writer(root/'analytics_calls.parquet',pa.schema([(c,pa.string() if c in {'model','status'} else pa.int64()) for c in FACT_COLS]))
 tw=Writer(root/'tool_usage.parquet',pa.schema([(c,pa.string() if c=='tool_name' else pa.int64()) for c in TOOL_COLS]))
 pw=Writer(root/'parts.parquet',PART_SCHEMA);mw=Writer(root/'members.parquet',MEMBER_SCHEMA);bid=0
 for i,row in enumerate(parquet_rows(root/'calls.parquet',batch_size=8),1):
  inp=loads(row['input']);fact,tools=facts(inp,loads(row['output']),loads(row['metadata']))
  aw.add(dict(cid=row['cid'],**fact))
  for name,n in sorted(tools.items()):tw.add(dict(cid=row['cid'],tool_name=name,occurrences=n))
  for kind,name,pos,value in input_parts(inp):
   payload=dumps(value);b=payload.encode();h=hashlib.sha256(b).hexdigest();old=con.execute('SELECT bid,payload FROM parts WHERE digest=?',[h]).fetchone()
   if old:assert old[1]==b;this=old[0]
   else:
    bid+=1;this=bid;con.execute('INSERT INTO parts VALUES (?,?,?)',[h,bid,b]);pw.add(dict(bid=bid,digest=h,nbytes=len(b),payload=payload),len(b))
   mw.add(dict(cid=row['cid'],part_kind=kind,field_name=name,pos=pos,bid=this))
  if i%1000==0:con.commit()
 con.commit();con.close();pw.close();mw.close();aw.close();tw.close()

class ResidentPaper(paper.PaperStore):
 # Same bounded cache and query algorithm, retained across requests like TrajStore.
 def query(self,q,sink):self.stats.clear();generic.Store.query(self,q,sink)
 def end_query(self):pass

def open_store(job,method,plan):
 cls=ResidentPaper if method in paper.METHODS else ScopedStore if method=='postgres_shared' and plan=='scope_first' else generic.Store
 s=cls(job,method)
 if s.pg:
  with s.con.cursor() as c:c.execute('SET cursor_tuple_fraction=1.0');c.execute('SET statement_timeout=0')
  s.con.commit()
 return s
def ask(s,q,hashing=False):
 sink=Sink(verify=hashing)
 try:s.query(q,sink);return sink.result(),dict(getattr(s,'stats',{}))
 finally:
  if sink.fd is not None:sink.result()

def main():
 p=argparse.ArgumentParser();p.add_argument('action',choices=['build','session']);p.add_argument('--method',required=True);p.add_argument('--tier',type=int,required=True);p.add_argument('--session',type=int,default=0);a=p.parse_args()
 job=WORK/f'n{a.tier}_{a.method}';stage=Path('/source/prepared')/f'seed_1701_n{a.tier:06d}';save(OUT/'resources.json',common.limits())
 if a.action=='build':job.mkdir(parents=True,exist_ok=False)
 context=postgres(job) if a.method=='postgres_shared' else contextlib.nullcontext()
 with context:
  if a.action=='build':
   with Observer('build') as obs:
    (job/'calls.parquet').symlink_to(stage/'calls.parquet');t=time.perf_counter();make_parts(job)
    if a.method=='postgres_shared':
     with generic.psycopg.connect() as con:
      con.execute('CREATE EXTENSION IF NOT EXISTS pg_trgm');con.execute('CREATE EXTENSION IF NOT EXISTS pg_stat_statements')
    builder=paper.build if a.method in paper.METHODS else generic.build
    result=builder(job,a.method)
    storage=read(job/'stores'/a.method/'import.json')
    if a.method=='postgres_shared':
     storage['whole_instance_bytes_including_wal_and_system_catalogs']=sum(p.stat().st_size for p in (job/'pgdata').rglob('*') if p.is_file())
    save(OUT/'build.json',dict(status='passed',method=a.method,tier=a.tier,ready_seconds=time.perf_counter()-t,storage=storage,memory=memory(True)))
   queries=read(stage/'workload.json')['queries'];oracle=read(stage/'oracle.json')['queries'];s=open_store(job,a.method,'content_first')
   try:
    with (OUT/'gate.jsonl').open('x') as log:
     for q in queries:
      output,stats=ask(s,q,True);assert output==oracle[q['qid']],(q['qid'],output,oracle[q['qid']]);log.write(json.dumps(dict(qid=q['qid'],passed=True,output=output))+'\n');log.flush()
   finally:s.close()
   save(OUT/'gate.json',dict(status='passed',full_output_checks=len(queries)))
   return
  queries=read(stage/'workload.json')['queries'];oracle=read(stage/'oracle.json')['queries']
  # One general workload: full nonempty/empty T03, T11, and deterministic other-family witnesses.
  selected=select(queries)
  s=None;before=memory();t=time.perf_counter();s=open_store(job,a.method,'content_first');openms=(time.perf_counter()-t)*1000
  summary=dict(status='running',method=a.method,tier=a.tier,session=a.session,open_ms=openms,before_open=before,open_ready=memory(),queries=selected,cycles=[])
  obs=Observer('session');obs.__enter__()
  try:
   with (OUT/'measurements.jsonl').open('x') as log:
    for cycle in range(5):
     order=selected.copy();random.Random(1701+1000*a.session+cycle).shuffle(order);start=memory()
     for q in order:
      b=memory();t=time.perf_counter();output,stats=ask(s,q);elapsed=(time.perf_counter()-t)*1000;after=memory();assert all(output[k]==oracle[q['qid']][k] for k in ['bytes','rows'])
      log.write(json.dumps(dict(cycle=cycle,query=q,elapsed_ms=elapsed,cpu_ms=(after['cpu_usage_usec']-b['cpu_usage_usec'])/1000,output=output,memory_before=b,memory_after=after,stats=stats))+'\n');log.flush()
     summary['cycles'].append(dict(cycle=cycle,before=start,after=memory()));save(OUT/'summary.json',summary)
   summary['after_measurement']=memory(True)
   time.sleep(5);summary['after_idle_5s']=memory(True)
   with (OUT/'validation.jsonl').open('x') as log:
    for q in selected:
     output,stats=ask(s,q,True);assert output==oracle[q['qid']],(q['qid'],output,oracle[q['qid']]);log.write(json.dumps(dict(qid=q['qid'],output=output,passed=True))+'\n')
   summary['status']='passed';summary['full_output_checks']=len(selected)
  finally:
   obs.__exit__();summary['sampled_memory_peak']=obs.peak;summary['memory_samples']=obs.samples;s.close();summary['after_close']=memory(True);summary['resources_after']=common.limits();save(OUT/'summary.json',summary)

if __name__=='__main__':main()
