"""Verify the frozen cohort, then derive analytical oracle facts in one untimed pass.

The compact reference facts below are used only for correctness, never as a
method's import input. Every baseline separately extracts its own charged tables.
"""
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import sys
import time
sys.path.insert(0, '/baseline/scripts')
from trajectory_core import loads, dumps, Sink
from trajectory_prepare import parquet_rows
from trajectory_analytics import facts, CONTRACT

OUT=Path('/report'); STAGE=Path('/source/prepared/seed_1701_n001000')
def save(name,v): (OUT/name).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')

def reference(records,q):
    sessions={}; statuses=[]
    for r,f,tools in records:
        if r['source'] != q['source']: continue
        if any(q.get(k) is not None and r[k]!=q[k] for k in ['rid','cid']): continue
        if q.get('valid_only') and not r['valid']: continue
        if q.get('min_seq') is not None and r['seq']<q['min_seq']: continue
        if q.get('max_seq') is not None and r['seq']>q['max_seq']: continue
        s=sessions.setdefault(r['rid'],dict(calls=0,turns=0,tools=Counter(),models=[],size=0))
        s['calls']+=1;s['turns']=max(s['turns'],f['user_messages']);s['tools'].update(tools);s['size']+=r['input_bytes']
        if f['model'] is not None: s['models'].append((r['seq'],r['cid'],f['model']))
        if f['status'] is not None: statuses.append(dict(rid=r['rid'],cid=r['cid'],seq=r['seq'],status=f['status']))
    t=q['template']
    if t=='T12': return [dict(rid=r,tool_count=s['tools'][q['tool_name']]) for r,s in sorted(sessions.items(),key=lambda p:(-p[1]['tools'][q['tool_name']],p[0])) if s['tools'][q['tool_name']]>=q['threshold']]
    if t in {'T13','T20'}: return [dict(rid=r) if t=='T20' else dict(rid=r,model_sequence=','.join(f'{m}@{seq}' for seq,cid,m in sorted(s['models']))) for r,s in sorted(sessions.items()) if len({m for _,_,m in s['models']})>1]
    if t in {'T14','T21'}: return [{"rid":r,"dialogue_turns" if t=='T21' else 'turn_count':s['turns']} for r,s in sorted(sessions.items(),key=(lambda p:p[0]) if t=='T21' else (lambda p:(-p[1]['turns'],p[0]))) if s['turns']>=q['min_turns']]
    if t in {'T15','T22'}: return sorted([r for r in statuses if r['status'] in q['status_list' if t=='T15' else 'status_codes']],key=lambda r:(r['rid'],r['seq'],r['cid']))
    if t=='T16': return [dict(rid=r) for r,s in sorted(sessions.items()) if any(m==q['model_name'] for _,_,m in s['models'])]
    if t=='T17': return [dict(rid=r) for r,s in sorted(sessions.items()) if {q['tool_a'],q['tool_b']}<=s['tools'].keys()]
    if t=='T18': return [dict(rid=r,unique_tools=len(s['tools'])) for r,s in sorted(sessions.items(),key=lambda p:(-len(p[1]['tools']),p[0])) if len(s['tools'])>=q['min_tools']]
    if t=='T19': return [dict(rid=r,total_calls=s['calls'],dialogue_turns=s['turns'],tool_calls=sum(s['tools'].values()),total_input_bytes=s['size']) for r,s in sorted(sessions.items(),key=lambda p:(-p[1]['calls'],p[0]))[:q['limit']]]
    raise ValueError(t)

def main():
    start=time.perf_counter();meta=json.loads((STAGE/'prepared.json').read_text())
    h=hashlib.sha256()
    with (STAGE/'calls.parquet').open('rb') as f:
        for b in iter(lambda:f.read(4*1024**2),b''):h.update(b)
    assert h.hexdigest()==meta['staging_sha256'] and meta['calls']==62089
    records=[];models=Counter();tools=Counter();statuses=Counter();sources=Counter()
    for i,row in enumerate(parquet_rows(STAGE/'calls.parquet',batch_size=8),1):
        f,t=facts(loads(row['input']),loads(row['output']),loads(row['metadata']))
        r={k:row[k] for k in ['source','rid','cid','seq','valid','input_bytes']}
        records.append((r,f,t));tools.update(t);sources[r['source']]+=1
        if f['model'] is not None: models[f['model']]+=1
        if f['status'] is not None: statuses[f['status']]+=1
        if i%1000==0: print(json.dumps(dict(phase='oracle_facts',calls=i)),flush=True)
    assert len(records)==meta['calls'] and len({r['rid'] for r,_,_ in records})==1000
    original=json.loads((STAGE/'workload.json').read_text());oracle=json.loads((STAGE/'oracle.json').read_text())
    queries=original['queries'];assert len(queries)==84
    analytic=[]
    for source in sorted(sources):
        a=sorted(tools)[0] if tools else '__absent_tool__'; b=sorted(tools)[-1] if tools else '__other_tool__'
        def add(t,**kw): analytic.append(dict(qid=f'a{len(analytic):03d}',template=t,mode='',source=source,group='analytical',**kw))
        for n in [0,1,5]:add('T12',tool_name=a,threshold=n)
        add('T12',tool_name='__absent_tool_7ff81__',threshold=1)
        add('T13');add('T20')
        for t in ['T14','T21']:
            for n in [1,10,50]:add(t,min_turns=n)
        add('T15',status_list=sorted(statuses));add('T15',status_list=['429','timeout'])
        add('T22',status_codes=sorted(statuses));add('T22',status_codes=['429','timeout'])
        add('T16',model_name=sorted(models)[0] if models else '__absent_model__')
        add('T16',model_name='__absent_model_7ff81__')
        add('T17',tool_a=a,tool_b=b);add('T17',tool_a=a,tool_b=a)
        for n in [0,1,5]:add('T18',min_tools=n)
        add('T19',limit=10);add('T19',limit=1000)
    for q in analytic:
        sink=Sink(verify=True)
        for r in reference(records,q): sink.write(dumps(r)+'\n')
        oracle['queries'][q['qid']]=sink.result()
    queries+=analytic
    save('workload.json',dict(queries=queries,analytics_contract=CONTRACT,legacy_requests=84,analytical_requests=len(analytic),parameter_policy='Fixed thresholds; sorted first/last observed tools, first observed model, all statuses, plus fixed absent values; no timing-driven selection.'))
    save('oracle.json',oracle)
    chosen=[];counts=Counter()
    for q in queries:
        key=(q['template'],q['mode']);counts[key]+=1
        if q['template'] in {'T03','T11'} or counts[key]<= (2 if q['template']=='T08' else 1):chosen.append(q['qid'])
    save('sensitivity_queries.json',dict(qids=chosen,selection='All 12 frozen global literal searches and T11; first request in every other template/mode, first two T08; selected by ID before timings.'))
    save('input_validation.json',dict(passed=True,prepared=meta,calls=len(records),trajectories=1000,sources=sources,models=models,tool_occurrences=tools,statuses=statuses,query_count=len(queries),analytical_query_count=len(analytic),sensitivity_requests_per_cycle=len(chosen),seconds=time.perf_counter()-start,oracle_policy='84 unchanged frozen source oracles plus source-extracted facts aggregated in Python, independent of SQL or Rust indexes.',metadata_sha256={n:hashlib.sha256((STAGE/n).read_bytes()).hexdigest() for n in ['prepared.json','workload.json','oracle.json']}))
    print(json.dumps(dict(phase='inputs_verified',queries=len(queries))),flush=True)

if __name__=='__main__':main()
