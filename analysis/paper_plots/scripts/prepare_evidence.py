#!/usr/bin/env python3
"""Export only aggregate evidence and draw-ready data; never run an experiment."""
import argparse
from collections import Counter
import csv
from hashlib import sha256
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS = ROOT.parents[1] / 'results/private_recovery_1000_sensitivity_v1'
NAMES = {
    'ts_dag': ('DAG', 'TrajStore DAG'),
    'ts_flat': ('Flat', 'TrajStore flat'),
    'postgres_shared': ('PG-S', 'PostgreSQL shared'),
    'postgres': ('PG-P', 'PostgreSQL plain'),
    'duckdb': ('Duck', 'DuckDB'),
    'parquet': ('PQ', 'Parquet'),
    'file_zstd': ('Zstd', 'Per-call Zstd'),
    'agentfootprint_cas': ('CAS', 'AgentFootprint CAS'),
    'agentfootprint_cas_zstd': ('CAS-Z', 'CAS + compressed skeleton'),
    'rstore_bu_k1_c256': ('R1', 'RStore BU 1/256'),
    'rstore_bu_k4_c256': ('R4', 'RStore BU 4/256'),
    'rstore_sh_k4_c256': ('RS', 'RStore shingles 4/256'),
    'rstore_bu_k4_c1024': ('R1024', 'RStore BU 4/1024'),
}

def load(path):
    return json.loads(path.read_text())

def refresh(source):
    s=load(source/'summary.json')
    a=load(source/'completion_audit.json')
    assert s['complete'] and a['passed']
    w=load(source/'inputs/workload.json')['queries']
    main=[]
    for r in s['main']:
        fields=['method','store_gib','build_seconds','launch_ready_ms','native_open_ms',
                'analytics_prepare_ms','build_peak_anon_mib','query_peak_anon_mib',
                'query_peak_cgroup_mib','total_query_ms']
        main.append({k:r.get(k) for k in fields})
    queries=[]
    for q in w:
        if q['template']!='T03': continue
        queries.append({
            'qid':q['qid'], 'class':q['selectivity_class'],
            'measurements':[{k:r[k] for k in ['method','elapsed_ms','cpu_ms','output_rows','output_bytes']}
                            for r in s['queries'] if r['qid']==q['qid']]
        })
    components={}
    for method in ['ts_dag','ts_flat']:
        b=load(source/'actions'/('build_'+method)/'build.json')
        c=Counter()
        for key,value in b['files'].items():
            category=key.split('/')[0]
            if category not in ['segments','catalogs','indexes','text_indexes','lookup-v2.redb']:
                category='other'
            c[category]+=value['bytes']
        assert sum(c.values())==b['store_bytes']
        components[method]=dict(c)
    inputs=['summary.json','protocol.json','inputs/input_validation.json','inputs/workload.json',
            'completion_audit.json','engine_sha256.json','binary_sha256.json']
    evidence={
        'source':'private_recovery_1000_sensitivity_v1','engine':'0.5.3',
        'main':main,'tasks':s['task_metrics'],'text_queries':queries,
        'sensitivity':s['sensitivity'],'components':components,
        'coverage':{k:s['coverage'][k] for k in ['calls','trajectories','canonical_payload_bytes','source_parquet_bytes']},
        'correctness':{'main_successes':12,'main_attempts':13,'gate_checks':1140,
                       'timed_output_checks':2424,'native_full_checks':4},
        'source_sha256':{name:sha256((source/name).read_bytes()).hexdigest() for name in inputs},
    }
    (ROOT/'evidence').mkdir(exist_ok=True)
    (ROOT/'evidence/paper_data.json').write_text(json.dumps(evidence,indent=2)+'\n')
    return evidence

def csv_file(name,headers,rows):
    with (ROOT/'generated'/name).open('w',newline='') as f:
        writer=csv.writer(f);writer.writerow(headers);writer.writerows(rows)

def generate(s):
    out=ROOT/'generated';out.mkdir(exist_ok=True)
    tasks={(r['method'],r['template']):r for r in s['tasks']}
    main={r['method']:r for r in s['main']}
    successful=[r for r in s['main'] if r['store_gib'] is not None]
    rows=[]
    for i,r in enumerate(successful):
        m=r['method']
        rows.append([i,NAMES[m][0],r['store_gib'],r['build_seconds']/60,
                     r['launch_ready_ms']/1000,r['query_peak_anon_mib']/1024,
                     r['query_peak_cgroup_mib']/1024,
                     tasks[m,'T03']['total_ms']/1000,tasks[m,'T11']['total_ms']/1000,
                     r['total_query_ms']/1000])
    csv_file('main.csv',['x','label','storage','build','ready','anon','total','search','reuse','all'],rows)
    table=[]
    for r in s['main']:
        code=NAMES[r['method']][0]
        if r['store_gib'] is None:
            table.append(code+r' & \multicolumn{6}{c}{Build OOM (16 GiB); no query measurements} \\')
        else:
            table.append(' & '.join([code,f"{r['store_gib']:.2f}",f"{r['build_seconds']/60:.2f}",
                         f"{r['launch_ready_ms']:.2f}",f"{r['build_peak_anon_mib']/1024:.2f}",
                         f"{r['query_peak_anon_mib']/1024:.2f}",f"{r['total_query_ms']/1000:.2f}"])+r' \\')
    (out/'main_rows.tex').write_text('\n'.join(table)+'\n\\bottomrule\n')
    trows=[]
    for t in ['T01','T02','T03','T06','T08','T10','T11','T12','T13','T14','T15','T16','T17','T18','T19','T20','T21','T22']:
        trows.append(' & '.join([t,str(tasks['ts_dag',t]['requests'])]+[
            f"{tasks[m,t]['total_ms']:.2f}" for m in ['ts_dag','ts_flat','postgres_shared','parquet']])+r' \\')
    (out/'task_rows.tex').write_text('\n'.join(trows)+'\n\\bottomrule\n')
    qrows=[]
    counts=Counter()
    for i,q in enumerate(s['text_queries']):
        prefix={'low':'L','medium':'M','high':'H','absent':'A'}[q['class']]
        counts[prefix]+=1
        by={r['method']:r for r in q['measurements']}
        qrows.append([i,prefix+str(counts[prefix]),*[
            by[m]['elapsed_ms'] for m in ['ts_dag','ts_flat','postgres_shared','parquet']],
            by['ts_dag']['output_rows']])
    csv_file('literals.csv',['x','label','dag','flat','pg','pq','rows'],qrows)
    categories=['segments','catalogs','indexes','text_indexes','lookup-v2.redb','other']
    csv_file('components.csv',['x','label','values','catalogs','structural','text','lookup','other'],
        [[i,NAMES[m][0],*[s['components'][m][c]/2**30 for c in categories]] for i,m in enumerate(['ts_dag','ts_flat'])])
    sens={(r['method'],r['cache_mib'],r['lookup_mib'],r['text_index'],r['cycle']):r for r in s['sensitivity']}
    crows=[]
    for b in [128,512,1024,2048]:
        pair=[sens[m,b,64,True,1] for m in ['ts_dag','ts_flat']]
        crows.append([b,*[r['t03_ms']/1000 for r in pair],*[r['t11_ms']/1000 for r in pair],
                      *[r['idle_pss_mib']/1024 for r in pair],*[r['total_ms']/1000 for r in pair]])
    csv_file('cache.csv',['budget','dagsearch','flatsearch','dagreuse','flatreuse','dagpss','flatpss','dagall','flatall'],crows)
    arows=[]
    for i,(m,b) in enumerate([('ts_dag',512),('ts_dag',2048),('ts_flat',512),('ts_flat',2048)]):
        on=sens[m,b,64,True,1];off=sens[m+'_no_text',b,64,False,1]
        arows.append([i,('D' if m=='ts_dag' else 'F')+str(b),on['t03_ms']/1000,off['t03_ms']/1000,
                      on['store_gib'],off['store_gib']])
    csv_file('trigram.csv',['x','label','on','off','onspace','offspace'],arows)
    lookup_rows=[]
    for b in [8,64,512]:
        pair=[sens[m,512,b,True,1] for m in ['ts_dag','ts_flat']]
        lookup_rows.append(' & '.join([str(b),*[f"{r['idle_pss_mib']/1024:.2f}" for r in pair],
                                      *[f"{r['total_ms']/1000:.2f}" for r in pair]])+r' \\')
    (out/'lookup_rows.tex').write_text('\n'.join(lookup_rows)+'\n\\bottomrule\n')
    d=main['ts_dag'];p=main['postgres_shared']
    searchspeed=tasks['postgres_shared','T03']['total_ms']/tasks['ts_dag','T03']['total_ms']
    c512=sens['ts_dag',512,64,True,1];c1024=sens['ts_dag',1024,64,True,1]
    macros={
        'CallCount':f"{s['coverage']['calls']:,}",'SessionCount':f"{s['coverage']['trajectories']:,}",
        'LogicalGiB':f"{s['coverage']['canonical_payload_bytes']/2**30:.2f}",
        'SourceGiB':f"{s['coverage']['source_parquet_bytes']/2**30:.2f}",
        'DagGiB':f"{d['store_gib']:.2f}",'PGSharedGiB':f"{p['store_gib']:.2f}",
        'DagSearch':f"{tasks['ts_dag','T03']['total_ms']/1000:.2f}",
        'PGSearch':f"{tasks['postgres_shared','T03']['total_ms']/1000:.2f}",
        'SearchSpeedup':f"{searchspeed:.2f}",'SearchReduction':f"{(1-1/searchspeed)*100:.1f}",
        'MemoryReduction':f"{(1-d['query_peak_anon_mib']/p['query_peak_anon_mib'])*100:.1f}",
        'DiskOverheadPG':f"{(d['store_gib']/p['store_gib']-1)*100:.1f}",
        'CanonicalReduction':f"{s['coverage']['canonical_payload_bytes']/2**30/d['store_gib']:.2f}",
        'DagReuse':f"{tasks['ts_dag','T11']['total_ms']/1000:.2f}",
        'PGReuse':f"{tasks['postgres_shared','T11']['total_ms']/1000:.2f}",
        'CacheGain':f"{(1-c1024['t03_ms']/c512['t03_ms'])*100:.1f}",
        'TextHits':f"{sum(r[-1] for r in qrows):,}",
    }
    (out/'numbers.tex').write_text('% Automatically derived from evidence/paper_data.json.\n'+
        '\n'.join('\\newcommand{\\'+k+'}{'+v+'}' for k,v in macros.items())+'\n')
    receipt={'complete':True,'input_sha256':sha256((ROOT/'evidence/paper_data.json').read_bytes()).hexdigest(),
             'configurations':len(main),'successful_configurations':len(successful),
             'task_families':len(trows),'text_instances':len(qrows),'sensitivity_settings':len(sens)//2,
             'macros':macros,'generated_sha256':{p.name:sha256(p.read_bytes()).hexdigest() for p in sorted(out.iterdir()) if p.is_file()}}
    (ROOT/'evidence/generation_check.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print(json.dumps({k:receipt[k] for k in ['complete','configurations','successful_configurations','task_families','text_instances','sensitivity_settings']}))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--refresh',action='store_true')
    parser.add_argument('--results',type=Path,default=DEFAULT_RESULTS)
    args=parser.parse_args()
    data=refresh(args.results) if args.refresh else load(ROOT/'evidence/paper_data.json')
    generate(data)
