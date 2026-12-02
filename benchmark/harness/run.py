"""Serial, locked, single attempts; continue after a configuration failure."""
import datetime
import fcntl
import hashlib
import json
import os
import subprocess
import sys
import time
from common import ROOT,OUT,DOCKER,LIMITS,VOLUME,read,save,sha,hashes,docker,event

def action(kind,method,budget=512,sensitivity=False,lookup=64):
    key=f'{kind}_{method}' + (f'_cache{budget}_lookup{lookup}' if sensitivity and kind=='session' else '');folder=OUT/'actions'/key;folder.mkdir(parents=True,exist_ok=False)
    assert not docker('ps','-q').strip(),'another container is active'
    name='traj-recovery1000-'+hashlib.sha256(key.encode()).hexdigest()[:16]
    images=read(OUT/'images.json');native=method.startswith('ts_')
    cmd=[DOCKER,'run','--name',name,*LIMITS,'-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','TRAJ_THREADS=8','-e','OMP_NUM_THREADS=8','-e','OPENBLAS_NUM_THREADS=8',
        '-e','DUCKDB_MEMORY_LIMIT=12GiB','-e','DUCKDB_BUILD_THREADS=2','-e','DUCKDB_PRESERVE_INSERTION_ORDER=false',
        '-v',str(OUT/'frozen_harness')+':/workspace:ro','-v',str(OUT/'frozen_baseline')+':/baseline:ro',
        '-v',str(OUT/'inputs')+':/inputs:ro','-v','trajstore-private-scale-v1:/source:ro','-v',VOLUME+':/experiment',
        '-v',str(folder)+':/report','--entrypoint','python',images['native' if native else 'baseline'],
        '/workspace/runtime.py',kind,'--method',method,'--budget',str(budget),'--lookup',str(lookup)]
    if sensitivity and kind=='session':cmd += ['--sensitivity','--cycles','2']
    event(('sensitivity_measurement' if sensitivity else 'measurement') if kind in ['build','session'] else 'correctness',action=kind,method=method,container=name,folder=str(folder.relative_to(OUT)))
    started=time.time()
    with (folder/'action.log').open('x') as f:p=subprocess.run(cmd,stdout=f,stderr=subprocess.STDOUT)
    info=json.loads(docker('inspect',name))[0]
    passed=p.returncode==0 and not info['State']['OOMKilled']
    receipt=dict(action=kind,method=method,sensitivity=sensitivity,lookup_cache_mib=lookup if native else None,page_cache_mib=budget if native else None,passed=passed,exit_code=p.returncode,
        container_state=info['State'],image=info['Image'],command=cmd,
        host_config={k:info['HostConfig'][k] for k in ['NanoCpus','CpusetCpus','Memory','MemorySwap','NetworkMode','ShmSize']},
        started_unix=started,finished_unix=time.time())
    save(folder/'receipt.json',receipt)
    return passed

def main():
    with (OUT/'controller.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        assert read(OUT/'state.json')['phase']=='prepared'
        assert read(OUT/'gate/gate.json')['passed']
        assert read(OUT/'inputs/input_validation.json')['passed']
        assert not (OUT/'controller_pid.json').exists(),'already attempted; no automatic restart'
        assert sha(OUT/'protocol.json')==read(OUT/'protocol_sha256.json')['sha256']
        for directory,manifest in [('frozen_engine','engine_sha256.json'),('frozen_harness','harness_sha256.json'),('frozen_baseline','baseline_sha256.json')]:
            assert hashes(OUT/directory)==read(OUT/manifest)
        save(OUT/'controller_pid.json',dict(pid=os.getpid(),command=sys.argv))
        failures=[];results=[];save(OUT/'failures.json',failures)
        for method in read(OUT/'protocol.json')['methods']:
            build_ok=action('build',method)
            session_ok=action('session',method) if build_ok else False
            result=dict(method=method,build_passed=build_ok,session_passed=session_ok)
            results.append(result);save(OUT/'progress_summary.json',results)
            if not build_ok or not session_ok:
                failures.append(dict(method=method,stage='session' if build_ok else 'build'))
                save(OUT/'failures.json',failures)
        sweeps=[]
        for method in ['ts_dag','ts_flat']:
            if not next(r for r in results if r['method']==method)['session_passed']:
                sweeps.append(dict(method=method,status='skipped_main_failure'));continue
            for budget in read(OUT/'protocol.json')['sensitivity']['payload_cache_mib']:
                ok=action('session',method,budget,True)
                sweeps.append(dict(method=method,budget_mib=budget,passed=ok))
                save(OUT/'sensitivity_progress.json',sweeps)
                if not ok:failures.append(dict(method=method,stage='sensitivity',budget_mib=budget));save(OUT/'failures.json',failures)
        for method in ['ts_dag','ts_flat']:
            if not next(r for r in results if r['method']==method)['session_passed']:continue
            for lookup in [8,512]:
                ok=action('session',method,512,True,lookup)
                sweeps.append(dict(method=method,budget_mib=512,lookup_mib=lookup,passed=ok))
                save(OUT/'sensitivity_progress.json',sweeps)
                if not ok:failures.append(dict(method=method,stage='lookup_sensitivity',lookup_mib=lookup));save(OUT/'failures.json',failures)
        for method in ['ts_dag_no_text','ts_flat_no_text']:
            build_ok=action('build',method,sensitivity=True)
            if not build_ok:failures.append(dict(method=method,stage='sensitivity_build'))
            if build_ok:
                for budget in read(OUT/'protocol.json')['sensitivity']['no_text_cache_mib']:
                    ok=action('session',method,budget,True)
                    sweeps.append(dict(method=method,budget_mib=budget,passed=ok))
                    save(OUT/'sensitivity_progress.json',sweeps)
                    if not ok:failures.append(dict(method=method,stage='sensitivity',budget_mib=budget))
            results.append(dict(method=method,build_passed=build_ok,sensitivity_only=True))
            save(OUT/'failures.json',failures)
        for result in results:
            if result['method'].startswith('ts_') and result['build_passed']:
                result['authority_verified']=action('verify',result['method'])
                if not result['authority_verified']:failures.append(dict(method=result['method'],stage='verify'))
        save(OUT/'progress_summary.json',results);save(OUT/'failures.json',failures)
        for directory,manifest in [('frozen_engine','engine_sha256.json'),('frozen_harness','harness_sha256.json'),('frozen_baseline','baseline_sha256.json')]:
            assert hashes(OUT/directory)==read(OUT/manifest)
        assert all(sha(ROOT/p)==h for p,h in read(OUT/'root_engine_before.json').items())
        assert read(ROOT/'releases/CURRENT.json')==read(OUT/'release_pointer_before.json')
        event('measurements_finished',main_methods=13,sensitivity_sessions=len(sweeps),failures=len(failures),report_pending=True)
        subprocess.run([sys.executable,str(OUT/'frozen_harness/report.py'),'--root',str(OUT)],check=True)
        event('finished',main_methods=13,sensitivity_sessions=len(sweeps),failures=len(failures),report_pending=False)

if __name__=='__main__':
    try:main()
    except BaseException as e:event('controller_failed',error=repr(e));raise
