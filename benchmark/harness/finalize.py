"""Freeze all sources and protocol only after correctness and input validation."""
import shutil
from common import *

def main():
    assert read(OUT/'gate/gate.json')['passed']
    assert read(OUT/'inputs/input_validation.json')['passed']
    assert not (OUT/'controller_pid.json').exists()
    assert hashes(OUT/'frozen_engine')==read(OUT/'engine_sha256.json')
    for p in (OUT/'frozen_engine').rglob('*'):
        if p.is_file(): assert sha(p)==sha(ROOT/p.relative_to(OUT/'frozen_engine'))
    # Gate must have used these exact baseline sources.
    for p in (OUT/'frozen_baseline/scripts').rglob('*'):
        if p.is_file(): assert sha(p)==sha(ROOT/'scripts'/p.relative_to(OUT/'frozen_baseline/scripts'))
    for p in HERE.glob('*.py'):
        target=OUT/'frozen_harness'/p.name
        if p.name not in {'run.py','common.py','report.py','finalize.py'}:
            assert target.exists() and sha(target)==sha(p),f'Gate harness changed: {p}'
        shutil.copy2(p,target)
    spec=read(ROOT/'experiments/private_scale_v1/spec.json');all_methods=[m['id'] for m in spec['methods']]
    order=['ts_dag','ts_flat','postgres_shared',*[m for m in all_methods if m not in {'ts_dag','ts_flat','postgres_shared'}]]
    inputs=read(OUT/'inputs/input_validation.json')
    protocol=dict(study='repaired_current_1000_single_run_and_cache_sensitivity',dataset='private_agent_scale_v2',tier=1000,seed=1701,
        methods=order,method_definitions=spec['methods'],source_calls=inputs['calls'],
        candidate='Current root TrajStore 0.5.3 paged development version after engineering recovery; runtime payload and lookup cache settings are the only new engine changes.',
        resources=dict(cpus=8,memory_gib=16,swap=0,postgres_client_and_server='one shared cgroup'),
        build_repetitions=1,query_sessions=1,cycles_per_session=1,requests_per_method=inputs['query_count'],
        legacy_requests=84,analytical_requests=inputs['analytical_query_count'],
        native_plan='auto',postgres_shared_plan='content_first',
        query_order='Random(1701) shuffled frozen request order; identical across methods',
        warmups=0,automatic_retries=False,query_outputs='Full buffered temporary-file outputs; complete SHA/row/byte comparison after timing. No second query for validation.',
        query_time='Includes serialization, framed native transport where applicable, buffered scratch output. Excludes post-query SHA reading.',
        readiness='Source cohort reused. Every method pays its own conversion and all import/index/repack costs. Baselines derive analytical tables in the charged parts-conversion child. Native analytical preparation is timed and reported separately on every open.',
        native_cache='Payload/node cache 512 MiB default; redb lookup cache 64 MiB separate; lazy complete analytical indexes are not bounded by payload cache. Budget is not RSS.',
        engine_settings=dict(duckdb_buffer_memory_limit='12GiB',duckdb_build_threads=2,duckdb_query_threads=8,duckdb_preserve_insertion_order=False,postgres_shared_buffers='3GB',postgres_work_mem='64MB',paper_cache='64MiB'),
        engine_settings_reason='A buffer manager budget inside the total 16 GiB allows spilling; -1 previously disabled spilling. Threads chosen before measurements, no outcome-driven tuning.',
        sensitivity=dict(payload_cache_mib=[0,128,512,1024,2048],lookup_cache_mib=[8,64,512],lookup_sweep_fixed_payload_mib=512,no_text_cache_mib=[512,2048],layouts=['DAG','flat'],
            parameters=['runtime decoded payload/node cache budget','runtime lookup-page cache budget','persistent general trigram candidate index enabled/disabled'],
            store_reuse='Indexed budgets share the same stores with unchanged contents and format. Two separately built no-text stores measure the real disk/index tradeoff.',
            sessions_per_setting=1,cycles_per_session=2,requests_per_cycle=inputs['sensitivity_requests_per_cycle'],
            first_cycle='First selected workload after complete ready/analytical preparation, not claimed as OS-cold.',second_cycle='Same requests on the same live worker, no restart.',
            cache_is_not_disk='A reader cache does not change persistent bytes; no-text index is the disk-space intervention.',
            selection=read(OUT/'inputs/sensitivity_queries.json')),
        memory='External 10 ms RSS sampler; cgroup current/peak/anon+shmem/file; process PSS outside timing; startup, query, validation, idle phase peaks. Shared-page summed RSS is not unique physical memory.',
        limitations=['One trial per method: no confidence intervals or variance claims.','Filesystem cache is not forcibly dropped; launch/first/warm semantics are reported separately.','Query-container kernel peak includes startup/validation; phase sampled peaks are also reported.','Analytical facts use repaired recorded-analytics-v1, not all previously proposed application questions.'],
        failure_policy='Record method-specific resource or correctness failures, retain evidence, continue independent methods; never rank incorrect outputs.',
        historical_preservation=True,source_downloads=False,release_promotion=False,input_output_time_caps=None)
    save(OUT/'protocol.json',protocol);save(OUT/'protocol_sha256.json',dict(sha256=sha(OUT/'protocol.json')))
    save(OUT/'release_pointer_before.json',read(ROOT/'releases/CURRENT.json'))
    save(OUT/'root_engine_before.json',{str(p.relative_to(ROOT)):sha(p) for p in [ROOT/'Cargo.toml',ROOT/'Cargo.lock',*sorted((ROOT/'crates').rglob('*.rs'))]})
    for name,manifest in [('frozen_engine','engine_sha256.json'),('frozen_harness','harness_sha256.json'),('frozen_baseline','baseline_sha256.json'),('bin','binary_sha256.json'),('inputs','input_sha256.json')]:save(OUT/manifest,hashes(OUT/name))
    event('prepared',methods=len(order),calls=inputs['calls'],queries=inputs['query_count'],sensitivity_settings=18)

if __name__=='__main__':main()
