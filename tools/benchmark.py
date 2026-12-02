#!/usr/bin/env python3
"""Portable launcher for the unchanged, measured Linux benchmark workers.

`plan` is read-only. `gate` runs synthetic correctness checks. `run` explicitly
repeats the private 1000-trajectory protocol using externally supplied inputs.
All output directories must be new. No downloads, automatic retries or cleanup.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / 'provenance/original/protocol.json'
LIMITS = ['--network', 'none', '--cpus', '8', '--cpuset-cpus', '0-7',
          '--memory', '16g', '--memory-swap', '16g', '--shm-size', '12g']


def read(p):
    return json.loads(Path(p).read_text())


def save(p, v):
    Path(p).write_text(json.dumps(v, indent=2) + '\n')


def digest(p):
    h = hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda: f.read(1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()


def actions(main_only=False):
    protocol = read(PROTOCOL)
    result = []
    for m in protocol['methods']:
        result.extend([dict(kind='build', method=m), dict(kind='session', method=m)])
    if not main_only:
        for m in ('ts_dag', 'ts_flat'):
            for b in protocol['sensitivity']['payload_cache_mib']:
                result.append(dict(kind='session', method=m, budget=b, lookup=64, sensitivity=True))
        for m in ('ts_dag', 'ts_flat'):
            for lookup in (8, 512):
                result.append(dict(kind='session', method=m, budget=512, lookup=lookup, sensitivity=True))
        for m in ('ts_dag_no_text', 'ts_flat_no_text'):
            result.append(dict(kind='build', method=m, sensitivity=True))
            for b in protocol['sensitivity']['no_text_cache_mib']:
                result.append(dict(kind='session', method=m, budget=b, lookup=64, sensitivity=True))
    for m in ('ts_dag', 'ts_flat') + (() if main_only else ('ts_dag_no_text', 'ts_flat_no_text')):
        result.append(dict(kind='verify', method=m))
    return result


def validate_inputs(prepared, inputs):
    contract = read(ROOT / 'configs/private-input-contract.json')
    for name, expected in contract['input_sha256'].items():
        if digest(inputs / name) != expected:
            raise ValueError('Frozen input does not match: ' + name)
    if digest(prepared / 'calls.parquet') != contract['prepared_calls_sha256']:
        raise ValueError('Prepared calls differ from the recorded cohort')
    meta = read(prepared / 'prepared.json')
    if meta['calls'] != 62089:
        raise ValueError('Expected the original 62,089 calls')
    queries = read(inputs / 'workload.json')['queries']
    if len(queries) != 109 or len({q['qid'] for q in queries}) != 109:
        raise ValueError('Expected all 109 frozen queries')


class Runner:
    def __init__(self, out, image, docker, prepared=None, inputs=None):
        self.out, self.image, self.docker = out, image, docker
        self.prepared, self.inputs = prepared, inputs
        self.token = uuid.uuid4().hex[:12]
        self.volume = 'trajstore-artifact-' + self.token
        # The original protocol executes methods serially without other containers.
        if self.command('ps', '-q').strip():
            raise RuntimeError('Other containers are active; use an idle Docker host')
        info = json.loads(self.command('image', 'inspect', image))[0]
        self.image_id = info['Id']
        out.mkdir(parents=True, exist_ok=False)
        save(out / 'environment.json', dict(image_id=self.image_id, image_requested=image,
             original_measured_image=read(ROOT / 'provenance/original/images.json')['native'],
             docker_version=self.command('version', '--format', '{{.Server.Version}}').strip(),
             architecture=info['Architecture'], volume=self.volume, limits=LIMITS,
             note='Image identities may differ after a source rebuild; do not call it the original image.'))

    def command(self, *args):
        return subprocess.check_output([self.docker, *map(str, args)], text=True)

    def action(self, item):
        kind, method = item['kind'], item.get('method', 'all')
        sensitivity = item.get('sensitivity', False)
        key = kind + '_' + method
        if sensitivity and kind == 'session':
            key += f"_cache{item['budget']}_lookup{item['lookup']}"
        folder = self.out / 'actions' / key
        folder.mkdir(parents=True, exist_ok=False)
        name = 'traj-artifact-' + self.token + '-' + hashlib.sha256(key.encode()).hexdigest()[:10]
        cmd = [self.docker, 'run', '--pull', 'never', '--name', name, *LIMITS,
               '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'TRAJ_THREADS=8',
               '-e', 'OMP_NUM_THREADS=8', '-e', 'OPENBLAS_NUM_THREADS=8',
               '-e', 'DUCKDB_MEMORY_LIMIT=12GiB', '-e', 'DUCKDB_BUILD_THREADS=2',
               '-e', 'DUCKDB_PRESERVE_INSERTION_ORDER=false',
               '-e', 'PYTHONPATH=/workspace:/baseline/scripts',
               '-v', str(ROOT / 'benchmark/harness') + ':/workspace:ro',
               '-v', str(ROOT / 'benchmark/baselines') + ':/baseline:ro',
               '-v', self.volume + ':/experiment', '-v', str(folder) + ':/report']
        if self.prepared is not None:
            cmd += ['-v', str(self.prepared) + ':/source/prepared/seed_1701_n001000:ro',
                    '-v', str(self.inputs) + ':/inputs:ro']
        cmd += ['--entrypoint', 'python', self.image_id]
        if kind == 'gate':
            cmd += ['/workspace/gate.py']
        else:
            cmd += ['/workspace/runtime.py', kind, '--method', method,
                    '--budget', str(item.get('budget', 512)), '--lookup', str(item.get('lookup', 64))]
            if sensitivity and kind == 'session':
                cmd += ['--sensitivity', '--cycles', '2']
        save(self.out / 'state.json', dict(phase='correctness_gate' if kind == 'gate' else 'measuring', action=key))
        print(key, flush=True)
        start = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with (folder / 'action.log').open('x') as log:
            process = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT)
        inspected = json.loads(self.command('inspect', name))[0]
        passed = process.returncode == 0 and not inspected['State']['OOMKilled']
        if kind == 'gate':
            passed = passed and (folder / 'gate.json').exists() and read(folder / 'gate.json')['passed']
        save(folder / 'receipt.json', dict(action=kind, method=method, passed=passed,
             exit_code=process.returncode, container_state=inspected['State'], command=cmd,
             host_config={k:inspected['HostConfig'][k] for k in
                 ('NanoCpus', 'CpusetCpus', 'Memory', 'MemorySwap', 'NetworkMode', 'ShmSize')},
             started_utc=start, finished_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()))
        return passed


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('command', choices=['plan', 'gate', 'run'])
    p.add_argument('--image', default='trajstore-artifact:0.5.3')
    p.add_argument('--docker', default=os.environ.get('DOCKER', shutil.which('docker') or 'docker'))
    p.add_argument('--out', type=Path)
    p.add_argument('--prepared', type=Path)
    p.add_argument('--inputs', type=Path)
    p.add_argument('--main-only', action='store_true')
    a = p.parse_args()
    plan = actions(a.main_only)
    if a.command == 'plan':
        print(json.dumps(dict(engine='0.5.3', resources=dict(cpus=8, memory_gib=16, swap=0),
                             premeasurement_gate=True, actions=plan), indent=2))
        return
    if a.out is None:
        p.error('--out must name a new output directory')
    if a.command == 'run':
        if a.prepared is None or a.inputs is None:
            p.error('--prepared and --inputs are required for private-data reproduction')
        a.prepared, a.inputs = a.prepared.resolve(), a.inputs.resolve()
        validate_inputs(a.prepared, a.inputs)
    runner = Runner(a.out.resolve(), a.image, a.docker, a.prepared, a.inputs)
    # A failed gate prevents any timing, matching the recorded protocol.
    if not runner.action(dict(kind='gate')):
        save(runner.out / 'state.json', dict(phase='failed_correctness_gate'))
        raise SystemExit('Correctness gate failed; inspect actions/gate_all/action.log')
    if a.command == 'gate':
        save(runner.out / 'state.json', dict(phase='synthetic_gate_passed', performance_measurement=False))
        return
    save(runner.out / 'protocol.json', read(PROTOCOL))
    save(runner.out / 'execution-plan.json', dict(main_only=a.main_only, actions=plan))
    builds, sessions, records = {}, {}, []
    for item in plan:
        method, kind = item['method'], item['kind']
        eligible = kind == 'build' or builds.get(method, False)
        if item.get('sensitivity') and not method.endswith('_no_text'):
            eligible = eligible and sessions.get(method, False)
        if not eligible:
            records.append(dict(**item, passed=False, skipped='prerequisite failed'))
        else:
            ok = runner.action(item)
            records.append(dict(**item, passed=ok))
            if kind == 'build':
                builds[method] = ok
            elif kind == 'session' and not item.get('sensitivity'):
                sessions[method] = ok
        save(runner.out / 'progress.json', records)
        save(runner.out / 'failures.json', [r for r in records if not r['passed']])
    save(runner.out / 'state.json', dict(phase='finished', attempted=len(records),
         failed_or_skipped=sum(not r['passed'] for r in records),
         note='Method failures are retained; a finished schedule does not imply every method passed.'))
    print('Finished. Results, exited containers and the isolated volume are retained.')


if __name__ == '__main__':
    main()
