"""Host helpers for the explicitly single-run 1000-trajectory study."""
import datetime
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'results/private_recovery_1000_sensitivity_v1'
HERE = ROOT / 'experiments/recovery_scale_1000_v1'
DOCKER = '/Applications/Docker.app/Contents/Resources/bin/docker'
VOLUME = 'trajstore-recovery-1000-v1'
LIMITS = ['--network', 'none', '--cpus', '8', '--cpuset-cpus', '0-7',
          '--memory', '16g', '--memory-swap', '16g', '--shm-size', '12g']

def read(p):
    return json.loads(Path(p).read_text())

def save(p, value):
    p = Path(p); p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + '.tmp')
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    tmp.replace(p)

def sha(p):
    h = hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda: f.read(1024 * 1024), b''): h.update(b)
    return h.hexdigest()

def hashes(root):
    return {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob('*')) if p.is_file()}

def docker(*args):
    return subprocess.check_output([DOCKER, *map(str, args)], text=True)

def event(phase, **fields):
    row = dict(phase=phase, time_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(), **fields)
    save(OUT / 'state.json', row)
    with (OUT / 'controller.log').open('a') as f: f.write(json.dumps(row) + '\n')
    print(json.dumps(row), flush=True)
