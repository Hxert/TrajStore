#!/usr/bin/env python3
"""Dependency-free engine smoke check on public, synthetic records."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary', type=Path, default=ROOT / 'target/release/trajstore')
    p.add_argument('--output', type=Path)
    a = p.parse_args()
    binary = a.binary.resolve()
    source = ROOT / 'examples/analytics.jsonl'
    records = [json.loads(line) for line in source.read_text().splitlines()]
    checks = []

    def run(*args):
        return subprocess.check_output([str(binary), *map(str, args)])

    with tempfile.TemporaryDirectory(prefix='trajstore-artifact-smoke-') as tmp:
        for layout in ('ts_dag', 'ts_flat'):
            for indexed in (True, False):
                store = Path(tmp) / (layout + ('_indexed' if indexed else '_scan'))
                run('create', '--store', store, '--mechanism', layout,
                    *([] if indexed else ['--no-text-index']))
                run('import', '--store', store, '--input', source,
                    '--batch-records', '3', '--repack-index')
                verification = json.loads(run('verify', '--store', store))
                assert verification['calls_verified'] == len(records)
                exported = [json.loads(line) for line in run('export', '--store', store).splitlines()]
                key = lambda r: (r['source'], r['trajectory_key'], r['call_key'])
                assert sorted(exported, key=key) == sorted(records, key=key)
                for plan in ('scope_first', 'content_first', 'auto'):
                    found = json.loads(run('search', '--store', store, '--literal', 'error', '--plan', plan))
                    # Every synthetic user message contains exactly one occurrence.
                    assert len(found['hits']) == 17, found
                    empty = json.loads(run('search', '--store', store, '--literal', 'absent_7ff81', '--plan', plan))
                    assert empty['hits'] == []
                    checks.append(dict(layout=layout, text_index=indexed, plan=plan, hits=17, passed=True))
    result = dict(passed=True, purpose='synthetic_correctness_only', records=len(records),
                  configurations=4, search_plan_checks=len(checks), checks=checks,
                  binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
    if a.output:
        a.output.parent.mkdir(parents=True, exist_ok=True)
        with a.output.open('x') as f:
            json.dump(result, f, indent=2)
            f.write('\n')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
