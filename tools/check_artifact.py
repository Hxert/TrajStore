#!/usr/bin/env python3
"""Read-only integrity, import-closure and full-measurement checks."""
import ast
from collections import Counter, defaultdict
import hashlib
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(p):
    return json.loads(p.read_text())


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def check_metrics(d):
    success = {r['method'] for r in d['main'] if r['passed']}
    assert len(d['main']) == 13 and len(success) == 12
    assert {r['method'] for r in d['main'] if not r['passed']} == {'duckdb'}
    assert len(d['query_catalog']) == 109
    expected = {r['qid'] for r in d['query_catalog']}
    assert len(expected) == 109
    assert len(d['queries']) == 1308 and len(d['sensitivity_queries']) == 1116
    for method in success:
        rows = [r for r in d['queries'] if r['method'] == method]
        assert len(rows) == 109 and {r['qid'] for r in rows} == expected
        total = next(r['total_query_ms'] for r in d['main'] if r['method'] == method)
        assert math.isclose(sum(r['elapsed_ms'] for r in rows), total, abs_tol=.001)
        tasks = [r for r in d['task_metrics'] if r['method'] == method]
        assert len(tasks) == 18 and sum(r['requests'] for r in tasks) == 109
        for t in tasks:
            subset = [r for r in rows if r['template'] == t['template']]
            assert len(subset) == t['requests']
            assert math.isclose(sum(r['elapsed_ms'] for r in subset), t['total_ms'], abs_tol=.001)
    for qid in expected:
        rows = [r for r in d['queries'] if r['qid'] == qid]
        assert len({(r['output_rows'],r['output_bytes']) for r in rows}) == 1
    key = lambda r: (r['method'], r['cache_mib'], r['lookup_mib'], r['text_index'], r['cycle'])
    groups = defaultdict(list)
    for r in d['sensitivity_queries']:
        groups[key(r)].append(r)
    assert len(groups) == 36 and len(d['sensitivity']) == 36
    for r in d['sensitivity']:
        rows = groups[key(r)]
        assert len(rows) == r['requests'] == 31
        assert math.isclose(sum(x['elapsed_ms'] for x in rows), r['total_ms'], abs_tol=.001)
        assert math.isclose(sum(x['elapsed_ms'] for x in rows if x['template']=='T03'), r['t03_ms'], abs_tol=.001)
        assert math.isclose(sum(x['elapsed_ms'] for x in rows if x['template']=='T11'), r['t11_ms'], abs_tol=.001)
    assert len({tuple(sorted(r['qid'] for r in rows)) for rows in groups.values()}) == 1
    assert all('parameters' not in r for r in d['queries'])
    assert d['coverage']['calls'] == 62089 and d['coverage']['trajectories'] == 1000


def main():
    copied = read(ROOT / 'provenance/source-map.json')['files']
    for r in copied:
        assert sha(ROOT / r['path']) == r.get('artifact_sha256', r['sha256']), r['path']
    engine = read(ROOT / 'provenance/original/engine_sha256.json')
    checked = 0
    for name, expected in engine.items():
        if name == 'crates/README.md':
            continue  # The only intentionally rewritten frozen-engine file is documentation.
        assert sha(ROOT / name) == expected, name
        checked += 1
    baseline = ROOT / 'benchmark/baselines/scripts'
    modules = {p.stem for p in baseline.glob('*.py')}
    original_modules = {Path(k).stem for k in read(ROOT/'provenance/original/baseline_sha256.json') if k.startswith('scripts/') and k.endswith('.py')}
    for p in [*baseline.glob('*.py'), *(ROOT/'benchmark/harness').glob('*.py')]:
        for node in ast.walk(ast.parse(p.read_text())):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module] if isinstance(node, ast.ImportFrom) and node.module else []
            for name in names:
                if name in original_modules:
                    assert name in modules, (p.name, name)
    data = read(ROOT / 'evidence/metrics.json')
    check_metrics(data)
    manifest = ROOT / 'MANIFEST.json'
    assert manifest.exists(), 'Delivery manifest has not been generated.'
    for path, expected in read(manifest)['files'].items():
        assert sha(ROOT / path) == expected, path
    result = dict(passed=True, byte_identical_engine_code_and_manifest_files=checked,
                  mapped_source_files=len(copied), main_configurations=13,
                  main_queries_per_success=109, task_families=18,
                  sensitivity_settings=18, verified_timed_measurement_rows=2424,
                  manifest_files=len(read(manifest)['files']))
    print(json.dumps(result, indent=2))
    return result


if __name__ == '__main__':
    main()
