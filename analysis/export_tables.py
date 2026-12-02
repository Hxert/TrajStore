#!/usr/bin/env python3
"""Export payload-free recorded measurements; never run a benchmark."""
import argparse
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', type=Path, default=ROOT / 'evidence/metrics.json')
    p.add_argument('--out', type=Path, default=ROOT / 'analysis/tables')
    a = p.parse_args()
    data = json.loads(a.input.read_text())
    a.out.mkdir(parents=True, exist_ok=True)
    files = {}
    for name in ('main', 'queries', 'task_metrics', 'sensitivity', 'sensitivity_queries', 'query_catalog', 'failures'):
        rows = data[name]
        fields = list(dict.fromkeys(k for r in rows for k in r))
        if not fields:
            continue
        with (a.out / (name + '.csv')).open('w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        files[name] = len(rows)
    print(json.dumps(dict(output=str(a.out),rows=files,private_query_parameters_included=False), indent=2))


if __name__ == '__main__':
    main()
