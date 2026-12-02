"""Convert prepared calls in a disposable process before native Store work.

The child owns all Arrow buffers and allocator arenas. Waiting for its exit
releases that process memory even when Arrow retains freed allocations. The
parent and child stay in the same resource group, and conversion time includes
process startup, complete output, fsync, and exit.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def make_native_jsonl(root):
    root = Path(root).resolve()
    started = time.perf_counter()
    process = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()),
         '--input', str(root / 'calls.parquet'), '--output', str(root / 'calls.jsonl')],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False)
    if process.returncode:
        raise RuntimeError(f'JSONL conversion exited {process.returncode}: {process.stderr.strip()}')
    result = json.loads(process.stdout)
    result['worker_seconds'] = result['seconds']
    result['seconds'] = time.perf_counter() - started
    result.update(isolation='subprocess_exit', worker_exit_code=process.returncode,
                  parquet_pre_buffer=False, batch_records=8)
    return result


def convert(source, destination):
    # Heavy libraries and their allocations belong only to this disposable child.
    import pyarrow.parquet as pq
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
    from trajectory_core import dumps

    started = time.perf_counter()
    count = total = 0
    # Preserve the frozen JSONL bytes and exclusive-create behavior. A failure
    # retains partial output for diagnosis and prevents the parent from importing.
    with Path(destination).open('xb') as out:
        with pq.ParquetFile(source, pre_buffer=False) as reader:
            for batch in reader.iter_batches(batch_size=8):
                for row in batch.to_pylist():
                    header = dict(source=row['source'], trajectory_key=row['rid'], call_key=row['call_key'],
                                  source_sequence=row['seq'], timestamp=row['stamp'], valid=row['valid'], external_cid=row['cid'])
                    text = dumps(header)[:-1] + ''.join(',' + dumps(k) + ':' + row[k]
                                                       for k in ('input', 'output', 'metadata')) + '}\n'
                    encoded = text.encode()
                    out.write(encoded)
                    count += 1
                    total += len(encoded)
        out.flush()
        os.fsync(out.fileno())
    return dict(seconds=time.perf_counter() - started, jsonl_bytes=total, calls=count,
                worker_pid=os.getpid())


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    print(json.dumps(convert(args.input, args.output)), flush=True)
