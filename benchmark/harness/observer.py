"""External 10 ms RSS observer; includes PostgreSQL server and client."""
import json
import os
from pathlib import Path
import sys
import time
import psutil
import resident_common as common

OUT = Path('/report')
target = psutil.Process(int(sys.argv[1]))
peaks = {}; errors = []; count = 0

def sample():
    global count
    phase = json.loads((OUT / 'progress.json').read_text()).get('phase', 'unknown')
    rss = native = 0
    for p in [target, *target.children(recursive=True)]:
        try:
            value = p.memory_info().rss; rss += value
            if p.name() in ['trajstore', 'research_rewrite']: native += value
        except psutil.NoSuchProcess: pass
    memory = common.snapshot()
    row = peaks.setdefault(phase, dict(rss_sum_bytes=0, native_rss_bytes=0,
        cgroup_current_bytes=0, anon_shmem_bytes=0, disk_file_bytes=0, samples=0))
    for k, v in dict(rss_sum_bytes=rss, native_rss_bytes=native,
                    **{k:memory[k] for k in ['cgroup_current_bytes','anon_shmem_bytes','disk_file_bytes']}).items():
        row[k] = max(row[k], v)
    row['samples'] += 1; count += 1
    if count % 100 == 1:
        memory.update(phase=phase, rss_sum_bytes=rss, native_rss_bytes=native)
        trace.write(json.dumps(memory) + '\n')
        trace.flush()

with (OUT / 'memory_trace.jsonl').open('x') as trace:
    common.save(OUT / 'observer_ready.json', dict(pid=os.getpid(), target_pid=target.pid))
    while not (OUT / 'observer_stop').exists():
        try: sample()
        except (FileNotFoundError, psutil.NoSuchProcess): pass
        except Exception as e: errors.append(repr(e))
        time.sleep(.01)
    sample()
common.save(OUT / 'memory_summary.json', dict(phase_peaks=peaks, samples=count, errors=errors,
    final=common.snapshot(), rss_interval_ms=10, timeline_every_samples=100,
    shared_rss_may_be_counted_more_than_once=True, cgroup_includes_observer=True))
