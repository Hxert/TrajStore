"""One persistent worker per action; no per-request warmup or query time limit."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import threading
import time

import psutil
from native_worker import Worker

KEYS = {'qid', 'template', 'mode', 'source', 'rid', 'cid', 'min_seq', 'max_seq', 'valid_only', 'needle', 'k', 'tool_name', 'threshold', 'min_turns', 'status_list', 'model_name', 'tool_a', 'tool_b', 'min_tools', 'limit', 'status_codes'}
REPORT = Path('/report')
CG = Path('/sys/fs/cgroup')
CLIENT = psutil.Process()
CONTEXT = {}


def read(path):
    return json.loads(Path(path).read_text())


def save(path, value):
    path = Path(path)
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    temp.replace(path)


def event(phase, **fields):
    row = dict(phase=phase, time_unix=time.time(), **fields)
    CONTEXT.clear()
    CONTEXT.update(row)
    save(REPORT / 'progress.json', row)
    print(json.dumps(row), flush=True)


def pairs(text):
    return {k: int(v) for k, v in (line.split() for line in text.splitlines())}


def snapshot(worker=None):
    native = worker.proc.memory_info().rss if worker is not None and worker.process.poll() is None else 0
    client = CLIENT.memory_info().rss
    stat = pairs((CG / 'memory.stat').read_text())
    cpu = pairs((CG / 'cpu.stat').read_text())
    io = dict(rbytes=0, wbytes=0, rios=0, wios=0)
    for line in (CG / 'io.stat').read_text().splitlines():
        for item in line.split()[1:]:
            k, v = item.split('=')
            if k in io:
                io[k] += int(v)
    return dict(time_unix=time.time(), native_rss_bytes=native, client_rss_bytes=client,
        process_tree_rss_bytes=native + client,
        cgroup_current_bytes=int((CG / 'memory.current').read_text()),
        cgroup_peak_bytes=int((CG / 'memory.peak').read_text()),
        anon_bytes=stat['anon'], shmem_bytes=stat.get('shmem',0), anon_shmem_bytes=stat['anon']+stat.get('shmem',0), file_bytes=stat['file'], disk_file_bytes=stat['file']-stat.get('shmem',0), kernel_bytes=stat.get('kernel'),
        page_faults=stat.get('pgfault'), major_page_faults=stat.get('pgmajfault'),
        cpu_usage_usec=cpu['usage_usec'], cpu_user_usec=cpu['user_usec'], cpu_system_usec=cpu['system_usec'],
        **{'io_' + k: v for k, v in io.items()})


def limits():
    data = {name: (CG / name).read_text().strip() for name in
            ['cpu.max', 'cpuset.cpus.effective', 'memory.max', 'memory.swap.max', 'memory.events']}
    quota, period = map(int, data['cpu.max'].split())
    assert quota == period * 8 and data['cpuset.cpus.effective'] == '0-7', data
    assert int(data['memory.max']) == 16 * 2**30 and data['memory.swap.max'] == '0', data
    return data


class ResidentWorker(Worker):
    def __init__(self, store, plan, retain, budget=512, prepare=True, lookup=64):
        command = ['trajstore', 'benchmark-worker', '--store', str(store), '--plan', plan]
        if retain:
            command.append('--retain-cache')
        command += ['--page-cache-mib', str(budget), '--lookup-cache-mib', str(lookup)]
        if prepare: command.append('--prepare-analytics')
        self.null = open(os.devnull, 'wb')
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, bufsize=0)
        self.proc = psutil.Process(self.process.pid)
        line = bytearray()
        while not line.endswith(b'\n'):
            byte = self.process.stdout.read(1)
            if not byte:
                error = self.process.stderr.read().decode(errors='replace')
                self.close()
                raise RuntimeError(error)
            line.extend(byte)
        self.ready = json.loads(line)
        assert self.ready['ready'] and self.ready['retain_cache'] == retain


