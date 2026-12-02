"""Full-output native worker transport; no request, result, open-time or query quota."""
import hashlib
import json
import os
import struct
import subprocess
import time
import psutil


class Worker:
    def __init__(self, store, plan):
        self.process = subprocess.Popen(['trajstore', 'benchmark-worker', '--store', str(store), '--plan', plan],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
        self.proc = psutil.Process(self.process.pid)
        self.null = open(os.devnull, 'wb')
        line = bytearray()
        while not line.endswith(b'\n'):
            byte = self.process.stdout.read(1)
            if not byte:
                error = self.process.stderr.read().decode(errors='replace')
                self.close()
                raise RuntimeError(error)
            line.extend(byte)
        assert json.loads(line)['ready']

    def exact(self, n):
        data = bytearray()
        while len(data) < n:
            block = self.process.stdout.read(n - len(data))
            if not block: raise RuntimeError('native worker closed output')
            data.extend(block)
        return data

    def query(self, q, hashing):
        data = json.dumps(q, separators=(',', ':')).encode() + b'\n'
        view = memoryview(data)
        while view:
            n = self.process.stdin.write(view)
            if not n: raise RuntimeError('native worker closed input')
            view = view[n:]
        h, size, rows = hashlib.sha256() if hashing else None, 0, 0
        while True:
            n = struct.unpack('<I', self.exact(4))[0]
            if n == 0: break
            # This checks one protocol frame, never the number of frames or total output.
            if n > 65536: raise RuntimeError('invalid output frame')
            block = self.exact(n); size += n; rows += block.count(b'\n')
            if h is not None: h.update(block)
            else: self.null.write(block)
        self.null.flush()
        n = struct.unpack('<I', self.exact(4))[0]
        status = json.loads(self.exact(n))
        if not status['ok']: raise RuntimeError(status)
        assert status['stats']['bytes'] == size
        assert status['stats']['rows'] == rows
        return dict(bytes=size, rows=rows, **({'sha256': h.hexdigest()} if h else {})), status['stats']

    def cpu(self):
        t = self.proc.cpu_times()
        return time.process_time() + t.user + t.system

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait()
        self.null.close()
        self.process.stdout.close(); self.process.stderr.close()
