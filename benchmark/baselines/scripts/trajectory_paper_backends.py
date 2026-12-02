"""Paper-baseline adapters; neither adapter is the proposed TrajStore method."""
from collections import Counter, OrderedDict, defaultdict
import json
import os
from pathlib import Path
import sqlite3
import struct
import time

import zstandard as zstd

from trajectory_core import (META_COLS, MEMBER_COLS, assemble, dumps, loads, matches,
                             part_prefix, save)
from trajectory_backends import Store as ExistingStore, disk_size, fsync_files
from trajectory_prepare import parquet_rows
from analytical_tables import build_analytical_tables
from vendor.agentfootprint import cas_compactor as af
from rstore_layout import (version_records, subchunks, transform_versions,
                           partition, decode_subchunk)

CONFIGS = {
    'rstore_bu_k1_c256': ('bottom_up', 1, 256 * 1024),
    'rstore_bu_k4_c256': ('bottom_up', 4, 256 * 1024),
    'rstore_sh_k4_c256': ('shingles', 4, 256 * 1024),
    'rstore_bu_k4_c1024': ('bottom_up', 4, 1024 * 1024),
}
METHODS = ['agentfootprint_cas', 'agentfootprint_cas_zstd', *CONFIGS]
CACHE_BYTES = 64 * 1024 ** 2


class ByteCache:
    def __init__(self, limit=CACHE_BYTES):
        self.limit = limit
        self.items = OrderedDict()
        self.size = 0

    def get(self, key):
        item = self.items.get(key)
        if item is not None:
            self.items.move_to_end(key)
            return item[0]

    def put(self, key, value, size):
        if size > self.limit:
            return value
        if key in self.items:
            self.size -= self.items.pop(key)[1]
        while self.items and self.size + size > self.limit:
            self.size -= self.items.popitem(last=False)[1][1]
        self.items[key] = (value, size)
        self.size += size
        return value

    def clear(self):
        self.items.clear()
        self.size = 0


def reserved_marker(value):
    if isinstance(value, dict):
        return set(value) == {'$cas', 'len', 'preview'} or any(map(reserved_marker, value.values()))
    if isinstance(value, list):
        return any(map(reserved_marker, value))
    return False


def create_common(root, dest):
    con = sqlite3.connect(dest / 'index.sqlite')
    con.execute('PRAGMA journal_mode=DELETE')
    con.execute('PRAGMA synchronous=FULL')
    con.execute('CREATE TABLE calls (cid INTEGER PRIMARY KEY, source TEXT, rid TEXT, call_key TEXT, seq INTEGER, stamp TEXT, valid INTEGER, kind TEXT, input_bytes INTEGER, offset INTEGER, nbytes INTEGER, passthrough INTEGER, message_count INTEGER)')
    con.execute('CREATE TABLE parts (bid INTEGER PRIMARY KEY, digest TEXT, nbytes INTEGER)')
    con.execute('CREATE TABLE members (cid INTEGER, part_kind TEXT, field_name TEXT, pos INTEGER, bid INTEGER)')
    con.executemany('INSERT INTO parts VALUES (?,?,?)', (
        (r['bid'], r['digest'], r['nbytes']) for r in parquet_rows(root/'parts.parquet', ['bid','digest','nbytes'])))
    con.executemany('INSERT INTO members VALUES (?,?,?,?,?)', (
        tuple(r[k] for k in MEMBER_COLS) for r in parquet_rows(root/'members.parquet', batch_size=8192)))
    con.execute('CREATE INDEX calls_run ON calls(rid,seq)')
    con.execute('CREATE INDEX calls_source ON calls(source,seq)')
    con.execute('CREATE INDEX members_call ON members(cid,part_kind,field_name,pos)')
    con.execute('CREATE INDEX members_reverse ON members(bid,cid)')
    return con


def build(root, method):
    dest = root/'stores'/method
    if dest.exists():
        raise ValueError(f'Refusing to overwrite {dest}')
    dest.mkdir(parents=True)
    for path in sorted(root.glob('*.parquet')):
        with path.open('rb') as f:
            while f.read(4*1024**2):
                pass
    started = time.perf_counter()
    con = create_common(root, dest)
    phases = {'common_index_seconds': time.perf_counter()-started}
    t = time.perf_counter()
    if method.startswith('agentfootprint_cas'):
        extra = build_af(root, dest, con, compress_skeleton=(method == 'agentfootprint_cas_zstd'))
    else:
        extra = build_rstore(root, dest, con, *CONFIGS[method])
    phases['encoding_and_layout_seconds'] = time.perf_counter()-t
    t = time.perf_counter()
    build_analytical_tables(con, root, method)
    phases['analytical_tables_seconds'] = time.perf_counter()-t
    t = time.perf_counter()
    con.commit()
    con.execute('ANALYZE')
    con.commit()
    con.close()
    fsync_files(dest)
    for directory in sorted((p for p in dest.rglob('*') if p.is_dir()),reverse=True):
        fd = os.open(directory,os.O_RDONLY)
        os.fsync(fd)
        os.close(fd)
    phases['final_commit_analyze_fsync_seconds'] = time.perf_counter()-t
    elapsed = time.perf_counter()-started
    sizes = disk_size(dest)
    result = dict(method=method, load_from_canonical_stage_seconds=elapsed,
                  staging_cache='all_canonical_parquet_files_read_once_before_timed_load',
                  durability='fsync_and_SQLite_FULL_commit', phases=phases,
                  store_bytes=sum(f['bytes'] for f in sizes['files']),
                  allocated_bytes=sum(f['allocated_bytes'] for f in sizes['files']),
                  query_cache_budget_bytes=CACHE_BYTES, **extra, **sizes)
    save(dest/'import.json', result)
    print(dumps({k:result[k] for k in ['method','store_bytes','load_from_canonical_stage_seconds']}), flush=True)
    return result


def build_af(root, dest, con, compress_skeleton=False):
    cas = af.CAS(dest/'objects')
    passthroughs = 0
    float_roundtrip_changed_calls = 0
    skeleton_bytes = 0
    skeleton_logical_bytes = 0
    skeleton_codec = zstd.ZstdCompressor(level=3,write_checksum=True) if compress_skeleton else None
    with (dest/('skeleton.zst' if compress_skeleton else 'skeleton.jsonl')).open('wb') as f:
        for i, row in enumerate(parquet_rows(root/'calls.parquet', batch_size=16), 1):
            values = [loads(row[k]) for k in ['input','output','metadata']]
            # Audit, but never replace exact values with stdlib binary floats.
            if any(loads(dumps(json.loads(row[k]))) != values[j]
                   for j,k in enumerate(['input','output','metadata'])):
                float_roundtrip_changed_calls += 1
            passthrough = reserved_marker(values)
            passthroughs += int(passthrough)
            encoded = (dumps(values if passthrough else af.externalize_json(values, cas))+'\n').encode('utf-8')
            skeleton_logical_bytes += len(encoded)
            if skeleton_codec:
                encoded = skeleton_codec.compress(encoded)
            nmsg = len(values[0] if isinstance(values[0],list) else values[0]['messages'])
            con.execute('INSERT INTO calls VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                        [row[k] for k in META_COLS]+[f.tell(),len(encoded),int(passthrough),nmsg])
            f.write(encoded)
            skeleton_bytes += len(encoded)
            if i % 1000 == 0:
                print(f'agentfootprint_cas: encoded {i} calls', flush=True)
    return dict(label='AgentFootprint unmodified author CAS core with exact-JSON/query adapter',
                author_commit='fb32377518353898a3600ba871639854dc6a4389',
                cas_objects=len(cas.stored), cas_bytes=cas.size(), skeleton_bytes=skeleton_bytes,
                uncompressed_skeleton_bytes=skeleton_logical_bytes,
                skeleton_codec='added per-call zstd-3 control, not author default' if compress_skeleton else 'author default uncompressed JSON',
                reserved_marker_passthrough_calls=passthroughs,
                stdlib_float_roundtrip_changed_calls=float_roundtrip_changed_calls,
                CAS_scope='whole_corpus_not_separate_per_run',
                query_adapter='SQLite metadata/offset/common reuse index; scoped reconstruction search; tail projects skeleton before restoring')


def build_rstore(root, dest, con, algorithm, k, capacity):
    members = defaultdict(list)
    for cid,pk,name,pos,bid in con.execute('SELECT * FROM members ORDER BY cid,part_kind,field_name,pos'):
        members[cid].append((pk,name,pos,bid))
    calls = []
    codec = zstd.ZstdCompressor(level=3, write_checksum=True)
    with (dest/'auxiliary.zst').open('wb') as f:
        for row in parquet_rows(root/'calls.parquet', batch_size=16):
            a, b = row['output'].encode(), row['metadata'].encode()
            data = codec.compress(struct.pack('<Q',len(a))+a+b)
            nmsg = sum(pk == 'm' for pk,name,pos,bid in members[row['cid']])
            con.execute('INSERT INTO calls VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                        [row[c] for c in META_COLS]+[f.tell(),len(data),0,nmsg])
            f.write(data)
            calls.append({c:row[c] for c in META_COLS})
    t = time.perf_counter()
    keys, records, by_key, run_calls = version_records(calls, members)
    del members
    payloads = {r['bid']:r['payload'].encode('utf-8') for r in parquet_rows(root/'parts.parquet')}
    groups = subchunks(records, by_key, payloads, k)
    del payloads, by_key
    collapsed = transform_versions(groups, run_calls, k)
    bins = partition(groups, algorithm, capacity)
    layout_seconds = time.perf_counter()-t
    print(f'RStore {algorithm} k={k}: {len(records)} record versions, {len(groups)} subchunks, {len(bins)} chunks', flush=True)
    con.executescript('''
        CREATE TABLE keys (kid INTEGER PRIMARY KEY, rid TEXT, part_kind TEXT, field_name TEXT, pos INTEGER);
        CREATE TABLE records (rec INTEGER PRIMARY KEY, kid INTEGER, bid INTEGER, sid INTEGER);
        CREATE TABLE chunks (chunk INTEGER PRIMARY KEY, offset INTEGER, nbytes INTEGER, map_offset INTEGER, map_nbytes INTEGER);
        CREATE TABLE version_chunks (cid INTEGER, chunk INTEGER, PRIMARY KEY(cid,chunk)) WITHOUT ROWID;
        CREATE TABLE key_chunks (kid INTEGER, chunk INTEGER, PRIMARY KEY(kid,chunk)) WITHOUT ROWID;
    ''')
    con.executemany('INSERT INTO keys VALUES (?,?,?,?,?)', ((i,*key) for i,key in enumerate(keys)))
    con.executemany('INSERT INTO records VALUES (?,?,?,?)', ((r['rec'],r['kid'],r['bid'],r['sid']) for r in records))
    n_version_links, n_key_links, oversized = 0, 0, 0
    with (dest/'chunks.bin').open('wb') as f, (dest/'maps.zst').open('wb') as maps:
        for chunk_id, ids in enumerate(bins):
            chunk = b''.join(struct.pack('<QQ',sid,len(groups[sid]['data']))+groups[sid]['data'] for sid in ids)
            mapping = defaultdict(list)
            kids = set()
            for sid in ids:
                for recid in groups[sid]['recs']:
                    r = records[recid]
                    kids.add(r['kid'])
                    for cid in r['versions']:
                        mapping[cid].append(recid)
            encoded_map = codec.compress(dumps({str(cid):sorted(rs) for cid,rs in mapping.items()}).encode())
            con.execute('INSERT INTO chunks VALUES (?,?,?,?,?)', (chunk_id,f.tell(),len(chunk),maps.tell(),len(encoded_map)))
            con.executemany('INSERT INTO version_chunks VALUES (?,?)', ((cid,chunk_id) for cid in sorted(mapping)))
            con.executemany('INSERT INTO key_chunks VALUES (?,?)', ((kid,chunk_id) for kid in sorted(kids)))
            n_version_links += len(mapping)
            n_key_links += len(kids)
            oversized += int(len(chunk)>capacity*1.25)
            f.write(chunk)
            maps.write(encoded_map)
    con.execute('CREATE INDEX keys_range ON keys(rid,part_kind,pos)')
    return dict(label='RStore offline layout algorithm reproduction, local KVS, not author Cassandra system',
                algorithm=algorithm, k=k, chunk_target_bytes=capacity, version_edges='physical_source_order_only',
                unique_primary_keys=len(keys), unique_record_versions=len(records),
                subchunks=len(groups), chunks=len(bins), oversized_indivisible_chunks=oversized,
                layout_collapsed_versions=collapsed, version_chunk_links=n_version_links,
                key_chunk_links=n_key_links, layout_and_subchunk_seconds=layout_seconds,
                mean_version_span=n_version_links/len(calls),
                codec='zstd-3 per subchunk; reproduction implementation choice',
                query_adapter='metadata/common reuse index and scope-filtered chunk-scan content search',
                excluded='Cassandra, distributed RPC, online delta store, general branched graphs')


class CachedCAS:
    """Read-only wrapper; author restore_json still performs all restoration."""
    def __init__(self, root, cache, stats):
        self.root, self.cache, self.stats = root, cache, stats

    def get(self, h):
        if len(h) != 64 or any(c not in '0123456789abcdef' for c in h):
            raise ValueError('invalid CAS locator')
        cached = self.cache.get(('cas',h))
        if cached is not None:
            self.stats['cache_hits'] += 1
            return cached
        data = (self.root/h[:2]/f'{h}.zst').read_bytes()
        self.stats['payload_reads'] += 1
        self.stats['encoded_payload_bytes_read'] += len(data)
        raw = af.DCTX.decompress(data)
        self.stats['decoded_payload_bytes'] += len(raw)
        return self.cache.put(('cas',h),raw,len(raw))


class PaperStore(ExistingStore):
    def __init__(self, root, method):
        self.root, self.method = root, method
        self.dest = root/'stores'/method
        self.pg, self.shared, self.file = False, False, None
        self.con = sqlite3.connect(f'file:{self.dest}/index.sqlite?mode=ro', uri=True)
        self.cache, self.stats = ByteCache(), Counter()
        self.codec = zstd.ZstdDecompressor()
        self.af = method.startswith('agentfootprint_cas')
        self.compressed_skeleton = method == 'agentfootprint_cas_zstd'
        self.handles = {}
        if self.af:
            self.cas = CachedCAS(self.dest/'objects', self.cache, self.stats)
            self.handles['skeleton'] = (self.dest/('skeleton.zst' if self.compressed_skeleton else 'skeleton.jsonl')).open('rb')
        else:
            for name, file in [('chunks','chunks.bin'),('maps','maps.zst'),('aux','auxiliary.zst')]:
                self.handles[name] = (self.dest/file).open('rb')
            self.locators = {r[0]:r[1:] for r in self.con.execute('SELECT * FROM chunks')}
            self.version_chunks, self.key_chunks = defaultdict(set), defaultdict(set)
            for cid, chunk in self.con.execute('SELECT * FROM version_chunks'):
                self.version_chunks[cid].add(chunk)
            for kid, chunk in self.con.execute('SELECT * FROM key_chunks'):
                self.key_chunks[kid].add(chunk)
            self.record_meta = {r[0]:r[1:] for r in self.con.execute(
                'SELECT r.rec,r.kid,k.part_kind,k.field_name,k.pos,r.bid,r.sid FROM records r JOIN keys k ON k.kid=r.kid')}

    def read(self, name, offset, nbytes):
        f = self.handles[name]
        f.seek(offset)
        raw = f.read(nbytes)
        if len(raw) != nbytes:
            raise ValueError('truncated store')
        self.stats[name+'_reads'] += 1
        self.stats[name+'_encoded_bytes_read'] += nbytes
        return raw

    def skeleton(self, cid):
        off,nbytes,passthrough = self.con.execute('SELECT offset,nbytes,passthrough FROM calls WHERE cid=?',(cid,)).fetchone()
        raw = self.read('skeleton',off,nbytes)
        if self.compressed_skeleton:
            raw = self.codec.decompress(raw)
            self.stats['decoded_skeleton_bytes'] += len(raw)
        return loads(raw), bool(passthrough)

    def chunk(self, chunkid):
        cached = self.cache.get(('chunk',chunkid))
        if cached is not None:
            self.stats['cache_hits'] += 1
            return cached
        off,nbytes,_,_ = self.locators[chunkid]
        raw = self.read('chunks',off,nbytes)
        items, pos = {}, 0
        while pos < len(raw):
            sid,n = struct.unpack_from('<QQ',raw,pos)
            pos += 16
            assert pos+n <= len(raw)
            items[sid] = raw[pos:pos+n]
            pos += n
        assert pos == len(raw)
        return self.cache.put(('chunk',chunkid),items,len(raw))

    def chunkmap(self, chunkid):
        cached = self.cache.get(('map',chunkid))
        if cached is not None:
            self.stats['cache_hits'] += 1
            return cached
        _,_,off,nbytes = self.locators[chunkid]
        raw = self.codec.decompress(self.read('maps',off,nbytes))
        mapping = {int(k):v for k,v in json.loads(raw).items()}
        # Approximate Python container overhead counted conservatively in budget.
        return self.cache.put(('map',chunkid),mapping,len(raw)*8+256)

    def record(self, recid, chunkid):
        sid = self.record_meta[recid][-1]
        values = self.cache.get(('sub',sid))
        if values is None:
            raw = self.codec.decompress(self.chunk(chunkid)[sid])
            self.stats['subchunks_decoded'] += 1
            self.stats['decoded_payload_bytes'] += len(raw)
            values = decode_subchunk(raw)
            self.cache.put(('sub',sid),values,len(raw)*4+len(values)*256)
        else:
            self.stats['cache_hits'] += 1
        return values[recid]

    def input(self, cid, tail=None):
        if self.af:
            values,passthrough = self.skeleton(cid)
            value = values[0]
            if tail is not None:
                value = (value if isinstance(value,list) else value['messages'])[-tail:] if tail else []
            return dumps(value if passthrough else af.restore_json(value,self.cas))
        kind,rid,nmsg = self.con.execute('SELECT kind,rid,message_count FROM calls WHERE cid=?',(cid,)).fetchone()
        chunks = self.version_chunks[cid]
        selected = None
        if tail is not None:
            selected = {r[0] for r in self.con.execute("SELECT kid FROM keys WHERE rid=? AND part_kind='m' AND pos>=?",(rid,max(0,nmsg-tail)))}
            candidates = set()
            for kid in selected:
                candidates.update(self.key_chunks[kid])
            chunks = chunks & candidates
        parts = []
        for chunkid in sorted(chunks):
            for recid in self.chunkmap(chunkid).get(cid,[]):
                kid,pk,name,pos,bid,sid = self.record_meta[recid]
                if selected is None or kid in selected:
                    parts.append((pk,name,pos,self.record(recid,chunkid)))
        return assemble(kind,parts,tail=tail)

    def rows(self, q, metadata_only=False):
        where,params = self.where(q)
        for values in self.sql(f"SELECT {','.join('c.'+k for k in META_COLS)},offset,nbytes FROM calls c WHERE {where} ORDER BY c.cid",params):
            row = dict(zip(META_COLS,values[:9]))
            row['valid'] = bool(row['valid'])
            if not metadata_only:
                if self.af:
                    skeleton,passthrough = self.skeleton(row['cid'])
                    restored = skeleton if passthrough else af.restore_json(skeleton,self.cas)
                    row.update(zip(['input','output','metadata'], map(dumps,restored)))
                else:
                    raw = self.codec.decompress(self.read('aux',*values[9:]))
                    n = struct.unpack_from('<Q',raw)[0]
                    row.update(input=self.input(row['cid']),output=raw[8:8+n].decode(),metadata=raw[8+n:].decode())
            yield row

    def search(self, q):
        hits = []
        if self.af:
            for row in self.rows(q, metadata_only=True):
                values,passthrough = self.skeleton(row['cid'])
                inp = values[0] if passthrough else af.restore_json(values[0],self.cas)
                hits.extend((row['cid'],p,n) for p,n in matches(inp,q['needle']))
            return hits
        calls = {r['cid']:r for r in self.rows(q,metadata_only=True)}
        chunks = set()
        for cid in calls:
            chunks.update(self.version_chunks[cid])
        literal = dumps(q['needle'])[1:-1]
        for chunkid in sorted(chunks):
            occurrences = defaultdict(list)
            for cid, recids in self.chunkmap(chunkid).items():
                if cid in calls:
                    for recid in recids:
                        occurrences[recid].append(cid)
            for recid,cids in occurrences.items():
                payload = self.record(recid,chunkid)
                if literal not in payload:
                    continue
                local = list(matches(loads(payload),q['needle']))
                if local:
                    kid,pk,name,pos,bid,sid = self.record_meta[recid]
                    for cid in cids:
                        prefix = part_prefix(calls[cid]['kind'],pk,name,pos)
                        hits.extend((cid,prefix+p,n) for p,n in local)
        return hits

    def query(self, q, sink):
        self.cache.clear()
        self.stats.clear()
        super().query(q,sink)

    def end_query(self):
        self.cache.clear()

    def close(self):
        self.con.close()
        for f in self.handles.values():
            f.close()
        self.cache.clear()
