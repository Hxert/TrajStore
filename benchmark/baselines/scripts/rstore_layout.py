"""Independent RStore offline layout reproduction for physical version chains.

Source: https://arxiv.org/html/1802.07693v2 sections 2.4, 3.1, 3.2, 3.4.
No author code and no Cassandra implementation is claimed. Version edges are
physical source-order choices, never assertions about agent execution lineage.
"""
from collections import defaultdict
import random
import struct

import zstandard as zstd


def version_records(calls, members):
    """Immutable (key, origin) records; deletion/reintroduction creates a record.

    A content hash identifies a VALUE, not a primary key or a record version.
    Consequently equal bodies at different message positions remain distinct.
    """
    keys, key_ids, records, by_key = [], {}, [], defaultdict(list)
    run_calls = defaultdict(list)
    for call in calls:
        run_calls[call['rid']].append(call)
    for rid in sorted(run_calls):
        previous = {}
        for depth, call in enumerate(sorted(run_calls[rid], key=lambda c: (c['seq'], c['cid']))):
            now = {}
            for pk, name, pos, bid in members.get(call['cid'], []):
                key = (rid, pk, name, pos)
                if key not in key_ids:
                    key_ids[key] = len(keys)
                    keys.append(key)
                kid = key_ids[key]
                old = previous.get(kid)
                if old is not None and records[old]['bid'] == bid:
                    rec = records[old]
                else:
                    rec = dict(rec=len(records), kid=kid, bid=bid, rid=rid,
                               start=depth, end=depth, versions=[])
                    records.append(rec)
                    by_key[kid].append(rec['rec'])
                rec['end'] = depth
                rec['versions'].append(call['cid'])
                now[kid] = rec['rec']
            previous = now
    return keys, records, by_key, run_calls


def subchunks(records, by_key, payloads, k):
    """Algorithm 5 specialization: group connected same-key updates bottom-up."""
    assert k >= 1
    codec = zstd.ZstdCompressor(level=3, write_checksum=True)
    groups = []
    def emit(ids):
        ids = list(reversed(ids))  # parent-to-child body order within a sub-chunk
        rows = [records[i] for i in ids]
        raw = b''.join(struct.pack('<QQ', r['rec'], len(payloads[r['bid']])) +
                       payloads[r['bid']] for r in rows)
        data = codec.compress(raw)
        sid = len(groups)
        for r in rows:
            r['sid'] = sid
        groups.append(dict(sid=sid, recs=ids, data=data, size=16+len(data),
                           rid=rows[0]['rid'], start=rows[0]['start'], end=rows[-1]['end'],
                           versions=sorted({v for r in rows for v in r['versions']}),
                           raw_bytes=len(raw)))
    for kid in sorted(by_key):
        pending = []
        for recid in reversed(by_key[kid]):
            r = records[recid]
            if pending and (len(pending) == k or r['end'] + 1 != records[pending[-1]]['start']):
                emit(pending)
                pending = []
            pending.append(recid)
        if pending:
            emit(pending)
    return groups


def transform_versions(groups, run_calls, k):
    """Collapse adjacent identical sub-chunk sets for layout only, preserving maps."""
    contents = defaultdict(set)
    for group in groups:
        for cid in group['versions']:
            contents[cid].add(group['sid'])
    transformed = {}
    collapsed = 0
    for rid in sorted(run_calls):
        prev = None
        depth = -1
        representative = None
        for call in sorted(run_calls[rid], key=lambda c: (c['seq'], c['cid'])):
            cid = call['cid']
            if k == 1 or contents[cid] != prev:
                depth += 1
                representative = cid
            else:
                collapsed += 1
            transformed[cid] = (depth, representative)
            prev = contents[cid]
    for group in groups:
        depths = [transformed[cid][0] for cid in group['versions']]
        group['layout_start'] = min(depths)
        group['layout_versions'] = sorted({transformed[cid][1] for cid in group['versions']})
    return collapsed


def partition(groups, algorithm, capacity, seed=1701):
    """Return chunks of sub-chunk IDs. Packing/tie-breaks explicitly deterministic.

    For contiguous record lifetimes on a linear chain, bottom-up set propagation
    emits a record when traversal reaches its first containing version. Sorting
    those records by descending lifetime is exactly the alpha-set order in 3.2.
    No beta truncation is applied. Incomplete per-version bins are merged at end.
    """
    assert capacity > 0
    bins, partials = [], []
    def pack(ids, keep_partial=False):
        current, size = [], 0
        for sid in ids:
            n = groups[sid]['size']
            if current and size + n > capacity * 1.25:
                (partials if keep_partial and size < capacity else bins).append(current)
                current, size = [], 0
            current.append(sid)
            size += n
            if size >= capacity:
                bins.append(current)
                current, size = [], 0
        if current:
            (partials if keep_partial else bins).append(current)
    if algorithm == 'bottom_up':
        events = defaultdict(list)
        for group in groups:
            events[(group['rid'], group['layout_start'])].append(group['sid'])
        for event in sorted(events, key=lambda x: (x[0], -x[1])):
            ids = sorted(events[event], key=lambda sid: (-len(groups[sid]['layout_versions']), sid))
            pack(ids, keep_partial=True)
        pack([sid for partial in partials for sid in partial])
    elif algorithm == 'shingles':
        prime = (1 << 61) - 1
        rng = random.Random(seed)
        coefficients = [(rng.randrange(1, prime), rng.randrange(prime)) for _ in range(8)]
        def signature(group):
            versions = group['layout_versions']
            return tuple(min((a*v+b) % prime for v in versions) for a, b in coefficients)
        pack([g['sid'] for g in sorted(groups, key=lambda g: (signature(g), g['sid']))])
    else:
        raise ValueError(algorithm)
    flat = [sid for chunk in bins for sid in chunk]
    assert len(flat) == len(groups) and set(flat) == set(range(len(groups)))
    for chunk in bins:
        assert len(chunk) == 1 or sum(groups[s]['size'] for s in chunk) <= capacity * 1.25
    return bins


def decode_subchunk(raw):
    pos, result = 0, {}
    while pos < len(raw):
        recid, nbytes = struct.unpack_from('<QQ', raw, pos)
        pos += 16
        assert pos + nbytes <= len(raw) and recid not in result
        result[recid] = raw[pos:pos+nbytes].decode('utf-8')
        pos += nbytes
    assert pos == len(raw)
    return result
