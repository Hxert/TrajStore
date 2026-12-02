"""Frozen first-round call-input contract. Reads data; never executes trace content."""
from __future__ import annotations

import hashlib
import json
import os
from decimal import Decimal
from pathlib import Path
from collections import defaultdict

import simplejson

VERSION = "call-input-screen-v1"
SOURCES = Path(os.environ.get("TRAJ_STORE", "/store")) / "sources"
COLS = ["cid", "source", "rid", "call_key", "seq", "stamp", "valid", "kind",
        "input_bytes", "input", "output", "metadata"]
META_COLS = COLS[:9]
MEMBER_COLS = ["cid", "part_kind", "field_name", "pos", "bid"]


def dumps(value):
    return simplejson.dumps(value, use_decimal=True, ensure_ascii=False,
                            sort_keys=True, separators=(",", ":"), allow_nan=False)


def loads(value):
    return simplejson.loads(value, use_decimal=True, allow_nan=False)


def digest(value):
    if isinstance(value, str):
        value = value.encode("utf-8")
    return hashlib.sha256(value).hexdigest()


def file_hash(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def source_records():
    """One declared source record per invocation, including D1's known placeholder.

    Scope: input, source-recorded response, and per-call residual fields. D1 run
    history/config and D3 observations/screenshots are outside this call-input
    screen, explicitly not a complete original-artifact archival benchmark.
    """
    for path in sorted((SOURCES / "s0_v1/D1/raw").rglob("*.traj")):
        obj = loads(path.read_bytes())
        rid = "D1:" + path.stem
        for seq, step in enumerate(obj["trajectory"]):
            inp = step.get("query")
            valid = bool(isinstance(inp, list) and inp and all(
                isinstance(m, dict) and "role" in m and "content" in m for m in inp))
            yield {"source": "D1", "rid": rid, "call_key": f"{rid}:{seq}", "seq": seq,
                   "stamp": None, "valid": valid,
                   "input": inp, "output": step.get("response"),
                   "metadata": {"source_fields": {k: v for k, v in step.items()
                                                 if k not in {"query", "response"}},
                                "source_path": str(path.relative_to(SOURCES)),
                                "source_step": seq, "capture_boundary": "recorded_trajectory_query",
                                "input_status": "captured" if valid else "known_empty_placeholder"},
                   "source_file": path, "source_pointer": f"/trajectory/{seq}"}
    path = SOURCES / "d3_probe_v1/derived/input_calls.jsonl"
    rows = [loads(line) for line in path.read_bytes().splitlines() if line]
    counters = defaultdict(int)
    for row in sorted(rows, key=lambda x: (x["run_id"], x["step"], x["call_index_within_step"])):
        rid = "D3:" + row["run_id"]
        seq = counters[rid]; counters[rid] += 1
        yield {"source": "D3", "rid": rid, "call_key": "D3:" + row["record_id"],
               "seq": seq, "stamp": None, "valid": True,
               "input": row["input"], "output": row["output"],
               "metadata": {k: v for k, v in row.items() if k not in {"input", "output"}},
               "source_file": path, "source_pointer": row["record_id"]}
    base = SOURCES / "private_agent_v1_1/main100"
    calls = [loads(line) for line in (base / "calls.jsonl").read_bytes().splitlines() if line]
    for call in sorted(calls, key=lambda x: (x["run_id"], x["sequence"])):
        path = (base / call["input_ref"]["path"]).resolve()
        if not path.is_relative_to(base.resolve()):
            raise ValueError("input reference outside source package")
        raw = path.read_bytes()
        if digest(raw) != call["source_ref"]["sha256"]:
            raise ValueError("D5 source hash mismatch")
        obj = loads(raw)
        yield {"source": "D5", "rid": "D5:" + call["run_id"],
               "call_key": "D5:" + call["call_id"], "seq": call["sequence"],
               "stamp": call["timestamp"], "valid": call["input_status"] == "captured",
               "input": obj["request"], "output": obj["response"],
               "metadata": {"source_fields": {k: v for k, v in obj.items()
                                              if k not in {"request", "response"}},
                            "export_fields": call},
               "source_file": path, "source_pointer": "/request"}


def normalize(record, cid):
    inp = record["input"]
    kind = "list" if isinstance(inp, list) else "dict"
    if kind == "dict" and not (isinstance(inp, dict) and isinstance(inp.get("messages"), list)):
        raise ValueError("unsupported actual input shape")
    encoded = dumps(inp)
    # Independent standard-library parse verifies numeric and JSON value fidelity.
    if json.loads(encoded, parse_float=Decimal) != inp:
        raise AssertionError("source input JSON values changed during serialization")
    return {"cid": cid, **{k: record[k] for k in ["source", "rid", "call_key", "seq", "stamp", "valid"]},
            "kind": kind, "input_bytes": len(encoded.encode("utf-8")), "input": encoded,
            "output": dumps(record["output"]), "metadata": dumps(record["metadata"])}


def input_parts(inp):
    """One whole message, or one non-message root field per immutable JSON value."""
    if isinstance(inp, list):
        for pos, item in enumerate(inp):
            yield "m", "", pos, item
    else:
        for key in sorted(inp):
            if key == "messages":
                for pos, item in enumerate(inp[key]):
                    yield "m", "messages", pos, item
            else:
                yield "k", key, 0, inp[key]


def assemble(kind, parts, tail=None):
    """Reconstruct without JSON parsing; exact canonical bytes include duplicates."""
    messages = [text for pk, name, pos, text in sorted(parts, key=lambda p: p[2]) if pk == "m"]
    if tail is not None:
        return "[" + ",".join(messages[-tail:]) + "]"
    msg = "[" + ",".join(messages) + "]"
    if kind == "list":
        return msg
    fields = {name: text for pk, name, pos, text in parts if pk == "k"}
    fields["messages"] = msg
    return "{" + ",".join(dumps(k) + ":" + fields[k] for k in sorted(fields)) + "}"


def escape_pointer(key):
    return str(key).replace("~", "~0").replace("/", "~1")


def text_leaves(value, path=""):
    """All logical string leaves of the recorded input, except binary base64 data.

    Strings never concatenate across fields/messages; positions are Unicode code
    points. JSON metadata strings remain searchable. Original binary values are
    still preserved by all methods, merely excluded from the text predicate.
    """
    if isinstance(value, str):
        yield path, value
    elif isinstance(value, list):
        for i, item in enumerate(value):
            yield from text_leaves(item, path + "/" + str(i))
    elif isinstance(value, dict):
        for key in sorted(value):
            if key == "data" and value.get("type") == "base64":
                continue
            yield from text_leaves(value[key], path + "/" + escape_pointer(key))


def matches(value, needle):
    for path, text in text_leaves(value):
        start = 0
        while True:
            pos = text.find(needle, start)
            if pos < 0:
                break
            yield path, pos
            start = pos + 1  # all overlapping matches


def part_prefix(kind, part_kind, field_name, pos):
    if part_kind == "m":
        return ("/messages" if kind == "dict" else "") + "/" + str(pos)
    return "/" + escape_pointer(field_name)


def public_meta(row):
    return {k: row[k] for k in META_COLS}


def full_row(row):
    # Avoid parse/re-serialize of huge values: they already have canonical encoding.
    return ('{"call":' + dumps(public_meta(row)) + ',"input":' + row["input"] +
            ',"output":' + row["output"] + ',"source_fields":' + row["metadata"] + '}\n').encode("utf-8")


class Sink:
    """All results are fully serialized and consumed. Hashing only in validation."""
    def __init__(self, verify=False):
        self.hasher = hashlib.sha256() if verify else None
        self.bytes = 0
        self.rows = 0
        self.fd = None if verify else os.open(os.devnull, os.O_WRONLY)

    def write(self, value):
        if isinstance(value, str):
            value = value.encode("utf-8")
        self.bytes += len(value); self.rows += 1
        if self.hasher is not None:
            self.hasher.update(value)
        else:
            view = memoryview(value)
            while view:
                n = os.write(self.fd, view); view = view[n:]

    def result(self):
        if self.fd is not None:
            os.close(self.fd); self.fd = None
        return {"bytes": self.bytes, "rows": self.rows,
                "sha256": self.hasher.hexdigest() if self.hasher is not None else None}


def emit_hits(hits, sink):
    for cid, path, offset in sorted(hits):
        sink.write(dumps({"cid": cid, "path": path, "offset": offset}) + "\n")


def meta_selected(row, query):
    return (row["source"] == query["source"] and
            ("rid" not in query or row["rid"] == query["rid"]) and
            ("min_seq" not in query or row["seq"] >= query["min_seq"]) and
            ("max_seq" not in query or row["seq"] <= query["max_seq"]) and
            (not query.get("valid_only") or row["valid"]))
