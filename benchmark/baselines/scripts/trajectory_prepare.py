"""Freeze source-faithful call-input data and source-derived reference answers."""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from trajectory_core import (VERSION, COLS, META_COLS, MEMBER_COLS, SOURCES, Sink,
                             assemble, digest, dumps, emit_hits, file_hash, full_row,
                             input_parts, loads, matches, meta_selected, normalize,
                             public_meta, save, source_records)

CALL_SCHEMA = pa.schema([(k, pa.int64() if k in {"cid", "seq", "input_bytes"}
                         else pa.bool_() if k == "valid" else pa.string()) for k in COLS])
PART_SCHEMA = pa.schema([("bid", pa.int64()), ("digest", pa.string()),
                        ("nbytes", pa.int64()), ("payload", pa.string())])
MEMBER_SCHEMA = pa.schema([(k, pa.int64() if k in {"cid", "pos", "bid"} else pa.string())
                          for k in MEMBER_COLS])


class Writer:
    def __init__(self, path, schema, byte_limit=16 * 1024 ** 2):
        self.writer = pq.ParquetWriter(path, schema, compression="zstd", compression_level=3,
                                      use_dictionary=[k for k in schema.names if k not in {"input", "output", "metadata", "payload"}])
        self.schema = schema; self.rows = []; self.bytes = 0; self.byte_limit = byte_limit

    def add(self, row, nbytes=128):
        self.rows.append(row); self.bytes += nbytes
        if self.bytes >= self.byte_limit or len(self.rows) >= 8192:
            self.flush()

    def flush(self):
        if self.rows:
            table = pa.Table.from_pylist(self.rows, schema=self.schema)
            self.writer.write_table(table, row_group_size=len(self.rows))
            self.rows = []; self.bytes = 0

    def close(self):
        self.flush(); self.writer.close()


def parquet_rows(path, columns=None, batch_size=128):
    # pre_buffer=False: PyArrow's default read-ahead keeps whole row groups of
    # the multi-GiB calls file alive and grew past the 4 GiB PostgreSQL client
    # cgroup at the 1000-call tier (see experiments/evaluation_v1/PROTOCOL.md 4.4).
    # Output rows and order are unchanged; only buffering differs.
    with pq.ParquetFile(path, pre_buffer=False) as reader:
        for batch in reader.iter_batches(batch_size=batch_size, columns=columns):
            yield from batch.to_pylist()


def prepare(root):
    if root.exists():
        raise ValueError("Use a new experiment directory; frozen data are not overwritten")
    root.mkdir(parents=True)
    started = time.perf_counter()
    writers = {"calls": Writer(root / "calls.parquet", CALL_SCHEMA),
               "parts": Writer(root / "parts.parquet", PART_SCHEMA),
               "members": Writer(root / "members.parquet", MEMBER_SCHEMA)}
    known = {}; next_bid = 0; files = {}; expected_calls = []; profile = defaultdict(Counter)
    phase = Counter(); membership_count = 0
    iterator = iter(source_records()); cid = 0
    while True:
        t = time.perf_counter()
        try:
            record = next(iterator)
        except StopIteration:
            phase["source_read_decode_seconds"] += time.perf_counter() - t
            break
        phase["source_read_decode_seconds"] += time.perf_counter() - t
        source = record["source"]; cid += 1
        t = time.perf_counter()
        row = normalize(record, cid)
        p = record["source_file"]
        if p not in files:
            files[p] = {"path": str(p.relative_to(SOURCES)), "sha256": file_hash(p), "bytes": p.stat().st_size}
        phase["normalization_and_source_hash_seconds"] += time.perf_counter() - t
        t = time.perf_counter()
        writers["calls"].add(row, sum(len(row[k].encode("utf-8")) for k in ["input", "output", "metadata"]))
        phase["canonical_staging_write_seconds"] += time.perf_counter() - t
        t = time.perf_counter(); reconstructed = []
        for pk, name, pos, value in input_parts(record["input"]):
            payload = dumps(value); key = digest(payload)
            if key in known:
                bid, witness = known[key]
                if witness != payload:
                    raise AssertionError("hash collision")
            else:
                next_bid += 1; bid = next_bid
                known[key] = (bid, payload)
                writers["parts"].add({"bid": bid, "digest": key, "nbytes": len(payload.encode("utf-8")),
                                      "payload": payload}, len(payload.encode("utf-8")))
            writers["members"].add({"cid": cid, "part_kind": pk, "field_name": name, "pos": pos, "bid": bid})
            reconstructed.append((pk, name, pos, payload)); membership_count += 1
            profile[source]["part_occurrences"] += 1
            profile[source]["part_occurrence_bytes"] += len(payload.encode("utf-8"))
        if assemble(row["kind"], reconstructed) != row["input"]:
            raise AssertionError("ordered member reconstruction differs from captured source")
        phase["part_dictionary_and_membership_construction_seconds"] += time.perf_counter() - t
        profile[source]["calls"] += 1; profile[source]["valid_inputs"] += row["valid"]
        profile[source]["input_bytes"] += row["input_bytes"]
        profile[source]["output_bytes"] += len(row["output"].encode("utf-8"))
        profile[source]["residual_bytes"] += len(row["metadata"].encode("utf-8"))
        expected_calls.append({**public_meta(row), "input_sha256": digest(row["input"]),
                               "output_sha256": digest(row["output"]), "metadata_sha256": digest(row["metadata"])})
        if cid % 500 == 0:
            print(f"Prepared {cid} calls; {next_bid} distinct immutable parts", flush=True)
    for writer in writers.values():
        writer.close()
    assert cid == 5786, cid
    assert {k: v["valid_inputs"] for k, v in profile.items()} == {"D1": 1207, "D3": 179, "D5": 4399}
    save(root / "source_manifest.json", list(files.values()))
    save(root / "call_witnesses.json", expected_calls)
    meta = {"version": VERSION, "scope": "recorded_call_inputs_outputs_and_per_call_source_residual_fields",
            "not_in_scope": ["D1_final_run_history_and_configuration_archive", "D3_environment_observations_and_screenshots",
                             "complete_original_artifact_archival", "unobserved_causal_or_task_edges"],
            "input_contract": "JSON_values_exact_numbers_unknown_fields_ordered_arrays_duplicates_and_encoded_binary_values",
            "serialization": "UTF8_canonical_sorted_object_keys_compact_JSON; object_key_order_and_original_JSON_whitespace_not_archive_targets",
            "trajectory_order": "D1_source_step; D3_step_then_requery; D5_source_manifest_order_not_execution_causality",
            "profile": dict(profile), "calls": cid, "valid_inputs": 5785, "known_invalid_inputs_retained": 1,
            "unique_parts": next_bid, "member_occurrences": membership_count,
            "unique_part_bytes": sum(len(v[1].encode("utf-8")) for v in known.values()),
            "shared_preparation_seconds": time.perf_counter() - started, "phase_seconds": dict(phase),
            "source_manifest_sha256": file_hash(root / "source_manifest.json"),
            "staging": [{"file": p.name, "bytes": p.stat().st_size, "sha256": file_hash(p)}
                        for p in sorted(root.glob("*.parquet"))],
            "prepared_store_is_not_a_timed_backend": True}
    save(root / "prepared.json", meta)
    print(dumps({"prepared": str(root), "profile": dict(profile), "unique_parts": next_bid,
                 "input_bytes": sum(v["input_bytes"] for v in profile.values())}), flush=True)
    return meta


def make_workload(root):
    metas = list(parquet_rows(root / "calls.parquet", columns=META_COLS))
    queries = []; per_source = defaultdict(list)
    def add(q):
        q["qid"] = f"q{len(queries):03d}"; queries.append(q)
    for row in metas:
        per_source[row["source"]].append(row)
    for source, rows in sorted(per_source.items()):
        byrun = defaultdict(list)
        for row in rows:
            byrun[row["rid"]].append(row)
        runs = sorted(byrun, key=lambda r: (len(byrun[r]), r))
        selected_runs = list(dict.fromkeys(runs[i] for i in [0, len(runs) // 2, len(runs) - 1]))
        for rid in selected_runs:
            add({"template": "T01", "mode": "recorded_calls_complete", "source": source, "rid": rid})
        add({"template": "T01", "mode": "metadata", "source": source, "rid": runs[-1]})
        valid = sorted([r for r in rows if r["valid"]], key=lambda r: (r["input_bytes"], r["cid"]))
        selected = list({valid[i]["cid"]: valid[i] for i in [0, len(valid) // 2, len(valid) - 1]}.values())
        for row in selected:
            add({"template": "T06", "mode": "full", "source": source, "cid": row["cid"]})
        for k in [8, 32]:
            add({"template": "T06", "mode": "tail", "source": source, "cid": valid[-1]["cid"], "k": k})
        add({"template": "T02", "mode": "metadata", "source": source, "min_seq": 8, "max_seq": 32,
             "valid_only": True})
        terms = ["error", "button" if source == "D3" else "function", "__trajstore_absent_1701_6a92__"]
        for term in terms:
            add({"template": "T03", "mode": "input_string_leaves", "source": source, "needle": term})
        add({"template": "T08", "mode": "session_input_string_leaves", "source": source,
             "needle": "error", "rid": runs[-1]})
        add({"template": "T10", "mode": "per_trajectory_observed_call_counts", "source": source})
        add({"template": "T11", "mode": "input_part_reuse", "source": source})
    workload = {"version": VERSION, "queries": queries, "kind": "initial_screening_not_final_paper_workload",
                "parameter_policy": "fixed_min_median_max_sizes_and_predeclared_literal_terms; not_tuned_on_method_results",
                "search": "case_sensitive_literal_substring_on_individual_input_JSON_string_leaves_except_base64_data; Unicode_codepoint_offsets; overlapping_matches; no_cross_leaf_matches",
                "query_output": "fully_serialized_canonical_UTF8_rows; hits_sorted_cid_path_offset; metadata_sorted_cid; aggregates_sorted_keys",
                "unsupported": ["T04_execution_tree", "T07_exact_lineage", "T09_causal_evidence_export",
                                "D5_T05_or_T12_execution_order_claims"],
                "rounds": 3, "cache_mode": "each_timed_query_immediately_preceded_by_same_query_warmup",
                "no_claim": ["held_out_generalization", "P95_precise_population_estimate", "disk_cold", "all_original_source_artifacts"]}
    save(root / "workload.json", workload)
    return workload


def oracle(root):
    """Re-read original records, not candidate parts/indexes, for reference answers."""
    workload = make_workload(root); queries = workload["queries"]
    sinks = {q["qid"]: Sink(verify=True) for q in queries}
    hits = defaultdict(list); aggregates = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
    reuse = defaultdict(dict)
    witnesses = json.loads((root / "call_witnesses.json").read_text())
    count = 0
    for cid, record in enumerate(source_records(), 1):
        count += 1
        row = normalize(record, cid)
        witness = witnesses[cid - 1]
        assert witness["input_sha256"] == digest(row["input"])
        assert witness["output_sha256"] == digest(row["output"])
        assert witness["metadata_sha256"] == digest(row["metadata"])
        for q in queries:
            if q["source"] != row["source"]:
                continue
            sink = sinks[q["qid"]]; t = q["template"]
            if t == "T01" and row["rid"] == q["rid"]:
                sink.write(full_row(row) if q["mode"] != "metadata" else dumps(public_meta(row)) + "\n")
            elif t == "T02" and meta_selected(row, q):
                sink.write(dumps(public_meta(row)) + "\n")
            elif t == "T06" and cid == q["cid"]:
                value = record["input"]
                if q["mode"] == "tail":
                    value = (value if isinstance(value, list) else value["messages"])[-q["k"]:]
                sink.write(dumps(value) + "\n")
            elif t in {"T03", "T08"} and meta_selected(row, q):
                # Truth predicate works on decoded original values; no store index.
                hits[q["qid"]].extend((cid, p, n) for p, n in matches(record["input"], q["needle"]))
            elif t == "T10":
                acc = aggregates[q["qid"]][row["rid"]]
                acc[0] += 1; acc[1] += row["valid"]; acc[2] += row["input_bytes"]
            elif t == "T11":
                # Independently form source input units, without reading membership tables.
                value = record["input"]
                units = list(value) if isinstance(value, list) else list(value["messages"]) + [value[k] for k in value if k != "messages"]
                for unit in units:
                    text = dumps(unit); h = hashlib.sha256(text.encode("utf-8")).hexdigest()
                    item = reuse[q["qid"]].setdefault(h, [len(text.encode("utf-8")), 0, set()])
                    item[1] += 1; item[2].add(row["rid"])
        if cid % 1000 == 0:
            print(f"Source oracle: {cid} calls", flush=True)
    assert count == len(witnesses)
    expected = {}
    for q in queries:
        key = q["qid"]; sink = sinks[key]
        if q["template"] in {"T03", "T08"}:
            emit_hits(hits[key], sink)
            if q["needle"].startswith("__trajstore_absent_"):
                assert not hits[key], "negative control occurred in source"
        elif q["template"] == "T10":
            for rid, values in sorted(aggregates[key].items()):
                sink.write(dumps({"rid": rid, "calls": values[0], "valid_inputs": values[1], "input_bytes": values[2]}) + "\n")
        elif q["template"] == "T11":
            for h, (nbytes, n, runs) in sorted(reuse[key].items()):
                sink.write(dumps({"digest": h, "nbytes": nbytes, "occurrences": n, "trajectories": len(runs)}) + "\n")
        expected[key] = sink.result()
    save(root / "oracle.json", {"source_record_pass_count": count, "workload_sha256": file_hash(root / "workload.json"),
                                "source_read_directly": True, "queries": expected})
    print(dumps({"oracle_queries": len(queries), "calls": count}), flush=True)


def main():
    p = argparse.ArgumentParser(); p.add_argument("action", choices=["prepare", "oracle"])
    p.add_argument("--root", type=Path, required=True); args = p.parse_args()
    (prepare if args.action == "prepare" else oracle)(args.root)


if __name__ == "__main__":
    main()
