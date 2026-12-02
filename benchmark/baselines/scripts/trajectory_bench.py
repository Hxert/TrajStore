"""Run correctness, durable imports, and explicitly preliminary timing rounds."""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import shutil
import signal
import statistics
import threading
import time
from collections import defaultdict
from pathlib import Path

import psutil

from trajectory_core import VERSION, Sink, digest, dumps, file_hash, loads, save
from trajectory_backends import METHODS, Store, build


def result_dir(root):
    return Path(os.environ.get("TRAJ_RESULTS", "/results")) / root.name


def export_protocol(root):
    dest = result_dir(root); dest.mkdir(parents=True, exist_ok=True)
    for name in ["prepared.json", "source_manifest.json", "call_witnesses.json", "workload.json", "oracle.json"]:
        if (root / name).exists():
            shutil.copyfile(root / name, dest / name)
    for path in (root / "stores").glob("*/import.json"):
        out = dest / "imports" / (path.parent.name + ".json")
        out.parent.mkdir(exist_ok=True); shutil.copyfile(path, out)
    return dest


def freeze_code(dest):
    paths = [Path(__file__).with_name("trajectory_" + x + ".py")
             for x in ["core", "prepare", "backends", "bench"]]
    paths += [Path(__file__).with_name("run_trajectory_screen.py"), Path(__file__).with_name("lab")]
    hashes = {p.name: file_hash(p) for p in paths}
    target = dest / "code_sha256.json"
    if target.exists() and json.loads(target.read_text()) != hashes:
        raise ValueError("Experiment code changed after timing freeze; start a new timing directory")
    save(target, hashes)
    (dest / "code").mkdir(exist_ok=True)
    for path in paths:
        shutil.copyfile(path, dest / "code" / path.name)
    return hashes


class RssSampler:
    def __init__(self):
        self.process = psutil.Process(); self.peak = self.process.memory_info().rss
        self.stop = threading.Event(); self.thread = threading.Thread(target=self.sample, daemon=True)

    def sample(self):
        while not self.stop.wait(0.01):
            self.peak = max(self.peak, self.process.memory_info().rss)

    def start(self):
        self.thread.start()

    def finish(self):
        self.peak = max(self.peak, self.process.memory_info().rss)
        self.stop.set(); self.thread.join(); return self.peak


def cgroup():
    result = {}
    for name in ["cpu.max", "cpuset.cpus.effective", "memory.max", "memory.current", "memory.peak", "memory.swap.max", "memory.events", "cpu.stat", "io.stat"]:
        p = Path("/sys/fs/cgroup") / name
        if p.exists():
            result[name] = p.read_text().strip()
    return result


def validate(root, method):
    dest = export_protocol(root)
    store = Store(root, method); t0 = time.perf_counter()
    expected = json.loads((root / "call_witnesses.json").read_text())
    count = 0
    for row in store.rows({}):
        witness = expected[count]
        if row["cid"] != witness["cid"]:
            raise AssertionError("call identity/order mismatch")
        for field in ["input", "output", "metadata"]:
            if digest(row[field]) != witness[field + "_sha256"]:
                raise AssertionError(f"{method}: {field} differs for call {row['cid']}")
        count += 1
    assert count == len(expected)
    store.end_query()
    workload = json.loads((root / "workload.json").read_text())["queries"]
    oracle = json.loads((root / "oracle.json").read_text())["queries"]
    checks = []
    for q in workload:
        sink = Sink(verify=True); t = time.perf_counter(); store.query(q, sink)
        actual = sink.result(); expected_result = oracle[q["qid"]]
        if actual != expected_result:
            save(dest / "validation" / (method + "_failure.json"), {"query": q, "actual": actual, "expected": expected_result})
            raise AssertionError(f"{method}: wrong query result {q['qid']} {q['template']}")
        checks.append({"qid": q["qid"], "status": "passed", "bytes": actual["bytes"], "rows": actual["rows"],
                       "check_seconds": time.perf_counter() - t})
        if len(checks) % 8 == 0:
            print(f"{method}: validated {len(checks)}/{len(workload)} queries", flush=True)
    store.close()
    report = {"method": method, "status": "passed", "call_value_roundtrips": count,
              "input_output_residual_values_exact": True, "queries": checks,
              "validation_seconds": time.perf_counter() - t0, "workload_sha256": file_hash(root / "workload.json")}
    save(dest / "validation" / (method + ".json"), report)
    print(dumps({"method": method, "validation": "passed", "calls": count, "queries": len(checks)}), flush=True)


def measure(root, method, round_id, control=False):
    dest = export_protocol(root); hashes = freeze_code(dest)
    validation = json.loads((dest / "validation" / (method + ".json")).read_text())
    assert validation["status"] == "passed"
    assert validation["workload_sha256"] == file_hash(root / "workload.json")
    queries = json.loads((root / "workload.json").read_text())["queries"]
    if control:
        selected = []
        for source in ["D1", "D3", "D5"]:
            selected.append([q for q in queries if q["source"] == source and q["template"] == "T06" and q["mode"] == "full"][-1])
            selected.append(next(q for q in queries if q["source"] == source and q["template"] == "T03" and q["needle"] == "error"))
        queries = selected
    label = method + "_same_store_control" if control else method
    oracle = json.loads((root / "oracle.json").read_text())["queries"]
    # Same per-round permutation for every method.
    random.Random(1701 + round_id).shuffle(queries)
    store = Store(root, method)
    resource_before = cgroup()
    assert resource_before.get("cpuset.cpus.effective") == "0-3", resource_before
    assert resource_before.get("memory.max") == str((2 if method.startswith("postgres") else 6) * 1024 ** 3)
    target = dest / "measurements" / f"{label}_round{round_id}.jsonl"
    target.parent.mkdir(exist_ok=True)
    def timeout(signum, frame):
        raise TimeoutError("query exceeded 60 seconds")
    old = signal.signal(signal.SIGALRM, timeout)
    with target.open("x") as out:
        for i, q in enumerate(queries):
            # Full equivalent output warmup, not a hash-only shortcut.
            warm = Sink(); store.query(q, warm); warm_result = warm.result()
            assert warm_result["bytes"] == oracle[q["qid"]]["bytes"]
            sink = Sink(); memory = RssSampler(); memory.start()
            row = {"method": label, "physical_method": method, "same_store_control": control,
                   "round": round_id, "qid": q["qid"], "source": q["source"],
                   "template": q["template"], "mode": q["mode"], "cache": "immediately_repeated_equivalent_query",
                   "status": "ok", "process_rss_scope": "client_only" if store.pg else "embedded_method_process"}
            signal.setitimer(signal.ITIMER_REAL, 60)
            cpu = time.process_time(); started = time.perf_counter()
            try:
                store.query(q, sink)
            except Exception as error:
                row["status"] = "timeout" if isinstance(error, TimeoutError) or "timeout" in str(error).lower() else "error"
                row["error"] = str(error)[:500]
                if store.pg:
                    store.con.rollback()
            finally:
                row["elapsed_ms"] = (time.perf_counter() - started) * 1000
                row["client_cpu_ms"] = (time.process_time() - cpu) * 1000
                signal.setitimer(signal.ITIMER_REAL, 0)
                row["process_peak_rss_bytes"] = memory.finish()
                output = sink.result()
                row.update(output_bytes=output["bytes"], output_rows=output["rows"])
            if row["status"] == "ok" and (output["bytes"] != oracle[q["qid"]]["bytes"] or output["rows"] != oracle[q["qid"]]["rows"]):
                row["status"] = "wrong_output_size"
            out.write(dumps(row) + "\n"); out.flush()
            if (i + 1) % 8 == 0:
                print(f"{method} round {round_id}: {i+1}/{len(queries)}", flush=True)
    signal.signal(signal.SIGALRM, old)
    save(dest / "resources" / f"{label}_round{round_id}.json", {
        "before": resource_before, "after": cgroup(), "python_pid": os.getpid(),
        "scope": "client_container_only_for_PostgreSQL; server_budget_is_separately_enforced_4GiB",
        "code_sha256": hashes, "query_manifest_sha256": file_hash(root / "workload.json"),
        "memory_sampling_interval_ms": 10, "server_CPU_and_query_peak_RSS": "not_instrumented_do_not_compare_client_metrics_as_total_PG_cost"})
    store.close()
    print(dumps({"method": label, "round": round_id, "queries": len(queries), "result": str(target)}), flush=True)


def report(root):
    dest = export_protocol(root); groups = defaultdict(list); all_rows = []
    for path in sorted((dest / "measurements").glob("*.jsonl")):
        for text in path.read_text().splitlines():
            row = json.loads(text); all_rows.append(row)
            groups[(row["method"], row["source"], row["template"], row["mode"])].append(row)
    summaries = []
    for key, rows in sorted(groups.items()):
        values = sorted(r["elapsed_ms"] for r in rows if r["status"] == "ok")
        summaries.append({"method": key[0], "source": key[1], "template": key[2], "mode": key[3],
                          "measurements": len(rows), "successful": len(values),
                          "distinct_queries": len({r["qid"] for r in rows}),
                          "p50_ms": statistics.median(values) if values else None,
                          "p95_ms": values[math.ceil(len(values) * .95) - 1] if values else None,
                          "failures": [r for r in rows if r["status"] != "ok"]})
    imports = [json.loads(p.read_text()) for p in sorted((dest / "imports").glob("*.json"))]
    prepared = json.loads((root / "prepared.json").read_text())
    result = {"version": VERSION, "kind": "initial_configuration_baseline_screen_not_final_paper_result",
              "scope": prepared["scope"], "profile": prepared["profile"], "methods": imports,
              "common_preparation_seconds": prepared["shared_preparation_seconds"],
              "preparation_phases": prepared["phase_seconds"], "query_groups": summaries,
              "total_timed_queries": len(all_rows), "failures": sum(r["status"] != "ok" for r in all_rows),
              "limitations": ["fixed_small_query_manifest_and_initial_configuration; no_best_configuration_claim",
                              "small_sample_empirical_percentiles_not_population_tail_estimates",
                              "warm_repeated_queries_only; not_disk_cold",
                              "import_is_measured_from_fixed_canonical_stage; common_source_adaptation_reported_separately",
                              "PostgreSQL_process_CPU_and_RSS_fields_cover_client_only",
                              "no_task_group_generalization_or_execution_lineage_claim",
                              "not_a_complete_original_trajectory_artifact_archival_comparison"]}
    save(dest / "summary.json", result)
    print(dumps({"timed_queries": len(all_rows), "failures": result["failures"], "summary": str(dest / "summary.json")}), flush=True)


def main():
    p = argparse.ArgumentParser(); p.add_argument("action", choices=["build", "validate", "measure", "report"])
    p.add_argument("--root", required=True, type=Path); p.add_argument("--method", choices=METHODS)
    p.add_argument("--round", type=int, default=0); p.add_argument("--control", action="store_true"); args = p.parse_args()
    if args.action == "build":
        build(args.root, args.method); export_protocol(args.root)
    elif args.action == "validate":
        validate(args.root, args.method)
    elif args.action == "measure":
        measure(args.root, args.method, args.round, args.control)
    else:
        report(args.root)


if __name__ == "__main__":
    main()
