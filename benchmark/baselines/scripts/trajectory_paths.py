"""Post-screen access-order ablation over the exact same PostgreSQL shared store."""
import argparse
import json
import random
import signal
import time
from pathlib import Path

from trajectory_backends import Store
from trajectory_bench import RssSampler, cgroup
from trajectory_core import Sink, dumps, file_hash, loads, matches, part_prefix, save


class ScopedStore(Store):
    def search(self, q):
        where, params = self.where(q)
        allowed = [r[0] for r in self.sql(f"SELECT DISTINCT m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where}", params)]
        if not allowed:
            return []
        literal = dumps(q["needle"])[1:-1]
        pattern = "%" + literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        local = {}
        for bid, payload in self.sql("SELECT bid,payload FROM parts WHERE bid=ANY(?) AND payload LIKE ? ESCAPE E'\\\\'", [allowed, pattern]):
            positions = list(matches(loads(payload), q["needle"]))
            if positions:
                local[bid] = positions
        if not local:
            return []
        hits = []
        sql = f"SELECT m.cid,c.kind,m.part_kind,m.field_name,m.pos,m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where} AND m.bid=ANY(?)"
        for cid, kind, pk, name, pos, bid in self.sql(sql, [*params, list(local)]):
            prefix = part_prefix(kind, pk, name, pos)
            hits.extend((cid, prefix+path, offset) for path, offset in local[bid])
        return hits


def diagnostics(store, q):
    where, params = store.where(q)
    literal = dumps(q["needle"])[1:-1]
    pattern = "%" + literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    allowed = [r[0] for r in store.sql(f"SELECT DISTINCT m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where}", params)]
    a = next(store.sql("SELECT COUNT(*),COALESCE(SUM(nbytes),0) FROM parts WHERE payload LIKE ? ESCAPE E'\\\\'", [pattern]))
    b = next(store.sql("SELECT COUNT(*),COALESCE(SUM(nbytes),0) FROM parts WHERE bid=ANY(?) AND payload LIKE ? ESCAPE E'\\\\'", [allowed, pattern]))
    store.end_query()
    return {"qid": q["qid"], "scope_distinct_parts": len(allowed),
            "content_first": {"candidate_parts_returned": a[0], "candidate_payload_bytes_returned": int(a[1])},
            "scope_first": {"candidate_parts_returned": b[0], "candidate_payload_bytes_returned": int(b[1])},
            "byte_metric_scope": "logical_payload_returned_to_client_before_exact_leaf_predicate; not_device_IO"}


def main():
    p = argparse.ArgumentParser(); p.add_argument("action", choices=["validate", "measure"])
    p.add_argument("--root", required=True, type=Path); p.add_argument("--round", type=int, default=0)
    args = p.parse_args(); root = args.root
    base = Path("/results") / root.name; dest = base / "access_path_ablation"; dest.mkdir(exist_ok=True)
    original_code = json.loads((base / "code_sha256.json").read_text())
    for name, h in original_code.items():
        assert file_hash(Path(__file__).with_name(name)) == h
    hashes = {**original_code, Path(__file__).name: file_hash(Path(__file__))}
    if (dest / "code_sha256.json").exists():
        assert json.loads((dest / "code_sha256.json").read_text()) == hashes
    save(dest / "code_sha256.json", hashes)
    (dest / Path(__file__).name).write_bytes(Path(__file__).read_bytes())
    queries = [q for q in json.loads((root / "workload.json").read_text())["queries"] if q["template"] in {"T03", "T08"}]
    oracle = json.loads((root / "oracle.json").read_text())["queries"]
    stores = {"content_first": Store(root, "postgres_shared"), "scope_first": ScopedStore(root, "postgres_shared")}
    if args.action == "validate":
        checked = []; diag = []
        for q in queries:
            for label, store in stores.items():
                sink = Sink(verify=True); store.query(q, sink)
                assert sink.result() == oracle[q["qid"]], (label, q)
                checked.append({"path": label, "qid": q["qid"], "status": "passed"})
            diag.append(diagnostics(stores["content_first"], q))
        save(dest / "validation.json", {"status": "passed", "checks": checked, "workload_sha256": file_hash(root / "workload.json")})
        save(dest / "candidate_diagnostics.json", diag)
        print(dumps({"access_path_correctness_checks": len(checked), "status": "passed"}), flush=True)
    else:
        assert json.loads((dest / "validation.json").read_text())["status"] == "passed"
        resources = cgroup()
        assert resources["cpuset.cpus.effective"] == "0-3" and resources["memory.max"] == str(2*1024**3)
        random.Random(1701+args.round).shuffle(queries)
        def timeout(signum, frame):
            raise TimeoutError("query exceeded 60 seconds")
        previous = signal.signal(signal.SIGALRM, timeout)
        with (dest / f"round{args.round}.jsonl").open("x") as output:
            for i, q in enumerate(queries):
                order = ["content_first", "scope_first"] if (i+args.round)%2 == 0 else ["scope_first", "content_first"]
                for label in order:
                    store = stores[label]; warm = Sink(); store.query(q, warm)
                    assert warm.result()["bytes"] == oracle[q["qid"]]["bytes"]
                    sink = Sink(); memory = RssSampler(); memory.start()
                    record = {"path": label, "round": args.round, "qid": q["qid"], "source": q["source"],
                              "template": q["template"], "status": "ok", "cache": "immediately_repeated_equivalent_query"}
                    signal.setitimer(signal.ITIMER_REAL, 60)
                    started = time.perf_counter(); cpu = time.process_time()
                    try:
                        store.query(q, sink)
                    except Exception as error:
                        record["status"] = "timeout" if "timeout" in str(error).lower() or isinstance(error, TimeoutError) else "error"
                        record["error"] = str(error)[:500]; store.con.rollback()
                    finally:
                        record["elapsed_ms"] = (time.perf_counter()-started)*1000
                        record["client_cpu_ms"] = (time.process_time()-cpu)*1000
                        signal.setitimer(signal.ITIMER_REAL, 0)
                        record["client_peak_rss_bytes"] = memory.finish()
                        observed = sink.result()
                        record.update(output_bytes=observed["bytes"], output_rows=observed["rows"])
                    if record["status"] == "ok" and (observed["bytes"] != oracle[q["qid"]]["bytes"] or observed["rows"] != oracle[q["qid"]]["rows"]):
                        record["status"] = "wrong_output_size"
                    output.write(dumps(record)+"\n"); output.flush()
        signal.signal(signal.SIGALRM, previous)
        save(dest / f"resources_round{args.round}.json", {"before": resources, "after": cgroup(),
              "metric_scope": "client_only; PostgreSQL server separately limited to 4GiB"})
        print(dumps({"round": args.round, "timed_queries": 2*len(queries), "same_physical_store": True}), flush=True)
    for store in stores.values():
        store.close()


if __name__ == "__main__":
    main()
