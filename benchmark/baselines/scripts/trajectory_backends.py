"""Five persistent baseline configurations over the same frozen call-input facts."""
from __future__ import annotations

import os
import re
import sqlite3
import struct
import time
from collections import defaultdict
from pathlib import Path

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

from trajectory_core import (COLS, META_COLS, MEMBER_COLS, assemble, dumps, emit_hits,
                             full_row, loads, matches, part_prefix, public_meta, save)
from trajectory_prepare import parquet_rows
from trajectory_analytics import ANALYTICAL, sql_query as analytical_sql_query
from analytical_tables import build_analytical_tables, open_analytical_views

METHODS = ["file_zstd", "duckdb", "parquet", "postgres", "postgres_shared"]


def duckdb_connect(path, *, read_only=False):
    con = duckdb.connect(path, read_only=read_only,
                         config={"threads": int(os.environ.get("TRAJ_THREADS", "4"))})
    # Apply after connection and verify with current_setting. "-1" removes the
    # engine quota in DuckDB 2.0 (reported as 16383.9 PiB), so the buffer manager
    # never spills; that caused the 1000-tier OOMs. The evaluation profile sets an
    # explicit limit below the container budget and turns off insertion-order
    # preservation, following the DuckDB out-of-memory guide. Output order does not
    # depend on it: every multi-row DuckDB query in Store has ORDER BY, search hits
    # are sorted by emit_hits, and the remaining queries return one row per cid.
    # The 84-query oracle check confirms this for each build.
    con.execute("SET memory_limit = ?", [os.environ.get("DUCKDB_MEMORY_LIMIT", "-1")])
    order = os.environ.get("DUCKDB_PRESERVE_INSERTION_ORDER")
    if order is not None:
        if order not in {"true", "false"}:
            raise ValueError("DUCKDB_PRESERVE_INSERTION_ORDER must be true or false")
        con.execute(f"SET preserve_insertion_order = {order}")
    return con


def duckdb_build_threads(con):
    """Fewer threads during import only: memory outside the buffer manager grows
    with thread count. Query sessions keep the method CPU quota."""
    threads = os.environ.get("DUCKDB_BUILD_THREADS")
    if threads is not None:
        con.execute(f"SET threads = {int(threads)}")


def schema_name(root, shared=False):
    value = "ts_" + root.name + ("_shared" if shared else "_plain")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise ValueError("unsafe or overlong experiment schema")
    return value


def fsync_files(directory):
    for path in directory.rglob("*"):
        if path.is_file():
            with path.open("rb") as f:
                os.fsync(f.fileno())
    fd = os.open(directory, os.O_RDONLY)
    os.fsync(fd); os.close(fd)


def disk_size(directory):
    return {"files": [{"path": p.relative_to(directory).as_posix(), "bytes": p.stat().st_size,
                       "allocated_bytes": p.stat().st_blocks * 512}
                      for p in sorted(directory.rglob("*")) if p.is_file() and p.name != "import.json"]}


def build(root, method):
    dest = root / "stores" / method
    if dest.exists():
        raise ValueError(f"Refusing to overwrite {dest}")
    dest.mkdir(parents=True)
    # Common staging-cache boundary, identical for every import configuration.
    for path in sorted(root.glob("*.parquet")):
        with path.open("rb") as f:
            while f.read(4 * 1024 ** 2):
                pass
    started = time.perf_counter(); phases = {}; extra = {}
    if method == "file_zstd":
        con = sqlite3.connect(dest / "index.sqlite")
        con.execute("PRAGMA journal_mode=DELETE"); con.execute("PRAGMA synchronous=FULL")
        con.execute("CREATE TABLE calls (cid INTEGER PRIMARY KEY, source TEXT, rid TEXT, call_key TEXT, seq INTEGER, stamp TEXT, valid INTEGER, kind TEXT, input_bytes INTEGER, offset INTEGER, nbytes INTEGER)")
        con.execute("CREATE TABLE parts (bid INTEGER PRIMARY KEY, digest TEXT, nbytes INTEGER)")
        con.execute("CREATE TABLE members (cid INTEGER, part_kind TEXT, field_name TEXT, pos INTEGER, bid INTEGER)")
        codec = zstd.ZstdCompressor(level=3, write_checksum=True)
        with (dest / "records.zst").open("wb") as f:
            for row in parquet_rows(root / "calls.parquet"):
                data = [row[k].encode("utf-8") for k in ["input", "output", "metadata"]]
                frame = codec.compress(struct.pack("<QQQ", *map(len, data)) + b"".join(data))
                offset = f.tell(); f.write(frame)
                con.execute("INSERT INTO calls VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                            [row[k] for k in META_COLS] + [offset, len(frame)])
            f.flush(); os.fsync(f.fileno())
        con.executemany("INSERT INTO parts VALUES (?,?,?)", (
            (r["bid"], r["digest"], r["nbytes"]) for r in parquet_rows(root / "parts.parquet", ["bid", "digest", "nbytes"])))
        con.executemany("INSERT INTO members VALUES (?,?,?,?,?)", (
            tuple(r[k] for k in MEMBER_COLS) for r in parquet_rows(root / "members.parquet", batch_size=8192)))
        con.execute("CREATE INDEX calls_run ON calls(rid,seq)")
        con.execute("CREATE INDEX calls_source ON calls(source,seq)")
        con.execute("CREATE INDEX members_call ON members(cid,part_kind,field_name,pos)")
        con.execute("CREATE INDEX members_reverse ON members(bid,cid)")
        build_analytical_tables(con, root, method)
        con.commit(); con.execute("ANALYZE"); con.close()
        fsync_files(dest)
    elif method in {"duckdb", "parquet"}:
        con = duckdb_connect(str(dest / "data.duckdb") if method == "duckdb" else ":memory:")
        duckdb_build_threads(con)
        if method == "duckdb":
            con.execute(f"CREATE TABLE calls AS SELECT * FROM read_parquet('{root}/calls.parquet')")
            con.execute(f"CREATE TABLE parts AS SELECT bid,digest,nbytes FROM read_parquet('{root}/parts.parquet')")
            con.execute(f"CREATE TABLE members AS SELECT * FROM read_parquet('{root}/members.parquet')")
            con.execute("CREATE UNIQUE INDEX calls_id ON calls(cid)")
            con.execute("CREATE INDEX calls_run ON calls(rid)")
            con.execute("CREATE INDEX members_call ON members(cid)")
            con.execute("CREATE INDEX members_reverse ON members(bid)")
            con.execute("CHECKPOINT")
        else:
            # Charge actual target-format encoding, not just a copy of an already
            # compressed staging file. Bound wide row groups to 128 calls.
            for name, group_size in [("calls", 128), ("members", 8192)]:
                source = pq.ParquetFile(root / (name + ".parquet"), pre_buffer=False)
                with pq.ParquetWriter(dest / (name + ".parquet"), source.schema_arrow,
                                      compression="zstd", compression_level=3,
                                      use_dictionary=[k for k in source.schema_arrow.names if k not in {"input", "output", "metadata"}]) as writer:
                    for batch in source.iter_batches(batch_size=group_size):
                        writer.write_table(pa.Table.from_batches([batch]), row_group_size=group_size)
            con.execute(f"COPY (SELECT bid,digest,nbytes FROM read_parquet('{root}/parts.parquet')) TO '{dest}/parts.parquet' (FORMAT PARQUET,COMPRESSION ZSTD)")
        build_analytical_tables(con, root, method)
        extra["engine_version"] = con.execute("SELECT version()").fetchone()[0]
        extra["engine_memory_limit"] = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        extra["engine_threads"] = con.execute("SELECT current_setting('threads')").fetchone()[0]
        extra["engine_preserve_insertion_order"] = con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0]
        con.close(); fsync_files(dest)
    else:
        shared = method == "postgres_shared"; schema = schema_name(root, shared)
        con = psycopg.connect(); cur = con.cursor()
        cur.execute("SELECT pg_current_wal_insert_lsn()::text"); wal_start = cur.fetchone()[0]
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"SET search_path TO {schema},public")
        cur.execute("SET default_toast_compression=lz4")
        base_cols = [k for k in COLS if not (shared and k == "input")]
        types = {k: "bigint" if k in {"cid", "seq", "input_bytes"} else "boolean" if k == "valid" else "text" for k in base_cols}
        cur.execute("CREATE TABLE calls (" + ",".join(f'"{k}" {types[k]}' for k in base_cols) + ")")
        cur.execute("CREATE TABLE parts (bid bigint, digest text, nbytes bigint" + (", payload text" if shared else "") + ")")
        cur.execute("CREATE TABLE members (cid bigint, part_kind text, field_name text, pos bigint, bid bigint)")
        t = time.perf_counter()
        # write_row buffering + COPY cause 62k+ row OOM. Instead, stream rows to a temp
        # CSV file on disk, then stream bounded chunks to COPY FROM STDIN.
        import tempfile

        def copy_via_tempfile(con, cur, table_name, col_names, rows_generator):
            """Write rows to temp CSV, then COPY FROM that file (avoids write_row buffering)."""
            with tempfile.NamedTemporaryFile(mode='w', newline='', suffix='.csv', delete=False) as f:
                temp_path = f.name
                for row in rows_generator:
                    # PostgreSQL CSV: unquoted empty is NULL; quoted empty is the
                    # empty string. csv.writer conflates those two Python values.
                    values = [row[k] for k in col_names]
                    f.write(','.join('' if v is None else '"' + str(v).replace('"', '""') + '"' for v in values) + '\n')
            try:
                with open(temp_path, 'rb') as f:
                    col_list = ','.join(f'"{k}"' for k in col_names)
                    with cur.copy(f"COPY {table_name} ({col_list}) FROM STDIN WITH (FORMAT csv)") as copy:
                        while True:
                            chunk = f.read(1024 * 1024)
                            if not chunk:
                                break
                            copy.write(chunk)
            finally:
                import os
                os.unlink(temp_path)

        copy_via_tempfile(con, cur, "calls", base_cols, parquet_rows(root / "calls.parquet"))
        part_cols = ["bid", "digest", "nbytes"] + (["payload"] if shared else [])
        copy_via_tempfile(con, cur, "parts", part_cols, parquet_rows(root / "parts.parquet", part_cols))
        copy_via_tempfile(con, cur, "members", MEMBER_COLS, parquet_rows(root / "members.parquet", batch_size=8192))
        build_analytical_tables(con, root, method)
        phases["copy_seconds"] = time.perf_counter() - t
        print(f"{method}: rows copied; building indexes", flush=True)
        t = time.perf_counter()
        cur.execute("ALTER TABLE calls ADD PRIMARY KEY (cid)")
        cur.execute("ALTER TABLE parts ADD PRIMARY KEY (bid)")
        cur.execute("CREATE INDEX calls_run ON calls(rid,seq)")
        cur.execute("CREATE INDEX calls_source ON calls(source,seq)")
        cur.execute("CREATE INDEX members_call ON members(cid,part_kind,field_name,pos)")
        cur.execute("CREATE INDEX members_reverse ON members(bid,cid)")
        if shared:
            cur.execute("CREATE INDEX parts_text ON parts USING gin (payload public.gin_trgm_ops)")
        else:
            cur.execute('CREATE INDEX calls_text ON calls USING gin ("input" public.gin_trgm_ops)')
        phases["indexes_seconds"] = time.perf_counter() - t
        cur.execute("ANALYZE calls"); cur.execute("ANALYZE parts"); cur.execute("ANALYZE members")
        con.commit(); con.autocommit = True
        cur.execute("CHECKPOINT")
        cur.execute("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s::pg_lsn)", (wal_start,))
        extra["wal_generated_bytes"] = int(cur.fetchone()[0])
        cur.execute("SELECT version()"); extra["engine_version"] = cur.fetchone()[0]
        cur.execute("SELECT relname,pg_table_size(oid),pg_indexes_size(oid),pg_total_relation_size(oid) FROM pg_class WHERE relnamespace=%s::regnamespace AND relkind='r' ORDER BY relname", (schema,))
        extra["relations"] = [{"name": n, "table_including_toast_bytes": a, "indexes_bytes": b, "total_bytes": c}
                              for n, a, b, c in cur.fetchall()]
        extra["store_bytes"] = sum(r["total_bytes"] for r in extra["relations"])
        extra["schema"] = schema; con.close()
    load_seconds = time.perf_counter() - started
    sizes = disk_size(dest)
    if "store_bytes" not in extra:
        extra["store_bytes"] = sum(x["bytes"] for x in sizes["files"])
        extra["allocated_bytes"] = sum(x["allocated_bytes"] for x in sizes["files"])
    record = {"method": method, "load_from_canonical_stage_seconds": load_seconds,
              "staging_cache": "all_canonical_parquet_files_read_once_before_timed_load",
              "durability": "fsync_and_database_checkpoint_before_completion", "phases": phases,
              "source_preparation_cost": "reported_separately_in_prepared.json_not_claimed_free",
              "text_index": "pg_trgm_GIN_plus_exact_leaf_residual" if method.startswith("postgres") else "scan_with_filter_projection_pruning",
              **sizes, **extra}
    save(dest / "import.json", record)
    print(dumps({k: record[k] for k in ["method", "load_from_canonical_stage_seconds", "store_bytes"]}), flush=True)
    return record


class Store:
    def __init__(self, root, method):
        self.root = root; self.method = method; self.dest = root / "stores" / method
        self.pg = method.startswith("postgres"); self.shared = method == "postgres_shared"
        self.serial = 0; self.file = None
        if self.pg:
            self.con = psycopg.connect()
            with self.con.cursor() as cur:
                cur.execute(f"SET search_path TO {schema_name(root, self.shared)},public")
                cur.execute("SET statement_timeout=0")
            self.con.commit()
        elif method == "file_zstd":
            self.con = sqlite3.connect(f"file:{self.dest}/index.sqlite?mode=ro", uri=True)
            self.file = (self.dest / "records.zst").open("rb")
            self.codec = zstd.ZstdDecompressor()
        else:
            self.con = duckdb_connect(str(self.dest / "data.duckdb") if method == "duckdb" else ":memory:",
                                      read_only=(method == "duckdb"))
            self.con.execute("SET enable_progress_bar=false")
            if method == "parquet":
                for name in ["calls", "parts", "members"]:
                    self.con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{self.dest}/{name}.parquet')")

        open_analytical_views(self)

    def sql(self, sql, params=()):
        if self.pg:
            self.serial += 1
            with self.con.cursor(name=f"scan_{self.serial}") as cur:
                cur.execute(sql.replace("?", "%s"), params)
                while rows := cur.fetchmany(64):
                    yield from rows
        else:
            cur = self.con.execute(sql, params)
            while rows := cur.fetchmany(64):
                yield from rows

    def end_query(self):
        if self.pg:
            self.con.commit()

    def where(self, q, alias="c"):
        prefix = alias + "." if alias else ""
        clauses = []; values = []
        for field, operator, key in [("source", "=", "source"), ("rid", "=", "rid"), ("cid", "=", "cid"),
                                     ("seq", ">=", "min_seq"), ("seq", "<=", "max_seq")]:
            if key in q and q[key] is not None:
                clauses.append(prefix + field + operator + "?"); values.append(q[key])
        if q.get("valid_only"):
            clauses.append(prefix + "valid")
        return " AND ".join(clauses) or "1=1", values

    def read_frame(self, offset, nbytes):
        self.file.seek(offset); raw = self.codec.decompress(self.file.read(nbytes))
        sizes = struct.unpack("<QQQ", raw[:24]); pos = 24; output = []
        for n in sizes:
            output.append(raw[pos:pos+n].decode("utf-8")); pos += n
        if pos != len(raw):
            raise AssertionError("bad compressed record framing")
        return output

    def rows(self, q, metadata_only=False):
        where, params = self.where(q)
        if self.method == "file_zstd":
            for values in self.sql(f"SELECT {','.join('c.'+k for k in META_COLS)},c.offset,c.nbytes FROM calls c WHERE {where} ORDER BY c.cid", params):
                row = dict(zip(META_COLS, values[:9])); row["valid"] = bool(row["valid"])
                if not metadata_only:
                    row.update(zip(["input", "output", "metadata"], self.read_frame(*values[9:])))
                yield row
        elif self.shared and not metadata_only:
            cols = [k for k in COLS if k != "input"]
            rows = [dict(zip(cols, r)) for r in self.sql(f"SELECT {','.join('c.'+k for k in cols)} FROM calls c WHERE {where} ORDER BY c.cid", params)]
            memberships = defaultdict(list)
            for cid, pk, name, pos, bid in self.sql(f"SELECT m.cid,m.part_kind,m.field_name,m.pos,m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where} ORDER BY m.cid,m.pos", params):
                memberships[cid].append((pk, name, pos, bid))
            # Batch unique body reads. A shared body is fetched once for this query.
            values = dict(self.sql(f"SELECT p.bid,p.payload FROM parts p WHERE p.bid IN (SELECT m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where})", params))
            for row in rows:
                # Do not attach expanded input to the retained metadata list:
                # streaming the next row must release the previous expansion.
                yield {**row, "input": assemble(row["kind"], [(pk, name, pos, values[bid]) for pk, name, pos, bid in memberships[row["cid"]]])}
        elif self.method == "parquet" and not metadata_only:
            # Sort narrow locators, then materialize bounded groups of wide values.
            # Avoid retaining the entire multi-GiB VARCHAR projection in memory;
            # this retains the same ordered full output.
            ids = [r[0] for r in self.sql(f"SELECT c.cid FROM calls c WHERE {where} ORDER BY c.cid", params)]
            for start in range(0, len(ids), 32):
                batch = ids[start:start+32]
                sql = f"SELECT {','.join('c.'+k for k in COLS)} FROM calls c WHERE {where} AND c.cid>=? AND c.cid<=? ORDER BY c.cid"
                for values in self.sql(sql, [*params, batch[0], batch[-1]]):
                    yield dict(zip(COLS, values))
        else:
            cols = META_COLS if metadata_only else COLS
            for values in self.sql(f"SELECT {','.join('c.'+k for k in cols)} FROM calls c WHERE {where} ORDER BY c.cid", params):
                yield dict(zip(cols, values))

    def input(self, cid, tail=None):
        if self.shared:
            kind = next(self.sql("SELECT kind FROM calls WHERE cid=?", [cid]))[0]
            if tail is None:
                parts = list(self.sql("SELECT m.part_kind,m.field_name,m.pos,p.payload FROM members m JOIN parts p ON p.bid=m.bid WHERE m.cid=? ORDER BY m.pos", [cid]))
            else:
                parts = list(self.sql("SELECT m.part_kind,m.field_name,m.pos,p.payload FROM (SELECT * FROM members WHERE cid=? AND part_kind='m' ORDER BY pos DESC LIMIT ?) m JOIN parts p ON p.bid=m.bid", [cid, tail]))
            return "[]" if tail == 0 else assemble(kind, parts, tail=tail)
        if self.method == "file_zstd":
            off, nbytes = next(self.sql("SELECT offset,nbytes FROM calls WHERE cid=?", [cid]))
            value = self.read_frame(off, nbytes)[0]
        else:
            value = next(self.sql('SELECT "input" FROM calls WHERE cid=?', [cid]))[0]
        if tail is not None:
            obj = loads(value); value = dumps([] if tail == 0 else (obj if isinstance(obj, list) else obj["messages"])[-tail:])
        return value

    def search(self, q):
        needle = q["needle"]; literal = dumps(needle)[1:-1]
        where, params = self.where(q)
        if self.shared:
            pattern = "%" + literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            local = {}
            for bid, payload in self.sql("SELECT bid,payload FROM parts WHERE payload LIKE ? ESCAPE E'\\\\'", [pattern]):
                positions = list(matches(loads(payload), needle))
                if positions:
                    local[bid] = positions
            hits = []
            if not local:
                return hits
            # Apply scope in SQL; reverse index is available for selective content.
            sql = f"SELECT m.cid,c.kind,m.part_kind,m.field_name,m.pos,m.bid FROM members m JOIN calls c ON c.cid=m.cid WHERE {where} AND m.bid=ANY(?)"
            for cid, kind, pk, name, pos, bid in self.sql(sql, [*params, list(local)]):
                prefix = part_prefix(kind, pk, name, pos)
                hits.extend((cid, prefix + path, off) for path, off in local[bid])
            return hits
        hits = []
        if self.method == "file_zstd":
            iterator = ((r["cid"], r["input"]) for r in self.rows(q))
        elif self.pg:
            pattern = "%" + literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            iterator = self.sql(f'SELECT c.cid,c."input" FROM calls c WHERE {where} AND c."input" LIKE ? ESCAPE E\'\\\\\'', [*params, pattern])
        else:
            iterator = self.sql(f'SELECT c.cid,c."input" FROM calls c WHERE {where} AND contains(c."input",?)', [*params, literal])
        for cid, value in iterator:
            if literal in value:
                hits.extend((cid, path, off) for path, off in matches(loads(value), needle))
        return hits

    def query(self, q, sink):
        t = q["template"]
        if t in {"T01", "T02"}:
            metadata_only = q["mode"] == "metadata"
            for row in self.rows(q, metadata_only):
                sink.write(dumps(public_meta(row)) + "\n" if metadata_only else full_row(row))
        elif t == "T06":
            if q.get("cid") is None or len(list(self.rows(q, metadata_only=True))) != 1:
                raise ValueError("one scoped external CID is required")
            if q["mode"] == "tail" and (type(q.get("k")) is not int or q["k"] < 0):
                raise ValueError("tail requires a non-negative k")
            sink.write(self.input(q["cid"], q.get("k") if q["mode"] == "tail" else None) + "\n")
        elif t in {"T03", "T08"}:
            emit_hits(self.search(q), sink)
        elif t == "T10":
            where, params = self.where(q)
            order = 'c.rid COLLATE "C"' if self.pg else 'c.rid'
            for rid, n, valid, nbytes in self.sql(f"SELECT c.rid,COUNT(*),SUM(CASE WHEN c.valid THEN 1 ELSE 0 END),SUM(c.input_bytes) FROM calls c WHERE {where} GROUP BY c.rid ORDER BY {order}", params):
                sink.write(dumps({"rid": rid, "calls": int(n), "valid_inputs": int(valid), "input_bytes": int(nbytes)}) + "\n")
        elif t == "T11":
            where, params = self.where(q)
            sql = f"SELECT p.digest,p.nbytes,COUNT(*),COUNT(DISTINCT c.rid) FROM members m JOIN calls c ON c.cid=m.cid JOIN parts p ON p.bid=m.bid WHERE {where} GROUP BY p.digest,p.nbytes ORDER BY p.digest"
            for h, nbytes, n, nruns in self.sql(sql, params):
                sink.write(dumps({"digest": h, "nbytes": int(nbytes), "occurrences": int(n), "trajectories": int(nruns)}) + "\n")
        elif t in ANALYTICAL:
            analytical_sql_query(self, q, sink)
        else:
            raise ValueError(t)
        self.end_query()

    def close(self):
        self.con.close()
        if self.file:
            self.file.close()
