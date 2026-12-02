"""Auxiliary analytical tables, kept separate from immutable input parts."""
from trajectory_prepare import parquet_rows
from trajectory_analytics import FACT_COLS, TOOL_COLS

TABLES = {
    "analytics_calls": (FACT_COLS, "cid BIGINT PRIMARY KEY,model TEXT,status TEXT,user_messages BIGINT,tool_calls BIGINT"),
    "tool_usage": (TOOL_COLS, "cid BIGINT,tool_name TEXT,occurrences BIGINT,PRIMARY KEY(cid,tool_name)"),
}


def build_analytical_tables(con, root, method):
    present = [(root / f"{name}.parquet").exists() for name in TABLES]
    if not any(present):
        return  # Old frozen T01-T11 data remain readable; analytical SQL fails if requested.
    if not all(present):
        raise ValueError("incomplete analytical staging tables")
    for name, (cols, schema) in TABLES.items():
        path = root / f"{name}.parquet"
        if method == "parquet":
            # This is derived canonical staging; re-encode to charge target-format writing.
            con.execute(f"COPY (SELECT * FROM read_parquet('{str(path).replace(chr(39), chr(39)*2)}')) TO '{str(root / 'stores' / method / (name+'.parquet')).replace(chr(39), chr(39)*2)}' (FORMAT PARQUET,COMPRESSION ZSTD)")
        elif method == "duckdb":
            con.execute(f"CREATE TABLE {name} ({schema})")
            con.execute(f"INSERT INTO {name} SELECT * FROM read_parquet(?)", [str(path)])
        elif method.startswith("postgres"):
            with con.cursor() as cur:
                cur.execute(f"CREATE TABLE {name} ({schema})")
                with cur.copy(f"COPY {name} ({','.join(cols)}) FROM STDIN") as copy:
                    for row in parquet_rows(path):
                        copy.write_row(tuple(row[c] for c in cols))
        else:
            con.execute(f"CREATE TABLE {name} ({schema})")
            con.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in cols)})",
                            (tuple(row[c] for c in cols) for row in parquet_rows(path)))
    if method != "parquet":
        for name, fields in [("analytics_calls", "model,cid"), ("analytics_calls", "status,cid"), ("tool_usage", "tool_name,cid")]:
            sql=f"CREATE INDEX {name}_{fields.split(',')[0]} ON {name}({fields})"
            if method.startswith("postgres"):
                with con.cursor() as cur: cur.execute(sql)
            else: con.execute(sql)
        if method == "duckdb": con.execute("CHECKPOINT")


def open_analytical_views(store):
    if store.method == "parquet":
        for name in TABLES:
            path = store.dest / f"{name}.parquet"
            if path.exists():
                escaped = str(path).replace("'", "''")
                store.con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{escaped}')")
