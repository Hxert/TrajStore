"""Recorded-call analytical semantics shared by preparation and SQL adapters.

Input parts used by T11 are never reused as analytical rows. See the versioned
contract in design/trajstore_v0/analytics_contract.md.
"""
from collections import Counter, defaultdict
from decimal import Decimal

CONTRACT = "recorded-analytics-v1"
ANALYTICAL = {f"T{i:02d}" for i in range(12, 23)}
FACT_COLS = ["cid", "model", "status", "user_messages", "tool_calls"]
TOOL_COLS = ["cid", "tool_name", "occurrences"]


def scalar(value, numeric=False):
    if isinstance(value, str):
        return value or None
    if numeric and isinstance(value, (int, Decimal)) and not isinstance(value, bool):
        return str(value)
    return None


def facts(inp, output, metadata):
    inp_obj = inp if isinstance(inp, dict) else {}
    meta = metadata if isinstance(metadata, dict) else {}
    export = meta.get("export_fields", {})
    export = export if isinstance(export, dict) else {}
    model = scalar(inp_obj.get("model")) or scalar(meta.get("model")) or scalar(export.get("model"))
    status = scalar(meta.get("status"), numeric=True) or scalar(export.get("status"), numeric=True)
    messages = inp_obj.get("messages", []) if isinstance(inp, dict) else inp
    turns = sum(isinstance(m, dict) and m.get("role") == "user" for m in messages) if isinstance(messages, list) else 0
    response = output.get("response_data", output) if isinstance(output, dict) else {}
    response = response if isinstance(response, dict) else {}
    tools = Counter()
    content = response.get("content", [])
    for item in content if isinstance(content, list) else []:
        if isinstance(item, dict) and item.get("type") == "tool_use":
            name = scalar(item.get("name"))
            if name is not None:
                tools[name] += 1
    choices = response.get("choices", [])
    for choice in choices if isinstance(choices, list) else []:
        message = choice.get("message") if isinstance(choice, dict) else None
        calls = message.get("tool_calls", []) if isinstance(message, dict) else []
        for call in calls if isinstance(calls, list) else []:
            function = call.get("function") if isinstance(call, dict) else None
            name = scalar(function.get("name")) if isinstance(function, dict) else None
            if name is not None:
                tools[name] += 1
    return dict(model=model, status=status, user_messages=turns, tool_calls=sum(tools.values())), tools


def validate(q):
    if q.get("mode", "") != "":
        raise ValueError('analytical templates require mode=""')
    required = {"T12": ["tool_name", "threshold"], "T14": ["min_turns"],
                "T15": ["status_list"], "T16": ["model_name"], "T17": ["tool_a", "tool_b"],
                "T18": ["min_tools"], "T19": ["limit"], "T21": ["min_turns"], "T22": ["status_codes"]}
    for key in required.get(q["template"], []):
        if key not in q or q[key] is None:
            raise ValueError(f"missing analytical parameter: {key}")
    for key in ["threshold", "min_turns", "min_tools", "limit"]:
        if key in q and (type(q[key]) is not int or q[key] < 0):
            raise ValueError(f"{key} must be a non-negative integer")


def sql_query(store, q, sink):
    from trajectory_core import dumps
    validate(q)
    t = q["template"]
    where, params = store.where(q)
    rid_order = 'c.rid COLLATE "C"' if store.pg else 'c.rid'
    def emit(row):
        sink.write(dumps(row) + "\n")
    if t == "T12":
        sql = f"SELECT c.rid,COALESCE(SUM(u.occurrences),0) AS n FROM calls c LEFT JOIN tool_usage u ON c.cid=u.cid AND u.tool_name=? WHERE {where} GROUP BY c.rid HAVING COALESCE(SUM(u.occurrences),0)>=? ORDER BY n DESC,{rid_order}"
        for rid, n in store.sql(sql, [q["tool_name"], *params, q["threshold"]]):
            emit(dict(rid=rid, tool_count=int(n)))
    elif t in {"T13", "T20"}:
        sql = f"SELECT c.rid,c.seq,c.cid,a.model FROM calls c JOIN analytics_calls a ON c.cid=a.cid WHERE {where} AND a.model IS NOT NULL ORDER BY {rid_order},c.seq,c.cid"
        active, models = None, []
        def finish(rid, models):
            if len({model for _, model in models}) > 1:
                emit(dict(rid=rid) if t == "T20" else dict(rid=rid, model_sequence=','.join(f'{m}@{seq}' for seq, m in models)))
        for rid, seq, cid, model in store.sql(sql, params):
            if active is not None and rid != active:
                finish(active, models); models = []
            active = rid; models.append((seq, model))
        if active is not None:
            finish(active, models)
    elif t in {"T14", "T21"}:
        ordering = rid_order if t == "T21" else "n DESC," + rid_order
        sql = f"SELECT c.rid,MAX(a.user_messages) AS n FROM calls c JOIN analytics_calls a ON c.cid=a.cid WHERE {where} GROUP BY c.rid HAVING MAX(a.user_messages)>=? ORDER BY {ordering}"
        for rid, n in store.sql(sql, [*params, q["min_turns"]]):
            emit({"rid": rid, "dialogue_turns" if t == "T21" else "turn_count": int(n)})
    elif t in {"T15", "T22"}:
        statuses = sorted(set(q["status_list" if t == "T15" else "status_codes"]))
        if not statuses:
            return
        sql = f"SELECT c.rid,c.cid,c.seq,a.status FROM calls c JOIN analytics_calls a ON c.cid=a.cid WHERE {where} AND a.status IN ({','.join('?' for _ in statuses)}) ORDER BY {rid_order},c.seq,c.cid"
        for rid, cid, seq, status in store.sql(sql, [*params, *statuses]):
            emit(dict(rid=rid, cid=int(cid), seq=int(seq), status=status))
    elif t == "T16":
        sql = f"SELECT c.rid FROM calls c JOIN analytics_calls a ON c.cid=a.cid WHERE {where} AND a.model=? GROUP BY c.rid ORDER BY {rid_order}"
        for rid, in store.sql(sql, [*params, q["model_name"]]):
            emit(dict(rid=rid))
    elif t == "T17":
        tools = sorted({q["tool_a"], q["tool_b"]})
        sql = f"SELECT c.rid FROM calls c JOIN tool_usage u ON c.cid=u.cid WHERE {where} AND u.tool_name IN ({','.join('?' for _ in tools)}) GROUP BY c.rid HAVING COUNT(DISTINCT u.tool_name)=? ORDER BY {rid_order}"
        for rid, in store.sql(sql, [*params, *tools, len(tools)]):
            emit(dict(rid=rid))
    elif t == "T18":
        sql = f"SELECT c.rid,COUNT(DISTINCT u.tool_name) AS n FROM calls c LEFT JOIN tool_usage u ON c.cid=u.cid WHERE {where} GROUP BY c.rid HAVING COUNT(DISTINCT u.tool_name)>=? ORDER BY n DESC,{rid_order}"
        for rid, n in store.sql(sql, [*params, q["min_tools"]]):
            emit(dict(rid=rid, unique_tools=int(n)))
    elif t == "T19":
        sql = f"SELECT c.rid,COUNT(*),MAX(a.user_messages),SUM(a.tool_calls),SUM(c.input_bytes) FROM calls c JOIN analytics_calls a ON c.cid=a.cid WHERE {where} GROUP BY c.rid ORDER BY COUNT(*) DESC,{rid_order} LIMIT ?"
        for rid, calls, turns, tools, size in store.sql(sql, [*params, q["limit"]]):
            emit(dict(rid=rid, total_calls=int(calls), dialogue_turns=int(turns), tool_calls=int(tools), total_input_bytes=int(size)))


def reference(records, q):
    """Source-value oracle for analytical templates; consumes no derived indexes."""
    validate(q)
    sessions, statuses = {}, []
    for row, inp, out, meta in records:
        if row["source"] != q["source"] or any(k in q and q[k] is not None and row[field] != q[k] for k, field in [("rid", "rid"), ("cid", "cid")]):
            continue
        if (q.get("min_seq") is not None and row["seq"] < q["min_seq"]) or (q.get("max_seq") is not None and row["seq"] > q["max_seq"]) or (q.get("valid_only") and not row["valid"]):
            continue
        fact, tools = facts(inp, out, meta)
        s = sessions.setdefault(row["rid"], dict(calls=0, turns=0, tools=Counter(), models=[], size=0))
        s["calls"] += 1; s["turns"] = max(s["turns"], fact["user_messages"]); s["tools"].update(tools); s["size"] += row["input_bytes"]
        if fact["model"] is not None:
            s["models"].append((row["seq"], row["cid"], fact["model"]))
        if fact["status"] is not None:
            statuses.append(dict(rid=row["rid"], cid=row["cid"], seq=row["seq"], status=fact["status"]))
    t = q["template"]
    if t == "T12":
        return [dict(rid=r, tool_count=s["tools"][q["tool_name"]]) for r,s in sorted(sessions.items(), key=lambda p:(-p[1]["tools"][q["tool_name"]],p[0])) if s["tools"][q["tool_name"]] >= q["threshold"]]
    if t in {"T13", "T20"}:
        return [dict(rid=r) if t == "T20" else dict(rid=r, model_sequence=','.join(f'{m}@{seq}' for seq,cid,m in sorted(s["models"]))) for r,s in sorted(sessions.items()) if len({m for _,_,m in s["models"]}) > 1]
    if t in {"T14", "T21"}:
        order = sorted(sessions.items(), key=(lambda p:p[0]) if t == "T21" else (lambda p:(-p[1]["turns"],p[0])))
        return [{"rid":r,"dialogue_turns" if t == "T21" else "turn_count":s["turns"]} for r,s in order if s["turns"] >= q["min_turns"]]
    if t in {"T15", "T22"}:
        allowed = set(q["status_list" if t == "T15" else "status_codes"])
        return sorted((r for r in statuses if r["status"] in allowed), key=lambda r:(r["rid"],r["seq"],r["cid"]))
    if t == "T16":
        return [dict(rid=r) for r,s in sorted(sessions.items()) if any(m == q["model_name"] for _,_,m in s["models"])]
    if t == "T17":
        return [dict(rid=r) for r,s in sorted(sessions.items()) if {q["tool_a"],q["tool_b"]} <= s["tools"].keys()]
    if t == "T18":
        return [dict(rid=r, unique_tools=len(s["tools"])) for r,s in sorted(sessions.items(), key=lambda p:(-len(p[1]["tools"]),p[0])) if len(s["tools"]) >= q["min_tools"]]
    if t == "T19":
        return [dict(rid=r,total_calls=s["calls"],dialogue_turns=s["turns"],tool_calls=sum(s["tools"].values()),total_input_bytes=s["size"]) for r,s in sorted(sessions.items(),key=lambda p:(-p[1]["calls"],p[0]))[:q["limit"]]]
    raise ValueError(t)
