import duckdb

P = "read_parquet('data/parquet/*/*.parquet')"
_c = duckdb.connect()

def sql(q):
    return _c.sql(q.replace("{P}", P))

def columns():
    return [r[0] for r in sql("DESCRIBE SELECT * FROM {P}").fetchall()]

def show(title, q):
    print(f"\n=== {title} ===")
    for r in sql(q).fetchall():
        print("  ", r)

def load_idv_cache(path="data/raw/idv_setaside.jsonl"):
    """Register the IDV set-aside cache as a deduped DuckDB view 'idv'.
    Keeps the last ok entry per (agency, piid)."""
    import json
    last = {}
    with open(path) as f:
        for l in f:
            r = json.loads(l)
            if r["status"] == "ok":
                last[(r["agency"], r["piid"])] = (
                    r["agency"], r["piid"], r.get("code"), r.get("desc"))
    _c.execute("CREATE OR REPLACE TABLE idv(agency VARCHAR, piid VARCHAR, code VARCHAR, descr VARCHAR)")
    _c.executemany("INSERT INTO idv VALUES (?,?,?,?)", list(last.values()))
    return len(last)
