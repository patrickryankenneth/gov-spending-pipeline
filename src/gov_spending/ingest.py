"""
Ingest USAspending bulk zips -> Parquet (resumable, one CSV in flight at a time).

  python -m gov_spending.ingest                 # dry run: shows the plan
  python -m gov_spending.ingest --run [--only SUBSTR] [--limit N] [--memory-limit 8GB]

All columns stay varchar except money fields, action_date and fiscal year
(TRY_CAST, so bad values become NULL instead of failing). Output:
data/parquet/<zip stem>/<csv stem>.parquet plus data/parquet/_ingest_manifest.json
"""
import argparse
import json
import os
import shutil
import time
import zipfile
from pathlib import Path

import duckdb

from .download_usaspending import DATA_DIR
from .bulk_download import MANIFEST_PATH, ARCHIVE_DIR

PARQUET_DIR = DATA_DIR.parent / "parquet"
TMP_DIR = DATA_DIR.parent / "_tmp_ingest"
INGEST_MANIFEST = PARQUET_DIR / "_ingest_manifest.json"

MONEY = [
    "federal_action_obligation",
    "total_dollars_obligated",
    "current_total_value_of_award",
    "potential_total_value_of_award",
]
REPLACE = ", ".join(
    [f"TRY_CAST({c} AS DECIMAL(18,2)) AS {c}" for c in MONEY]
    + [
        "TRY_CAST(action_date AS DATE) AS action_date",
        "TRY_CAST(action_date_fiscal_year AS SMALLINT) AS action_date_fiscal_year",
    ]
)


def q(s):
    return str(s).replace("'", "''")


def load_json(p):
    return json.loads(p.read_text()) if p.exists() else {}


def save_json(p, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2))


def find_zip(name):
    for d in (DATA_DIR, ARCHIVE_DIR):
        if (d / name).exists():
            return d / name
    return None


def plan():
    """[(zip_path, agency, start, end)] for manifest 'ok' slices, smallest zip first."""
    out = []
    for key, v in load_json(MANIFEST_PATH).items():
        if v.get("status") != "ok" or not v.get("file"):
            continue
        z = find_zip(Path(v["file"]).name)
        if z is None:
            print(f"  WARN zip missing for {key}")
            continue
        agency, start, end = key.split("|")
        out.append((z, agency, start, end))
    return sorted(out, key=lambda t: t[0].stat().st_size)


def ingest_zip(con, z, agency, start, end):
    outdir = PARQUET_DIR / z.stem
    outdir.mkdir(parents=True, exist_ok=True)
    parts, rows = [], 0
    with zipfile.ZipFile(z) as zf:
        members = [m for m in zf.infolist() if m.filename.lower().endswith(".csv")]
        for m in members:
            free = shutil.disk_usage(DATA_DIR.parent).free
            if free < m.file_size * 1.3:
                raise RuntimeError(f"not enough disk for {m.filename} ({m.file_size/1e9:.1f} GB)")
            TMP_DIR.mkdir(parents=True, exist_ok=True)
            csv_path = Path(zf.extract(m, TMP_DIR))
            out = outdir / (Path(m.filename).stem + ".parquet")
            tmp_out = out.with_suffix(".parquet.tmp")
            try:
                sql = f"""
                COPY (
                  SELECT * REPLACE ({REPLACE}),
                         '{q(agency)}' AS slice_agency,
                         DATE '{start}' AS slice_start,
                         DATE '{end}' AS slice_end
                  FROM read_csv('{q(csv_path)}', header=true, all_varchar=true,
                                quote='"', escape='"')
                ) TO '{q(tmp_out)}' (FORMAT parquet, COMPRESSION zstd)
                """
                n = con.execute(sql).fetchone()[0]
                os.replace(tmp_out, out)
                rows += n
                parts.append(out.name)
            finally:
                csv_path.unlink(missing_ok=True)
                tmp_out.unlink(missing_ok=True)
    return {"status": "ok", "rows": rows, "parts": parts}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="store_true", help="actually ingest (default: dry run)")
    ap.add_argument("--only", help="substring filter on agency|start|end or zip name")
    ap.add_argument("--limit", type=int, help="max zips this run")
    ap.add_argument("--memory-limit", help="e.g. 8GB")
    args = ap.parse_args()

    done = load_json(INGEST_MANIFEST)
    todo = []
    for z, agency, start, end in plan():
        label = f"{agency}|{start}|{end}"
        if args.only and args.only not in label and args.only not in z.name:
            continue
        d = done.get(z.name)
        if d and d.get("status") == "ok" and all(
                (PARQUET_DIR / z.stem / p).exists() for p in d.get("parts", [])):
            continue
        todo.append((z, agency, start, end))
    if args.limit:
        todo = todo[: args.limit]

    gb = sum(t[0].stat().st_size for t in todo) / 1e9
    print(f"{len(todo)} zips to ingest ({gb:.2f} GB compressed)")
    if not args.run:
        for z, a, s, e in todo[:25]:
            print(f"  {z.stat().st_size/1e6:9.1f} MB  {a}|{s}|{e}")
        print("\nDry run only. Re-run with --run to write Parquet.")
        return

    con = duckdb.connect()
    if args.memory_limit:
        con.execute(f"SET memory_limit='{q(args.memory_limit)}'")
    (TMP_DIR / "duckdb_spill").mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory='{q(TMP_DIR / 'duckdb_spill')}'")

    for i, (z, agency, start, end) in enumerate(todo, 1):
        t0 = time.time()
        try:
            res = ingest_zip(con, z, agency, start, end)
        except Exception as e:
            res = {"status": "failed", "error": str(e)}
        done[z.name] = res
        save_json(INGEST_MANIFEST, done)
        print(f"[{i}/{len(todo)}] {res['status']:6} {res.get('rows', '-')!s:>10} rows "
              f"{time.time()-t0:6.1f}s  {agency}|{start}")
    print("Done. Manifest:", INGEST_MANIFEST)


if __name__ == "__main__":
    main()
