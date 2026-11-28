import json, time, random, urllib.request, urllib.error, urllib.parse, pathlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from gov_spending.explore import sql

CACHE = pathlib.Path("data/raw/idv_setaside.jsonl")

def _fetch(ag, piid, retries=5):
    q = lambda s: urllib.parse.quote(str(s), safe="")
    url = f"https://api.usaspending.gov/api/v2/awards/CONT_IDV_{q(piid)}_{q(ag)}/"
    err = None
    for i in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=60) as resp:
                d = json.load(resp)
            lc = d.get("latest_transaction_contract_data") or {}
            return {"agency": ag, "piid": piid, "status": "ok",
                    "code": lc.get("type_set_aside"),
                    "desc": lc.get("type_set_aside_description")}
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {"agency": ag, "piid": piid, "status": "404"}
            err = f"HTTP {e.code}"
            wait = float(e.headers.get("Retry-After") or 2 ** i)
        except Exception as e:
            err = type(e).__name__
            wait = 2 ** i
        time.sleep(wait + random.random())
    return {"agency": ag, "piid": piid, "status": "error", "err": err}

def run(workers=2, limit=None):
    CACHE.parent.mkdir(parents=True, exist_ok=True)
    done = set()
    if CACHE.exists():
        for line in CACHE.open():
            r = json.loads(line)
            if r["status"] != "error":
                done.add((r["agency"], r["piid"]))
    todo = [r for r in sql("""SELECT parent_award_agency_id, parent_award_id_piid
        FROM {P} WHERE parent_award_type IN ('IDC','GWAC','BPA','FSS') AND type_of_set_aside IS NULL
        GROUP BY 1,2 ORDER BY sum(federal_action_obligation) DESC""").fetchall()
        if r not in done]
    if limit:
        todo = todo[:limit]
    print(f"{len(done)} cached, {len(todo)} to fetch (biggest dollars first)")
    ex = ThreadPoolExecutor(workers)
    try:
        with CACHE.open("a") as f:
            futs = [ex.submit(_fetch, *r) for r in todo]
            for n, fu in enumerate(as_completed(futs), 1):
                f.write(json.dumps(fu.result()) + "\n")
                f.flush()
                if n % 500 == 0:
                    print(f"  {n}/{len(todo)}")
    except KeyboardInterrupt:
        print("stopping; cache is safe, rerun to resume")
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

if __name__ == "__main__":
    import sys
    run(limit=int(sys.argv[1]) if len(sys.argv) > 1 else None)
