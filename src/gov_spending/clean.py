from gov_spending.explore import sql, show, load_idv_cache

OUT = "data/clean/awards_clean.parquet"

BUILD = f"""
COPY (
  WITH names AS (
    SELECT coalesce(recipient_uei, 'NAME:' || recipient_name) AS rkey,
           recipient_name, count(*) AS n
    FROM {{P}} GROUP BY 1, 2),
  canon AS (
    SELECT rkey, arg_max(recipient_name, n) AS cname FROM names GROUP BY rkey),
  base AS (
    SELECT p.*,
      coalesce(p.recipient_uei, 'NAME:' || p.recipient_name) AS rkey,
      i.descr AS idv_descr
    FROM {{P}} p
    LEFT JOIN idv i ON p.parent_award_id_piid = i.piid
                   AND p.parent_award_agency_id = i.agency),
  x AS (
    SELECT b.*, c.cname,
      coalesce(b.recipient_parent_name, c.cname) AS parent_raw,
      CASE WHEN b.type_of_set_aside IS NOT NULL THEN 'own'
           WHEN b.idv_descr IS NOT NULL THEN 'parent'
           WHEN b.parent_award_id_piid IS NULL THEN 'standalone'
           ELSE 'unresolved' END AS set_aside_source
    FROM base b JOIN canon c USING (rkey))
  SELECT
    contract_transaction_unique_key,
    contract_award_unique_key,
    award_id_piid,
    modification_number,
    action_date,
    action_date_fiscal_year,
    federal_action_obligation AS obligation,   -- net, de-obligations included
    awarding_agency_name,
    awarding_sub_agency_name,
    funding_agency_name,
    recipient_uei,
    cname AS recipient_name,
    CASE WHEN upper(parent_raw) LIKE 'LOCKHEED MARTIN%' THEN 'LOCKHEED MARTIN CORPORATION'
         WHEN upper(parent_raw) LIKE 'RAYTHEON TECHNOLOGIES%'
           OR upper(parent_raw) LIKE 'RTX CORP%'
           OR upper(parent_raw) = 'ROCKWELL COLLINS AUSTRALIA PTY LIMITED' THEN 'RTX CORPORATION'
         WHEN upper(parent_raw) = 'OPTUM LABS TOPAZ INC' THEN 'UNITEDHEALTH GROUP INCORPORATED'
         ELSE parent_raw END AS recipient_parent_name,
    recipient_state_code,
    primary_place_of_performance_state_code AS pop_state_code,
    naics_code,
    naics_description,
    product_or_service_code,
    product_or_service_code_description,
    award_type_code,
    parent_award_type,
    parent_award_agency_id,
    parent_award_id_piid,
    extent_competed,
    type_of_set_aside AS own_set_aside,
    idv_descr AS parent_set_aside,
    CASE set_aside_source
      WHEN 'own' THEN type_of_set_aside
      WHEN 'parent' THEN idv_descr END AS set_aside,
    set_aside_source,
    CASE WHEN set_aside_source IN ('own','parent') THEN
      CASE WHEN coalesce(type_of_set_aside, idv_descr) ILIKE 'NO SET ASIDE%'
           THEN 'no set-aside' ELSE 'set-aside' END END AS set_aside_group
  FROM x
) TO '{OUT}' (FORMAT PARQUET, COMPRESSION ZSTD)
"""

if __name__ == "__main__":
    n = load_idv_cache()
    print(n, "parents loaded")
    sql(BUILD)
    print("wrote", OUT)
    q = f"read_parquet('{OUT}')"
    import json, time
    src = sql("SELECT count(*), sum(federal_action_obligation) FROM {P}").fetchone()
    out = sql(f"SELECT count(*), sum(obligation) FROM {q}").fetchone()
    ok = src[0] == out[0] and src[1] == out[1]
    with open("data/raw/metrics.jsonl", "a") as f:
        f.write(json.dumps({"ts": time.time(), "key": "clean_tieout",
                            "status": "ok" if ok else "failed",
                            "rows_src": src[0], "rows_clean": out[0],
                            "usd_src": float(src[1]), "usd_clean": float(out[1])}) + "\n")
    assert ok, f"tie-out failed: {src} vs {out}"
    show("row + dollar tie-out vs source", f"""
      SELECT 'source' AS k, count(*) AS n, round(sum(federal_action_obligation)/1e9,2) AS b FROM {{P}}
      UNION ALL SELECT 'clean', count(*), round(sum(obligation)/1e9,2) FROM {q}""")
    show("set_aside_source ($B, %)", f"""
      SELECT set_aside_source, round(sum(obligation)/1e9,1) AS b,
        round(100*sum(obligation)/sum(sum(obligation)) OVER (),1) AS pct
      FROM {q} GROUP BY 1 ORDER BY 2 DESC""")
    show("top 25 parents ($B), check for split names", f"""
      SELECT recipient_parent_name, round(sum(obligation)/1e9,1) AS b
      FROM {q} GROUP BY 1 ORDER BY 2 DESC LIMIT 25""")
