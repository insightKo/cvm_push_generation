import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute(r"""CREATE TEMP TABLE g AS SELECT f.*,
  CASE WHEN days_pre = 0 THEN 'z нет покупок 28д' ELSE
    CASE WHEN rec_pre - 28.0/days_pre < -3 THEN 'a ≤−3' WHEN rec_pre - 28.0/days_pre < -1 THEN 'b −3…−1'
         WHEN rec_pre - 28.0/days_pre < 3 THEN 'c −1…+3 (окно)' WHEN rec_pre - 28.0/days_pre < 7 THEN 'd +3…+7' ELSE 'e >+7' END END AS gw,
  CASE WHEN cl = 5 THEN 'кл5' ELSE 'прочие' END AS c5,
  try_cast(regexp_extract(pa.name, '-(\d+)%', 1) AS INT) AS pct
  FROM f JOIN pa USING (id_promo, typ, nf)""")
con.execute("""CREATE TEMP TABLE g2 AS SELECT g.*, CASE WHEN days_pre = 0 THEN 0 ELSE ntile(5) OVER (PARTITION BY dt, days_pre > 0 ORDER BY x1 / nullif(days_pre,0)) END AS tq FROM g""")

def cell(dim, where="1=1", label=None):
    rows = con.execute(f"""
      WITH h AS (SELECT {dim} AS k, id_promo, cg, count(*) AS n, avg(y) AS my, var_samp(y) AS vy, avg(y4) AS m4, var_samp(y4) AS v4,
                        avg(buy_d) AS mb FROM g2 WHERE {where} GROUP BY ALL),
           p AS (SELECT c.k, c.id_promo, c.n AS nc, k.n AS nk, c.my - k.my AS d, c.vy / c.n + k.vy / k.n AS v,
                        c.m4 - k.m4 AS d4, c.v4 / c.n + k.v4 / k.n AS vv4, c.mb - k.mb AS db
                 FROM h c JOIN h k ON k.k = c.k AND k.id_promo = c.id_promo AND c.cg = 0 AND k.cg = 1 WHERE k.n >= 2 AND c.n >= 2)
      SELECT k, sum(nc), sum(nk), sum(nc * d) / sum(nc), sqrt(sum(nc * nc * v)) / sum(nc),
             sum(nc * d4) / sum(nc), sqrt(sum(nc * nc * vv4)) / sum(nc), sum(nc * db) / sum(nc) * 100
      FROM p GROUP BY k ORDER BY k""").fetchall()
    print(f"\n## {label or dim}   [ЦГ, КГ | день ₽/кл ± ош., z | 4 дня ₽/кл ± ош., z, млн ₽ | +п.п. купивших в день]")
    for k, nc, nk, d, se, d4, se4, db in rows:
        print(f"{str(k):34s} {nc:8d} {nk:6d} | {d:6.2f} ± {se:5.2f} z={d / se if se else 0:5.2f} | "
              f"{d4:7.2f} ± {se4:5.2f} z={d4 / se4 if se4 else 0:5.2f} {d4 * nc / 1e6:6.2f} | {db:5.2f}", flush=True)

cell("dt", where="c5='прочие' AND gw='c −1…+3 (окно)' AND pct BETWEEN 20 AND 29", label="прочие, окно ритма, скидка 20–29%: по датам")
cell("dt", where="c5='прочие' AND gw='c −1…+3 (окно)'", label="прочие, окно ритма: по датам")
cell("dt", where="c5='прочие' AND tq=1 AND gw='c −1…+3 (окно)'", label="прочие, ТО на визит q1, окно: по датам")
cell("dt", where="c5='кл5' AND typ='C'", label="кл5, «на второй»: по датам")
cell("dt", where="c5='кл5'", label="кл5 весь: по датам")
cell("c5 || ' ' || CASE WHEN pct < 30 THEN 'a <30%' ELSE 'b 30%+' END || ' ' || typ", where="nf = 0", label="еда: глубина × тип (T скидка / C на второй)")
print("\nДоля по положению в ритме на 18.11 (все клиенты списков, %):")
for r in con.execute("""SELECT c5, gw, count(*) AS n FROM g2 WHERE dt='18.11' GROUP BY c5, gw ORDER BY 1,2""").fetchall():
    print("  ", r)
print("Можно поймать в окне −1…+3 за ср–вс (в среду давность − интервал от −5 до +3), %; уже в окне в среду, %:")
for r in con.execute("""SELECT c5, round(100.0*avg(CASE WHEN days_pre>0 AND rec_pre-28.0/days_pre >= -5 AND rec_pre-28.0/days_pre < 3 THEN 1 ELSE 0 END),1),
                     round(100.0*avg(CASE WHEN days_pre>0 AND rec_pre-28.0/days_pre >= -1 AND rec_pre-28.0/days_pre < 3 THEN 1 ELSE 0 END),1), count(*)
                     FROM g2 WHERE dt='18.11' GROUP BY c5""").fetchall():
    print("  ", r)
print("Интервал между покупками (28/дней с покупкой), %:")
for r in con.execute("""SELECT c5, CASE WHEN 28.0/days_pre <= 2 THEN 'a ≤2 дн' WHEN 28.0/days_pre <= 4 THEN 'b 2–4' WHEN 28.0/days_pre <= 7 THEN 'c 4–7'
       WHEN 28.0/days_pre <= 14 THEN 'd 7–14' ELSE 'e >14' END AS iv, count(*) FROM g2 WHERE dt='18.11' AND days_pre>0 GROUP BY 1, 2 ORDER BY 1,2""").fetchall():
    print("  ", r)
print("DONE")
