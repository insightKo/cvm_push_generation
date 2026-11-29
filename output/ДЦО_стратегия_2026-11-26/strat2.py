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
con.execute("""CREATE TEMP TABLE g2 AS SELECT g.*, CASE WHEN days_pre = 0 THEN 0 ELSE ntile(5) OVER (PARTITION BY dt, days_pre > 0 ORDER BY x1 / nullif(days_pre,0)) END AS tq,
  CASE WHEN days_pre = 0 THEN 0 ELSE ntile(5) OVER (PARTITION BY dt, days_pre > 0 ORDER BY x1) END AS sq FROM g""")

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
    print(f"\n## {label or dim}   [ЦГ 3 даты, КГ | день ₽/кл ± ош., z | 4 дня ₽/кл ± ош., z, млн ₽ | +п.п. купивших в день]")
    for k, nc, nk, d, se, d4, se4, db in rows:
        print(f"{str(k):34s} {nc:8d} {nk:6d} | {d:6.2f} ± {se:5.2f} z={d / se if se else 0:5.2f} | "
              f"{d4:7.2f} ± {se4:5.2f} z={d4 / se4 if se4 else 0:5.2f} {d4 * nc / 1e6:6.2f} | {db:5.2f}", flush=True)

print("квинтили ТО на день покупки (x1/дней с покупкой), границы, ₽:",
      con.execute("SELECT tq, round(min(x1/days_pre)), round(max(x1/days_pre)), round(avg(days_pre),1) FROM g2 WHERE days_pre>0 AND dt='18.11' GROUP BY tq ORDER BY tq").fetchall())
print("кл5: ср. ТО на день покупки, дней с покупкой:", con.execute("SELECT round(avg(x1/days_pre)), round(avg(days_pre),1), round(median(28.0/days_pre),1) FROM g2 WHERE days_pre>0 AND cl=5 AND dt='18.11'").fetchall(),
      " прочие:", con.execute("SELECT round(avg(x1/days_pre)), round(avg(days_pre),1), round(median(28.0/days_pre),1) FROM g2 WHERE days_pre>0 AND cl<>5 AND dt='18.11'").fetchall())
cell("c5 || ' ' || gw", label="кластер 5 / прочие × положение в ритме")
cell("'ТО на визит q' || tq || ' ' || gw", where="tq > 0", label="квинтиль ТО на день покупки × положение в ритме (все кластеры)")
cell("'ТО на визит q' || tq || ' ' || gw", where="tq > 0 AND cl <> 5", label="то же без кластера 5")
cell("dt || ' ' || gw", where="cl = 5", label="кластер 5: дата × положение в ритме")
cell("typ || '/' || nf", where="cl = 5", label="кластер 5 × тип ДЦО")
cell("c5 || ' ' || CASE WHEN pct < 20 THEN 'a <20%' WHEN pct < 30 THEN 'b 20–29%' WHEN pct < 50 THEN 'c 30–49%' ELSE 'd 50%+' END", where="gw = 'c −1…+3 (окно)'", label="в окне ритма × глубина скидки")
# сколько клиентов в окне ритма в среду и сколько попадёт в окно за ср–вс (до 4 дн. сдвига), снимок 18.11, ЦГ+КГ
print("\nДоля по положению в ритме на 18.11 (все клиенты списков), кл5 / прочие:")
for r in con.execute("""SELECT c5, gw, count(*), round(100.0*count(*)/sum(count(*)) over (partition by c5),1) FROM g2 WHERE dt='18.11' GROUP BY ALL ORDER BY 1,2""").fetchall():
    print("  ", r)
print("Можно поймать в окне −1…+3 за ср–вс (давность − интервал от −5 до +3 в среду), %:",
      con.execute("""SELECT c5, round(100.0*avg(CASE WHEN days_pre>0 AND rec_pre-28.0/days_pre >= -5 AND rec_pre-28.0/days_pre < 3 THEN 1 ELSE 0 END),1),
                     round(100.0*avg(CASE WHEN days_pre>0 AND rec_pre-28.0/days_pre >= -1 AND rec_pre-28.0/days_pre < 3 THEN 1 ELSE 0 END),1)
                     FROM g2 WHERE dt='18.11' GROUP BY c5""").fetchall())
print("Интервал между покупками (28/дней с покупкой), кл5 / прочие, доли:")
for r in con.execute("""SELECT c5, CASE WHEN 28.0/days_pre <= 2 THEN 'a ≤2 дн' WHEN 28.0/days_pre <= 4 THEN 'b 2–4' WHEN 28.0/days_pre <= 7 THEN 'c 4–7'
       WHEN 28.0/days_pre <= 14 THEN 'd 7–14' ELSE 'e >14' END, round(100.0*count(*)/sum(count(*)) over (partition by c5),1)
       FROM g2 WHERE dt='18.11' AND days_pre>0 GROUP BY ALL ORDER BY 1,2""").fetchall():
    print("  ", r)
print("DONE")
