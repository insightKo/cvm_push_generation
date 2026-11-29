# ДЦО — доп. разрезы эффекта 30.10/11.11/18.11 для стратегии (только чтение /tmp/dco2511/eff.duckdb, таблица f из eff_model_run.py).
import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
print([r[0] for r in con.execute("show tables").fetchall()])
con.execute("""CREATE TEMP TABLE g AS SELECT f.*,
  CASE WHEN days_pre = 0 THEN 'z нет покупок 28д' ELSE
    CASE WHEN rec_pre - 28.0/days_pre <= -7 THEN 'a ≤−7' WHEN rec_pre - 28.0/days_pre <= -3 THEN 'b −7…−3'
         WHEN rec_pre - 28.0/days_pre <= -1 THEN 'c −3…−1' WHEN rec_pre - 28.0/days_pre < 0 THEN 'd −1…0'
         WHEN rec_pre - 28.0/days_pre < 1 THEN 'e 0…+1' WHEN rec_pre - 28.0/days_pre < 3 THEN 'f +1…+3'
         WHEN rec_pre - 28.0/days_pre < 7 THEN 'g +3…+7' ELSE 'h >+7' END END AS gap,
  CASE WHEN days_pre = 0 THEN 'z нет' ELSE
    CASE WHEN rec_pre*days_pre/28.0 < 0.5 THEN 'a <0,5' WHEN rec_pre*days_pre/28.0 < 0.75 THEN 'b 0,5–0,75'
         WHEN rec_pre*days_pre/28.0 < 1.0 THEN 'c 0,75–1' WHEN rec_pre*days_pre/28.0 < 1.25 THEN 'd 1–1,25'
         WHEN rec_pre*days_pre/28.0 <= 1.5 THEN 'e 1,25–1,5' WHEN rec_pre*days_pre/28.0 <= 2 THEN 'f 1,5–2'
         WHEN rec_pre*days_pre/28.0 <= 3 THEN 'g 2–3' ELSE 'h >3' END END AS ratio,
  try_cast(regexp_extract(pa.name, '-(\d+)%', 1) AS INT) AS pct
  FROM f JOIN pa USING (id_promo, typ, nf)""")
con.execute("""UPDATE g SET pct = NULL WHERE pct = 0""")

def cell(dim, where="1=1", label=None):
    rows = con.execute(f"""
      WITH g2 AS (SELECT {dim} AS k, id_promo, cg, count(*) AS n, avg(y) AS my, var_samp(y) AS vy, avg(y4) AS m4, var_samp(y4) AS v4,
                        avg(buy_d) AS mb FROM g WHERE {where} GROUP BY ALL),
           p AS (SELECT c.k, c.id_promo, c.n AS nc, k.n AS nk, c.my - k.my AS d, c.vy / c.n + k.vy / k.n AS v,
                        c.m4 - k.m4 AS d4, c.v4 / c.n + k.v4 / k.n AS vv4, c.mb - k.mb AS db
                 FROM g2 c JOIN g2 k ON k.k = c.k AND k.id_promo = c.id_promo AND c.cg = 0 AND k.cg = 1 WHERE k.n >= 2 AND c.n >= 2)
      SELECT k, sum(nc), sum(nk), sum(nc * d) / sum(nc), sqrt(sum(nc * nc * v)) / sum(nc),
             sum(nc * d4) / sum(nc), sqrt(sum(nc * nc * vv4)) / sum(nc), sum(nc * db) / sum(nc) * 100
      FROM p GROUP BY k ORDER BY k""").fetchall()
    print(f"\n## {label or dim}   [ЦГ 3 даты, КГ | день ₽/кл ± ош., z | 4 дня ₽/кл ± ош., z, млн ₽ | +п.п. купивших в день]")
    for k, nc, nk, d, se, d4, se4, db in rows:
        print(f"{str(k):34s} {nc:8d} {nk:6d} | {d:6.2f} ± {se:5.2f} z={d / se if se else 0:5.2f} | "
              f"{d4:7.2f} ± {se4:5.2f} z={d4 / se4 if se4 else 0:5.2f} {d4 * nc / 1e6:6.2f} | {db:5.2f}", flush=True)

cell("gap", label="дней после обычного интервала (давность − интервал; минус — визит ещё не подошёл)")
cell("ratio", label="давность ÷ обычный интервал")
cell("CASE WHEN pct IS NULL THEN 'нет %' WHEN pct < 20 THEN 'a <20%' WHEN pct < 30 THEN 'b 20–29%' WHEN pct < 50 THEN 'c 30–49%' ELSE 'd 50%+' END", label="глубина скидки товара пуша")
cell("CASE WHEN pct IS NULL THEN 'нет %' WHEN pct < 20 THEN 'a <20%' WHEN pct < 30 THEN 'b 20–29%' WHEN pct < 50 THEN 'c 30–49%' ELSE 'd 50%+' END", where="due = 'в срок'", label="в срок × глубина скидки")
cell("typ || '/' || nf", where="due = 'в срок'", label="в срок × тип ДЦО/нон-фуд")
cell("cl", where="due = 'в срок'", label="в срок × кластер")
cell("seg", where="due = 'в срок'", label="в срок × сегмент ЖЦ")
cell("due", where="cl = 5", label="кластер 5 × ритм")
cell("due", where="cl <> 5", label="без кластера 5 × ритм")
cell("sp", where="due = 'в срок'", label="в срок × квинтиль ТО 28 дн.")
print("DONE")
