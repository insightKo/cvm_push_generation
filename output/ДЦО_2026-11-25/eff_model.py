# ДЦО 25.11 — расчёт эффекта прошлых ДЦО по ячейкам клиентов (данные eff_pull.py, контейнер cvm-api на ru, /tmp/dco2511).
# Вне оценки: фрод и клиенты с > 5 чеками в день в окне (правило отчёта эффекта 23.10). Выбросы: сумма выше 99,9-го процентиля
# даты — обрезается до него (ЦГ и КГ одинаково). Поправка на «до» (CUPED): Y − b1·(ТО 28 дн. − ср.) − b2·(ТО тот же день недели − ср.),
# коэффициенты по дате на всех клиентах (группа случайна — оценка без смещения, ошибка меньше).
# Эффект ячейки = Σ по акциям n_ЦГ·(ср. ЦГ − ср. КГ) / Σ n_ЦГ (КГ сравнивается только со своей акцией), ошибка — сумма дисперсий.
# Наружу — только агрегаты ячеек.
import duckdb, math, sys, io
W = "/tmp/dco2511"
con = duckdb.connect(f"{W}/eff.duckdb")
con.execute("SET memory_limit='3GB'; SET threads=2")
COLS = ("{'id_promo':'INTEGER','id_contact':'INTEGER','cg':'TINYINT','fraud':'TINYINT','to_d':'DOUBLE','to_d1':'DOUBLE',"
        "'buy_d':'TINYINT','to_post':'DOUBLE','to_pre':'DOUBLE','days_pre':'INTEGER','rec_pre':'INTEGER','to_wd':'DOUBLE','maxn':'INTEGER'}")
con.execute(f"""CREATE OR REPLACE TABLE raw AS
  SELECT *, CASE WHEN id_promo <= 101496 THEN '30.10' WHEN id_promo <= 101522 THEN '11.11' ELSE '18.11' END AS dt
  FROM read_csv('{W}/eff_*.csv', header=false, columns={COLS})""")
con.execute("CREATE OR REPLACE TABLE pa (id_promo INT, typ VARCHAR, nf INT, name VARCHAR)")
con.executemany("INSERT INTO pa VALUES (?, ?, ?, ?)",
                [(int(a), b, int(c), d) for a, b, c, d in (l.split("\t") for l in PROMO_ATTR.strip().splitlines())])
print("строк", con.execute("SELECT dt, count(*), sum(cg), sum(fraud), sum(CASE WHEN maxn > 5 THEN 1 ELSE 0 END) FROM raw GROUP BY dt ORDER BY dt").fetchall())

# сегмент ЖЦ и кластер — текущие (снимок конструктора, присвоение кластеров); для анализа прошлых дат — приближение
import json
snap = json.load(open("/srv/cvm_api/data/contact_bi/current.json"))["file"]
con.execute(f"ATTACH '/srv/cvm_api/data/contact_bi/{snap}' AS s (READ_ONLY)")
con.execute("CREATE OR REPLACE TABLE seg AS SELECT (ckey & 4294967295)::INT AS id_contact, k_segment AS seg FROM s.c WHERE org = 1")
has_cl = con.execute(f"SELECT count(*) FROM glob('{W}/aud.duckdb')").fetchone()[0] > 0     # кластеры — из aud25.py (таблица cl)
if has_cl:
    con.execute(f"ATTACH '{W}/aud.duckdb' AS q (READ_ONLY)")
    con.execute("CREATE OR REPLACE TABLE clt AS SELECT id_contact, cl FROM q.cl")
else:
    con.execute("CREATE OR REPLACE TABLE clt (id_contact INT, cl INT)")

con.execute("""CREATE OR REPLACE TABLE b AS
  WITH q AS (SELECT dt, quantile_cont(to_d, 0.999) AS qd, quantile_cont(to_post, 0.999) AS qp,
                    quantile_cont(to_pre, 0.999) AS qr, quantile_cont(to_wd, 0.999) AS qw FROM raw GROUP BY dt)
  SELECT r.*, least(r.to_d, q.qd) AS y, least(r.to_d, q.qd) + least(r.to_post, q.qp) AS y4,
         least(r.to_pre, q.qr) AS x1, least(r.to_wd, q.qw) AS x2
  FROM raw r JOIN q USING (dt) WHERE r.fraud = 0 AND r.maxn <= 5""")
# CUPED: МНК по дате на двух ковариатах
for dt, in con.execute("SELECT DISTINCT dt FROM b").fetchall():
    for yv in ("y", "y4"):
        m = con.execute(f"""SELECT avg(x1), avg(x2), avg({yv}), var_pop(x1), covar_pop(x1, x2), var_pop(x2),
                                   covar_pop(x1, {yv}), covar_pop(x2, {yv}) FROM b WHERE dt = '{dt}'""").fetchone()
        det = m[3] * m[5] - m[4] * m[4]                                  # 2×2 по Крамеру (numpy в контейнере нет)
        b1, b2 = (m[6] * m[5] - m[4] * m[7]) / det, (m[3] * m[7] - m[4] * m[6]) / det
        con.execute(f"UPDATE b SET {yv} = {yv} - {b1} * (x1 - {m[0]}) - {b2} * (x2 - {m[1]}) WHERE dt = '{dt}'")
        print("CUPED", dt, yv, round(b1, 4), round(b2, 4), flush=True)

con.execute("""CREATE OR REPLACE TABLE f AS
  SELECT b.*, pa.typ, pa.nf, coalesce(seg.seg, 0) AS seg, coalesce(clt.cl, 0) AS cl,
    CASE WHEN days_pre = 0 THEN '0' WHEN days_pre <= 2 THEN '01-02' WHEN days_pre <= 4 THEN '03-04' WHEN days_pre <= 7 THEN '05-07'
         WHEN days_pre <= 11 THEN '08-11' WHEN days_pre <= 16 THEN '12-16' ELSE '17+' END AS fq,
    CASE WHEN rec_pre IS NULL THEN '>28' WHEN rec_pre = 1 THEN '01' WHEN rec_pre <= 3 THEN '02-03' WHEN rec_pre <= 7 THEN '04-07'
         WHEN rec_pre <= 14 THEN '08-14' ELSE '15-28' END AS rc,
    CASE WHEN days_pre = 0 THEN 'нет покупок 28д' WHEN rec_pre > 28.0 / days_pre * 1.5 THEN 'пора (давно не был)'
         WHEN rec_pre >= 28.0 / days_pre THEN 'в срок' ELSE 'только был' END AS due,
    ntile(5) OVER (PARTITION BY dt ORDER BY x1) AS sp
  FROM b JOIN pa USING (id_promo) LEFT JOIN seg USING (id_contact) LEFT JOIN clt USING (id_contact)""")


def cell(dim, where="1=1", label=None):
    rows = con.execute(f"""
      WITH g AS (SELECT {dim} AS k, id_promo, cg, count(*) AS n, avg(y) AS my, var_samp(y) AS vy, avg(y4) AS m4, var_samp(y4) AS v4,
                        avg(buy_d) AS mb FROM f WHERE {where} GROUP BY ALL),
           p AS (SELECT c.k, c.id_promo, c.n AS nc, k.n AS nk, c.my - k.my AS d, c.vy / c.n + k.vy / k.n AS v,
                        c.m4 - k.m4 AS d4, c.v4 / c.n + k.v4 / k.n AS vv4, c.mb - k.mb AS db
                 FROM g c JOIN g k ON k.k = c.k AND k.id_promo = c.id_promo AND c.cg = 0 AND k.cg = 1 WHERE k.n >= 2 AND c.n >= 2)
      SELECT k, sum(nc), sum(nk), sum(nc * d) / sum(nc), sqrt(sum(nc * nc * v)) / sum(nc),
             sum(nc * d4) / sum(nc), sqrt(sum(nc * nc * vv4)) / sum(nc), sum(nc * db) / sum(nc) * 100
      FROM p GROUP BY k ORDER BY k""").fetchall()
    print(f"\n## {label or dim}   [ЦГ, КГ, эффект дня ₽/кл ± ош., z, итого дня млн ₽ | 4 дня ₽/кл ± ош., z, млн ₽ | +п.п. купивших]")
    for k, nc, nk, d, se, d4, se4, db in rows:
        print(f"{str(k):22s} {nc:9d} {nk:7d} | {d:7.2f} ± {se:5.2f} z={d / se if se else 0:5.2f} {d * nc / 1e6:7.2f} | "
              f"{d4:7.2f} ± {se4:5.2f} z={d4 / se4 if se4 else 0:5.2f} {d4 * nc / 1e6:7.2f} | {db:5.2f}", flush=True)


cell("dt", label="дата рассылки")
cell("'все'", label="все три даты")
cell("fq", label="дней с покупкой за 28 дн. до рассылки")
cell("rc", label="дней с последней покупки")
cell("due", label="ритм: давность против обычного интервала")
cell("sp", label="квинтиль ТО за 28 дн. (1 — меньше)")
cell("seg", label="сегмент ЖЦ (текущий)")
cell("cl", label="кластер (текущее присвоение)")
cell("typ || '/' || nf", label="тип ДЦО (T — скидка, C — на второй) / нон-фуд")
cell("fq || ' × ' || due", label="частота × ритм")
cell("dt || ' ' || due", label="дата × ритм")
cell("dt || ' ' || fq", label="дата × частота")
print("DONE", flush=True)
