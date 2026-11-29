# Базовые доли покупки товара (КГ), разброс эффекта на товар по акциям, нажавшие/доставленные (описательно). Только чтение, наружу агрегаты.
import duckdb, math
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute("""CREATE TEMP TABLE dv AS SELECT * FROM read_csv('/tmp/dco2511/deliv_*.csv', header=false,
   columns={'id_promo':'INT','id_contact':'INT','sent':'INT','deliv':'INT','click':'INT','err':'INT'})""")
con.execute("""CREATE TEMP TABLE pr AS SELECT * FROM read_csv('/tmp/dco2511/prod_*.csv', header=false,
   columns={'id_promo':'INT','id_contact':'INT','p_pre':'INT','p_post':'INT','p_sum':'DOUBLE','c_pre':'INT','c_post':'INT','c_sum':'DOUBLE'})""")
con.execute("""CREATE TEMP TABLE g AS SELECT f.id_promo, f.cg, f.dt, f.y4, f.buy_d, coalesce(dv.deliv,0) deliv, coalesce(dv.click,0) click,
   (coalesce(pr.p_post,0) > 0)::INT bp, (coalesce(pr.c_post,0) > 0)::INT bc, coalesce(pr.p_pre,0) > 0 AS had_p, coalesce(pr.c_pre,0) > 0 AS had_c
   FROM f LEFT JOIN dv USING (id_promo, id_contact) LEFT JOIN pr USING (id_promo, id_contact) WHERE f.dt IN ('11.11','18.11')""")
print("Доля купивших товар акции за 4 дня в КГ, %: все / брал товар / брал категорию не товар / не брал категорию")
print(con.execute("""SELECT round(100*avg(bp),2), round(100*avg(bp) FILTER (WHERE had_p),2), round(100*avg(bp) FILTER (WHERE had_c AND NOT had_p),2),
   round(100*avg(bp) FILTER (WHERE NOT had_c),2), round(100*avg(bc),2) FROM g WHERE cg=1""").fetchall(), "(последнее — категорию)")
print("Описательно, ЦГ: купили товар %, пришли в день пуша %, ТО 4 дня ₽ — нажали / доставлено без нажатия / не доставлено; КГ:")
for r in con.execute("""SELECT CASE WHEN cg=1 THEN 'КГ' WHEN click=1 THEN 'нажали' WHEN deliv=1 THEN 'доставлено, не нажали' ELSE 'не доставлено' END k,
   count(*), round(100*avg(bp),2), round(100*avg(buy_d),1), round(avg(y4)) FROM g GROUP BY 1 ORDER BY 1""").fetchall(): print("  ", r)
rows = con.execute("""WITH h AS (SELECT id_promo, cg, count(*) n, avg(bp) m, var_samp(bp) v, avg(deliv) dl FROM g GROUP BY ALL)
   SELECT c.id_promo, c.n, c.dl, c.m - k.m, sqrt(c.v/c.n + k.v/k.n), k.m FROM h c JOIN h k ON k.id_promo=c.id_promo AND c.cg=0 AND k.cg=1""").fetchall()
w = [1/r[4]**2 for r in rows if r[4] > 0]; d = [r[3] for r in rows if r[4] > 0]
m = sum(a*b for a, b in zip(w, d))/sum(w); q = sum(a*(b-m)**2 for a, b in zip(w, d))
print(f"Эффект на покупку товара по {len(d)} акциям: среднее {100*m:.3f} п.п., Q={q:.1f} при df={len(d)-1} (Q≈df — разницы между акциями нет)")
top = sorted(rows, key=lambda r: -(r[3]/r[4] if r[4] else 0))[:5]
print("Лучшие по z:", [(r[0], round(100*r[3],2), round(100*r[4],2), round(100*r[5],2)) for r in top])
print("DONE")
