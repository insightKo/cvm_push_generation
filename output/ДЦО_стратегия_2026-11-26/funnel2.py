# ДЦО 11.11 и 18.11: воронка «в списке → ушло → доставлено → переход» и эффект на товар, категорию, визит, ТО — на клиента списка (ITT)
# и на доставленного (ITT ÷ доля доставленных в ЦГ, по каждой акции; у КГ доставок нет). Отношение клиента к товару — за 28 дн. до пуша.
# Только чтение: eff.duckdb (список, ЦГ/КГ, ТО с CUPED), deliv_*.csv, prod_*.csv. Наружу — только агрегаты.
import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute("""CREATE TEMP TABLE dv AS SELECT * FROM read_csv('/tmp/dco2511/deliv_*.csv', header=false,
   columns={'id_promo':'INT','id_contact':'INT','sent':'INT','deliv':'INT','click':'INT','err':'INT'})""")
con.execute("""CREATE TEMP TABLE pr AS SELECT * FROM read_csv('/tmp/dco2511/prod_*.csv', header=false,
   columns={'id_promo':'INT','id_contact':'INT','p_pre':'INT','p_post':'INT','p_sum':'DOUBLE','c_pre':'INT','c_post':'INT','c_sum':'DOUBLE'})""")
con.execute("CREATE TEMP TABLE hascat AS SELECT id_promo, max(c_pre + c_post) > 0 AS hc FROM pr GROUP BY id_promo")
con.execute("""CREATE TEMP TABLE g AS SELECT f.id_promo, f.id_contact, f.cg, f.dt, f.y4, f.y, f.buy_d, f.due, f.cl, f.days_pre,
   coalesce(dv.sent,0) sent, coalesce(dv.deliv,0) deliv, coalesce(dv.click,0) click,
   coalesce(pr.p_pre,0) p_pre, coalesce(pr.p_post,0) p_post, coalesce(pr.p_sum,0) p_sum, coalesce(pr.c_pre,0) c_pre, coalesce(pr.c_post,0) c_post,
   CASE WHEN NOT coalesce(h.hc, false) THEN 'x нет категории' WHEN coalesce(pr.p_pre,0) > 0 THEN 'a брал этот товар'
        WHEN coalesce(pr.c_pre,0) > 0 THEN 'b брал категорию, не этот товар' ELSE 'c категорию не брал' END AS rel
   FROM f LEFT JOIN dv USING (id_promo, id_contact) LEFT JOIN pr USING (id_promo, id_contact) LEFT JOIN hascat h USING (id_promo)
   WHERE f.dt IN ('11.11', '18.11')""")
print("КГ с отправкой (должно быть ~0):", con.execute("SELECT dt, sum(sent), count(*) FROM g WHERE cg=1 GROUP BY dt").fetchall())
print("ЦГ: клиентов, ушло %, доставлено %, переход %:")
for r in con.execute("""SELECT dt, count(*), round(100*avg(sent),1), round(100*avg(deliv),1), round(100*avg(click),2) FROM g WHERE cg=0 GROUP BY dt ORDER BY dt""").fetchall(): print("  ", r)
print("акций без категории CVM:", con.execute("SELECT count(*) FILTER (WHERE NOT hc), count(*) FROM hascat").fetchall())

M = [("bp", "(p_post > 0)::INT", 100), ("bc", "(c_post > 0)::INT", 100), ("v", "buy_d", 100), ("t4", "y4", 1)]
def cell(dim, where="1=1", label=None, minn=5000):
    sel = ", ".join(f"avg({e}) m_{k}, var_samp({e}) v_{k}" for k, e, _ in M)
    rows = con.execute(f"""
      WITH h AS (SELECT {dim} AS k, id_promo, cg, count(*) n, avg(deliv) dl, {sel} FROM g WHERE {where} GROUP BY ALL),
           p AS (SELECT c.k, c.id_promo, c.n nc, c.dl, {", ".join(f"c.m_{k} - k.m_{k} d_{k}, c.v_{k}/c.n + k.v_{k}/k.n s_{k}" for k,_,_ in M)}
                 FROM h c JOIN h k ON k.k = c.k AND k.id_promo = c.id_promo AND c.cg = 0 AND k.cg = 1 WHERE k.n >= 2 AND c.n >= 2)
      SELECT k, sum(nc), sum(nc*dl)/sum(nc), {", ".join(f"sum(nc*d_{k})/sum(nc), sqrt(sum(nc*nc*s_{k}))/sum(nc)" for k,_,_ in M)}
      FROM p GROUP BY k HAVING sum(nc) >= {minn} ORDER BY k""").fetchall()
    print(f"\n## {label or dim}\n   [ЦГ | доставлено % | на клиента списка: купили товар п.п. | категорию п.п. | пришли в день пуша п.п. | ТО 4 дня ₽ || на доставленного: товар п.п. | ТО 4 дня ₽]")
    for r in rows:
        k, nc, dl = r[0], r[1], r[2]; v = r[3:]
        f = lambda i, sc: f"{v[2*i]*sc:6.2f} ± {v[2*i+1]*sc:4.2f}"
        dd = max(dl, 1e-9)
        print(f"{str(k)[:34]:34s} {nc:8d} {100*dl:5.1f} | {f(0,100)} | {f(1,100)} | {f(2,100)} | {f(3,1)} || "
              f"{v[0]*100/dd:6.2f} ± {v[1]*100/dd:4.2f} | {v[6]/dd:7.1f} ± {v[7]/dd:5.1f}", flush=True)

cell("dt", label="по датам")
cell("'обе даты'", label="обе даты вместе")
cell("rel", label="отношение клиента к товару (28 дн. до пуша), обе даты")
cell("dt || ' ' || rel", label="дата × отношение к товару")
cell("CASE WHEN days_pre=0 THEN '0 без покупок 28д' WHEN days_pre<=4 THEN '1 редко (1–4 дн.)' WHEN days_pre<=11 THEN '2 средне (5–11)' ELSE '3 часто (12+)' END || ' ' || rel",
     where="dt='18.11'", label="18.11: частота покупок × отношение к товару")
cell("due || ' ' || rel", where="dt='18.11'", label="18.11: ритм × отношение к товару")
print("DONE")
