# Охват базы рассылки ДЦО «своими» товарами ДЦО (25.11) — только агрегаты.
import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='2GB'; SET threads=2")
con.execute("CREATE TEMP TABLE b AS SELECT DISTINCT id_contact, cl FROM f WHERE dt='18.11'")
con.execute("CREATE TEMP TABLE cv AS SELECT * FROM read_csv('/tmp/dco2511/cover25.csv', header=false, columns={'id_contact':'INT','n':'INT','ch':'INT'})")
print("база рассылки 18.11 (без фрода и >5 чеков/день):", con.execute("SELECT count(*) FROM b").fetchone()[0])
print("товаров ДЦО из своих покупок за 6 нед.: 0 / 1–2 / 3–5 / 6–10 / 11+ (клиентов, %)")
for r in con.execute("""SELECT CASE WHEN n IS NULL THEN 'a 0' WHEN n<=2 THEN 'b 1–2' WHEN n<=5 THEN 'c 3–5' WHEN n<=10 THEN 'd 6–10' ELSE 'e 11+' END k,
   count(*), round(100.0*count(*)/sum(count(*)) over (),1) FROM b LEFT JOIN cv USING (id_contact) GROUP BY 1 ORDER BY 1""").fetchall(): print("  ", r)
print("медиана товаров ДЦО у покупавших:", con.execute("SELECT median(n), avg(n) FROM b JOIN cv USING (id_contact)").fetchall())
print("по кластерам: доля с 3+ своими товарами ДЦО, %")
print(con.execute("SELECT cl, count(*), round(100*avg(CASE WHEN coalesce(n,0)>=3 THEN 1 ELSE 0 END),1) FROM b LEFT JOIN cv USING (id_contact) GROUP BY cl ORDER BY cl").fetchall())
