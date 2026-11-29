# Эффект по каждой акции ДЦО 30.10/11.11/18.11 (агрегаты по акциям, клиентских данных наружу нет). Только чтение.
import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
rows = con.execute("""
  WITH h AS (SELECT id_promo, cg, count(*) n, avg(y) my, var_samp(y) vy, avg(y4) m4, var_samp(y4) v4, avg(buy_d) mb, var_samp(buy_d) vb,
                    avg(CASE WHEN due='только был' THEN 1 ELSE 0 END) sh_just, avg(days_pre) fq, avg(x1) to28
             FROM f GROUP BY id_promo, cg)
  SELECT c.id_promo, pa.name, pa.typ, pa.nf, c.n, k.n, round(c.m4 - k.m4, 1), round(sqrt(c.v4/c.n + k.v4/k.n), 1),
         round((c.mb - k.mb) * 100, 2), round(sqrt(c.vb/c.n + k.vb/k.n) * 100, 2), round(k.mb * 100, 1), round(c.fq, 1), round(c.to28)
  FROM h c JOIN h k ON k.id_promo = c.id_promo AND c.cg = 0 AND k.cg = 1 JOIN pa ON pa.id_promo = c.id_promo
  ORDER BY c.id_promo""").fetchall()
print("id\tname\ttyp\tnf\tn_cg\tn_kg\tto4\tse4\tvisit_pp\tse_pp\tvisit_kg_pct\tdays_pre\tto28")
for r in rows: print("\t".join(str(x) for x in r))
