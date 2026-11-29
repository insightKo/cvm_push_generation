# Отложенная проверка: лучший кластер по двум датам -> эффект на третьей (4 дня, ТО до скидки). Только чтение.
import duckdb
con = duckdb.connect("/tmp/dco2511/eff.duckdb", read_only=True)
con.execute("SET memory_limit='3GB'; SET threads=2")
rows = con.execute("""
  WITH h AS (SELECT dt, cl, id_promo, cg, count(*) n, avg(y4) m4, var_samp(y4) v4 FROM f WHERE cl BETWEEN 1 AND 10 GROUP BY ALL),
       p AS (SELECT c.dt, c.cl, c.n nc, c.m4 - k.m4 d4, c.v4/c.n + k.v4/k.n vv4 FROM h c JOIN h k
             ON k.dt=c.dt AND k.cl=c.cl AND k.id_promo=c.id_promo AND c.cg=0 AND k.cg=1 WHERE k.n>=2 AND c.n>=2)
  SELECT dt, cl, sum(nc), sum(nc*d4)/sum(nc), sqrt(sum(nc*nc*vv4))/sum(nc) FROM p GROUP BY ALL ORDER BY dt, cl""").fetchall()
E = {(d, c): (n, e, s) for d, c, n, e, s in rows}
dates = sorted({d for d, *_ in rows})
for c in range(1, 11):
    print(c, " ".join(f"{d}: {E[(d,c)][1]:7.1f} ± {E[(d,c)][2]:5.1f}" for d in dates))
for hold in dates:
    train = [d for d in dates if d != hold]
    sc = {}
    for c in range(1, 11):
        w = [1 / E[(d, c)][2] ** 2 for d in train]
        sc[c] = sum(wi * E[(d, c)][1] for wi, d in zip(w, train)) / sum(w)
    best = max(sc, key=sc.get)
    print(f"отложена {hold}: лучший по {train} — кл.{best} ({sc[best]:.1f}); на {hold}: {E[(hold,best)][1]:.1f} ± {E[(hold,best)][2]:.1f}")
print("DONE")
