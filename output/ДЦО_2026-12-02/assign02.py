# ДЦО ср 02.12.2026 «свой товар ДЦО» — подбор набора акций и раздача (duckdb в контейнере cvm-api, файлы клиентов на ru, /tmp/dco0212).
# Акция = товар с условием (код GOLD × механика × скидка); одинаковое условие в ЦФО и СЗФО — одна акция, разное — две.
# Клиент «свой» для акции: покупал товар за 6 недель (buy.csv) и акция действует в округе его любимого магазина (base.csv).
# 1) Набор: жадно — каждая следующая акция та, что добавляет больше всего ещё не охваченных клиентов (до MAXN), кривая охвата.
# 2) Раздача для первых N акций набора: клиенту — акция его самого частого товара (чеков за 6 нед.), при равенстве — глубже скидка
#    (на второй — половина), затем свежее покупка, затем акция раньше в наборе. Клиент без своего товара в наборе пуш не получает.
# Вход: CAND (cand02f.tsv base64, вшивается), MODE = "greedy" | "assign", N. Выход: order.csv, curve.txt; dist.csv (u, id_contact), units.tsv.
import sys, io, csv, time, base64, pathlib, duckdb
t0 = time.time(); W = pathlib.Path("/tmp/dco0212")
CAND = ""      # cand02f.tsv base64
MODE, N, MAXN = "greedy", 0, 200
con = duckdb.connect(str(W / "a.duckdb"))
con.execute("SET memory_limit='4GB'; SET threads=3")
rows = list(csv.DictReader(io.StringIO(base64.b64decode(CAND).decode("utf-8")), delimiter="\t"))
if MODE == "greedy":
    con.execute(f"CREATE OR REPLACE TABLE e AS SELECT * FROM read_csv('{W}/base.csv', header=false, columns={{'id_contact':'INTEGER','d':'VARCHAR'}})")
    con.execute(f"CREATE OR REPLACE TABLE g AS SELECT * FROM read_csv('{W}/gold.csv', header=false, columns={{'gold':'VARCHAR','id_product':'BIGINT'}})")
    con.execute(f"""CREATE OR REPLACE TABLE b AS SELECT * FROM read_csv('{W}/buy.csv', header=false,
                    columns={{'id_contact':'INTEGER','id_product':'BIGINT','checks':'INTEGER','last_data':'DATE'}})""")
    con.execute("CREATE OR REPLACE TABLE c (sku VARCHAR, d VARCHAR, typ VARCHAR, mech VARCHAR, n1 VARCHAR, disc INTEGER, e VARCHAR, cat INTEGER, nf INTEGER)")
    con.executemany("INSERT INTO c VALUES (?,?,?,?,?,?,?,?,?)",
                    [(r["sku"], r["d"], r["typ"], r["mech"], r["n1"], int(r["disc"]) if r["disc"] else None, r["e"], int(r["cat"]), int(r["nf"])) for r in rows])
    # акции: условие товара; разные условия в округах — разные акции
    con.execute("""CREATE OR REPLACE TABLE units AS
        SELECT row_number() OVER (ORDER BY sku, typ, mech, disc) AS u, sku, typ, mech, disc, min(e) AS e, string_agg(d, ',' ORDER BY d) AS ds,
               any_value(cat) AS cat, any_value(nf) AS nf
        FROM c GROUP BY sku, typ, mech, disc""")
    con.execute("CREATE OR REPLACE TABLE cu AS SELECT u.u, c.d, g.id_product FROM units u JOIN c USING (sku, typ, mech, disc) JOIN g ON g.gold = c.sku")
    con.execute("""CREATE OR REPLACE TABLE bp AS
        SELECT b.id_contact, cu.u, b.checks, b.last_data
        FROM b JOIN e ON e.id_contact = b.id_contact JOIN cu ON cu.id_product = b.id_product AND cu.d = e.d""")
    nb = con.execute("SELECT count(*) FROM e").fetchone()[0]
    print("база", nb, "акций-кандидатов", con.execute("SELECT count(*) FROM units").fetchone()[0],
          "пар клиент×акция", con.execute("SELECT count(*), count(DISTINCT id_contact) FROM bp").fetchone(), round(time.time() - t0), flush=True)
    con.execute("CREATE OR REPLACE TEMP TABLE w AS SELECT id_contact, u FROM bp")
    order, cov = [], 0
    with open(W / "curve.txt", "w") as fc:
        for k in range(1, MAXN + 1):
            r = con.execute("SELECT u, count(*) n FROM w GROUP BY u ORDER BY n DESC, u LIMIT 1").fetchone()
            if not r: break
            u, n = r; cov += n; order.append((k, u, n, cov))
            con.execute(f"DELETE FROM w WHERE id_contact IN (SELECT id_contact FROM w WHERE u = {u})")
            fc.write(f"{k}\t{u}\t{n}\t{cov}\t{cov / nb * 100:.1f}\n")
            if k in (5, 10, 20, 30, 40, 50, 60, 70, 80, 100, 120, 150, 200):
                print("акций", k, "охват", cov, f"{cov / nb * 100:.1f}%", "последняя добавила", n, round(time.time() - t0), flush=True)
    con.execute("CREATE OR REPLACE TABLE ord (k INTEGER, u INTEGER, n INTEGER, cov INTEGER)")
    con.executemany("INSERT INTO ord VALUES (?,?,?,?)", order)
    allc = con.execute("SELECT count(DISTINCT id_contact) FROM bp").fetchone()[0]
    print("с любым своим товаром ДЦО (все кандидаты)", allc, f"{allc / nb * 100:.1f}%", flush=True)
else:
    nb = con.execute("SELECT count(*) FROM e").fetchone()[0]
    con.execute(f"""CREATE OR REPLACE TABLE pick AS
        SELECT bp.id_contact, bp.u, o.k
        FROM bp JOIN ord o ON o.u = bp.u AND o.k <= {N}
        JOIN units x ON x.u = bp.u
        QUALIFY row_number() OVER (PARTITION BY bp.id_contact
                 ORDER BY bp.checks DESC, CASE WHEN x.typ = 'C' THEN x.disc / 2.0 ELSE x.disc END DESC, bp.last_data DESC, o.k) = 1""")
    con.execute(f"COPY (SELECT u, id_contact FROM pick ORDER BY u, id_contact) TO '{W}/dist.csv' (HEADER false)")
    tot = con.execute("SELECT count(*), count(DISTINCT id_contact) FROM pick").fetchone()
    print("акций", N, "клиентов", tot, f"{tot[0] / nb * 100:.1f}% базы", flush=True)
    res = con.execute("""
        SELECT o.k, x.u, x.sku, x.typ, x.mech, x.disc, x.e, x.ds, x.cat, x.nf, o.n AS greedy_n, count(p.id_contact) AS n,
               round(avg(bp.checks), 2) AS avg_checks, round(avg((bp.checks >= 2)::INT) * 100, 1) AS pct2
        FROM ord o JOIN units x ON x.u = o.u
        LEFT JOIN pick p ON p.u = x.u
        LEFT JOIN bp ON bp.id_contact = p.id_contact AND bp.u = p.u
        WHERE o.k <= ? GROUP BY ALL ORDER BY o.k""", [N]).fetchall()
    with open(W / "units.tsv", "w") as fu:
        fu.write("k\tu\tsku\ttyp\tmech\tdisc\te\tds\tcat\tnf\tgreedy_n\tn\tavg_checks\tpct2\n")
        for r in res:
            fu.write("\t".join("" if v is None else str(v) for v in r) + "\n")
    print(open(W / "units.tsv").read(), flush=True)
    print("чеков своего товара у получателей:", con.execute("""SELECT round(avg(bp.checks), 2), median(bp.checks),
          round(avg((bp.checks >= 2)::INT) * 100, 1), round(avg((bp.checks >= 4)::INT) * 100, 1)
          FROM pick p JOIN bp USING (id_contact, u)""").fetchone(), flush=True)
print("DONE", round(time.time() - t0), flush=True)
