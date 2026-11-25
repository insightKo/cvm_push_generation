# ДЦО 25.11: раздача пушей — каскад 18.11 (assign18.py) внутри кластера офлайна, клиент один раз; новое — кому слать решает
# деление по ритму покупок (cells25.json, выбрано по эффекту прошлых ДЦО 30.10, 11.11, 18.11 — eff_model.log):
#   ячейка = условие на признаки клиента из aud.duckdb (seg, days_pre, rec_pre, to_pre, d, cl); клиент без ячейки пуш не получает.
# Каскад товара (как 11.11 и 18.11): 1) покупал за 6 нед. категорию товара своего кластера (акция действует в его округе) —
#   от редкой в кластере к частой; 2) нет — товар из группы справочника CVM, где больше всего купленных за 6 нед. категорий;
#   3) нет — категория за 52 нед.; 4) остаток — товар кластера по умолчанию (еда, место 1); cells25.json "steps" может
#   ограничить шаги (например, без шага 4).
# Исключены: получатели пуша 25.11 «кофе с собой» 101573 (busy), без кластера. Файл (id_promo, id_contact) остаётся на ru.
import sys, csv, time, json, pathlib, collections, duckdb
sys.path.insert(0, "/srv/cvm_api")
from app.contact_bi_buy import Mask, push_mask
t0 = time.time(); W = pathlib.Path("/tmp/dco2511")
CFG = json.load(open(W / "cells25.json", encoding="utf-8"))
S = []
for r in csv.reader(open(W / "slots25.tsv", encoding="utf-8"), delimiter="\t"):
    if not r or r[0].startswith("#"): continue
    S.append(dict(cl=int(r[0]), b=int(r[1]), cat=int(r[2]), pc=int(r[3]), ps=int(r[4]), nf=int(r[5]), dflt=int(r[6])))
cg = {int(a): int(b) for a, b in csv.reader(open(W / "cat_grp.tsv"), delimiter="\t")}
con = duckdb.connect()
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute(f"ATTACH '{W}/aud.duckdb' AS q (READ_ONLY)")
cells = CFG["cells"]                                        # [{"name": ..., "where": "<условие duckdb>"}], порядок = приоритет
case = "CASE " + " ".join(f"WHEN ({c['where']}) THEN {i}" for i, c in enumerate(cells)) + " END"
con.execute(f"""CREATE TABLE e0 AS SELECT x.ckey, (x.ckey >> 32) * 4294967296 + (x.ckey & 4294967295) // 63 AS k,
               (x.ckey & 4294967295) % 63 AS sh, x.d, x.cl::INT AS cl, {case} AS cell, x.busy, 0::BIGINT AS p, 0::BIGINT AS q
               FROM q.e AS x""")
print("аудитория снимка (org 1, пуш и приложение, ЦФО/СЗФО)", con.execute(
    "SELECT count(*), count(*) FILTER (WHERE busy), count(*) FILTER (WHERE cl = 0), count(*) FILTER (WHERE cell IS NULL) FROM e0").fetchone(), flush=True)
con.execute("CREATE TABLE e AS SELECT * FROM e0 WHERE NOT busy AND cl BETWEEN 1 AND 10 AND cell IS NOT NULL")
for row in con.execute("SELECT cell, count(*) FROM e GROUP BY 1 ORDER BY 1").fetchall():
    print("ячейка", row[0], cells[row[0]]["name"], row[1], flush=True)
ok = collections.defaultdict(int)
for x in S:
    if x["pc"]: ok[(x["cl"], "ЦФО")] |= 1 << x["b"]
    if x["ps"]: ok[(x["cl"], "СЗФО")] |= 1 << x["b"]
con.execute("CREATE TABLE dm (cl INT, d VARCHAR, ok BIGINT)")
con.executemany("INSERT INTO dm VALUES (?, ?, ?)", [(c, d, v) for (c, d), v in ok.items()])


def mask(c, per):
    f = W / "masks" / f"t2_k{c}_{per}.bin"
    if not f.exists():
        print("нет маски", c, per, flush=True); return False
    push_mask(con, "_m", Mask.from_bytes(f.read_bytes()).as_dict()); return True


bycat = collections.defaultdict(list)
for x in S: bycat[x["cat"]].append((x["cl"], 1 << x["b"]))
con.execute("CREATE TABLE t (cl INT, bit BIGINT)")
for cat, lst in bycat.items():
    con.execute("DELETE FROM t"); con.executemany("INSERT INTO t VALUES (?, ?)", lst)
    for per, col in (("w6", "p"), ("w52", "q")):
        if mask(cat, per):
            con.execute(f"""UPDATE e SET {col} = e.{col} | t.bit FROM _m f, t
                            WHERE f.K = e.k AND ((f.M >> e.sh) & 1) = 1 AND t.cl = e.cl""")
con.execute("UPDATE e SET p = e.p & dm.ok, q = e.q & dm.ok FROM dm WHERE dm.cl = e.cl AND dm.d = e.d")
print("слоты загружены", round(time.time() - t0), flush=True)
R = []
for x in S:
    n = con.execute(f"SELECT count(*) FROM e WHERE cl = {x['cl']} AND (p >> {x['b']}) & 1 = 1").fetchone()[0]
    R.append((x["cl"], x["b"], n))
rk = {}
for c in range(1, 11):
    for i, (cl, b, n) in enumerate(sorted([r for r in R if r[0] == c], key=lambda r: (r[2], r[1]))):
        rk[(cl, b)] = i
con.execute("CREATE TABLE r (cl INT, b INT, rk INT, grp INT)")
con.executemany("INSERT INTO r VALUES (?, ?, ?, ?)", [(x["cl"], x["b"], rk[(x["cl"], x["b"])], cg[x["cat"]]) for x in S])
first = lambda col: f"(SELECT r.b FROM r WHERE r.cl = e.cl AND ({col} >> r.b) & 1 = 1 ORDER BY r.rk LIMIT 1)"
con.execute(f"CREATE TABLE a AS SELECT e.ckey, e.cl, e.d, e.cell, {first('e.p')} AS b, 1 AS step FROM e WHERE e.p <> 0")
con.execute("CREATE TABLE l AS SELECT e.ckey, e.k, e.sh, e.cl, e.d, e.cell, e.q, dm.ok FROM e JOIN dm USING (cl, d) WHERE e.p = 0")
con.execute("CREATE TABLE h (ckey BIGINT, grp INT)")
for cat, g in cg.items():
    if mask(cat, "w6"):
        con.execute(f"INSERT INTO h SELECT l.ckey, {g} FROM l JOIN _m f ON f.K = l.k AND ((f.M >> l.sh) & 1) = 1")
con.execute("""INSERT INTO a SELECT l.ckey, l.cl, l.d, l.cell, arg_max(r.b, x.n * 100 - r.rk), 2
               FROM l JOIN (SELECT ckey, grp, count(*) AS n FROM h GROUP BY ckey, grp) x USING (ckey)
               JOIN r ON r.cl = l.cl AND r.grp = x.grp AND (l.ok >> r.b) & 1 = 1
               GROUP BY l.ckey, l.cl, l.d, l.cell""")
con.execute("CREATE TABLE l3 AS SELECT * FROM l WHERE ckey NOT IN (SELECT ckey FROM a)")
con.execute(f"INSERT INTO a SELECT e.ckey, e.cl, e.d, e.cell, {first('e.q')}, 3 FROM l3 AS e WHERE e.q <> 0")
dflt = {x["cl"]: x["b"] for x in S if x["dflt"]}
con.execute("CREATE TABLE df (cl INT, b INT)"); con.executemany("INSERT INTO df VALUES (?, ?)", list(dflt.items()))
con.execute("INSERT INTO a SELECT l3.ckey, l3.cl, l3.d, l3.cell, df.b, 4 FROM l3 JOIN df USING (cl) WHERE l3.ckey NOT IN (SELECT ckey FROM a)")
steps = CFG.get("steps", [1, 2, 3, 4])
con.execute(f"DELETE FROM a WHERE step NOT IN ({','.join(map(str, steps))})")
pm = [(x["cl"], x["b"], "ЦФО", x["pc"]) for x in S] + [(x["cl"], x["b"], "СЗФО", x["ps"]) for x in S]
con.execute("CREATE TABLE pm (cl INT, b INT, d VARCHAR, id_promo INT)"); con.executemany("INSERT INTO pm VALUES (?, ?, ?, ?)", pm)
bad = con.execute("SELECT count(*) FROM a LEFT JOIN pm USING (cl, b, d) WHERE pm.id_promo IS NULL OR pm.id_promo = 0").fetchone()[0]
con.execute("""CREATE TABLE o AS SELECT pm.id_promo, (a.ckey & 4294967295)::INT AS id_contact, a.cl, a.d, a.cell, a.step
               FROM a JOIN pm USING (cl, b, d) WHERE pm.id_promo <> 0""")
tot = con.execute("SELECT count(*), count(DISTINCT id_contact) FROM o").fetchone()
assert tot[0] == tot[1], tot
con.execute(f"COPY (SELECT id_promo, id_contact FROM o ORDER BY id_promo, id_contact) TO '{W}/dco25.csv' (HEADER false)")
con.execute(f"COPY (SELECT id_contact, cell, step FROM o) TO '{W}/dco25_cells.csv' (HEADER false)")   # для оценки эффекта по ячейкам
print("ВСЕГО", tot, "без акции", bad, "в ячейках", con.execute("SELECT count(*) FROM e").fetchone()[0], flush=True)
print("ШАГИ", con.execute("SELECT step, count(*) FROM o GROUP BY 1 ORDER BY 1").fetchall())
print("ЯЧЕЙКИ", con.execute("SELECT cell, count(*) FROM o GROUP BY 1 ORDER BY 1").fetchall())
for row in con.execute("""SELECT id_promo, count(*) n, count(*) FILTER (WHERE d='ЦФО') cfo, count(*) FILTER (WHERE d='СЗФО') szfo,
                          count(*) FILTER (WHERE step=1) s1, count(*) FILTER (WHERE step=2) s2, count(*) FILTER (WHERE step=3) s3,
                          count(*) FILTER (WHERE step=4) s4, string_agg(DISTINCT cl::VARCHAR, ',') cls FROM o GROUP BY 1 ORDER BY 1""").fetchall():
    print("P\t" + "\t".join(map(str, row)))
for row in con.execute("SELECT cl, cell, count(*) FROM o GROUP BY 1, 2 ORDER BY 1, 2").fetchall():
    print("CL\t" + "\t".join(map(str, row)))
print("DONE", round(time.time() - t0), flush=True)
