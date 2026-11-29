# ДЦО 02.12, добавка: убрать из раздачи добавки клиентов, которые были в раздаче первых 65 акций 29.11, но не попали в их списки
# (нет пуша/токена или глобальная КГ — скрипт обменника отсеял их 29.11 и отсеет снова; иначе у части акций < 80 % раздачи).
# Признак — как в раздаче 29.11 (assign02.py): клиент покупал за 6 недель товар одной из первых 65 акций в округе своего магазина.
# SQL — тот же, что dco02b_pull.py / dco02_pull.py (ревью sql-senior 29.11 и 30.11), меняется только список товаров (65 кодов GOLD первых акций,
# подмножество проверенных 1 778). Только чтение mci_model. Вход: /tmp/dco0212b/b.duckdb (e — база без списков 65, pick — раздача добавки).
# Выход: dco02b.csv перезаписывается (прежний — dco02b_all.csv), печать REF.
import sys, csv, time, pathlib, shutil, pyodbc, duckdb
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
t0 = time.time(); W = pathlib.Path("/tmp/dco0212b")
U65 = []   # (GOLD, округа через запятую) первых 65 акций — подставляется mk_excl02b.py
assert len(U65) == 65
if (W / "dco02b_all.csv").exists():
    print("уже сделано"); raise SystemExit
con = duckdb.connect(str(W / "b.duckdb"))
con.execute("SET memory_limit='3GB'; SET threads=2")
ids = [r[0] for r in con.execute("SELECT DISTINCT id_contact FROM e ORDER BY 1").fetchall()]
s = Settings.from_env()
cn = pyodbc.connect(s.connection_string(), timeout=30, autocommit=True); cn.timeout = 2400
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("SET NOCOUNT ON;")
cur.execute("DROP TABLE IF EXISTS #o0; CREATE TABLE #o0 (ID_CONTACT int NOT NULL);")
cur.fast_executemany = True
for i in range(0, len(ids), 200000):
    cur.executemany("INSERT INTO #o0 (ID_CONTACT) VALUES (?)", [(x,) for x in ids[i:i + 200000]])
cur.execute("""DROP TABLE IF EXISTS #o; SELECT DISTINCT ID_CONTACT INTO #o FROM #o0; DROP TABLE #o0;
               CREATE CLUSTERED COLUMNSTORE INDEX cx_o ON #o;""")
cur.execute("SELECT COUNT(*) FROM #o"); print("#o", cur.fetchone()[0], round(time.time() - t0), flush=True)
golds = sorted({u[0] for u in U65})
cur.execute("DROP TABLE IF EXISTS #g; CREATE TABLE #g (GOLD varchar(40) NOT NULL PRIMARY KEY);")
cur.executemany("INSERT INTO #g (GOLD) VALUES (?)", [(g,) for g in golds])
cur.fast_executemany = False
cur.execute("""SELECT g.GOLD, ID_PRODUCT = CAST(p.ID_PRODUCT AS bigint)
               FROM #g AS g JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = g.GOLD + '_0' AND p.ID_COMPANY = 1""")
gp = cur.fetchall()
miss = sorted(set(golds) - {r[0] for r in gp})
multi = sorted({r[0] for r in gp if sum(1 for q in gp if q[0] == r[0]) > 1})
print("кодов", len(golds), "сопоставлено", len({r[0] for r in gp}), "нет товара", miss, "несколько товаров на код", multi, flush=True)
if miss or multi:
    raise SystemExit("товар акции не один")
cur.execute("DROP TABLE IF EXISTS #p; CREATE TABLE #p (ID_KEY bigint NOT NULL PRIMARY KEY);")
cur.execute("""INSERT INTO #p (ID_KEY) SELECT DISTINCT CAST(p.ID_PRODUCT AS bigint)
               FROM #g AS g JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = g.GOLD + '_0' AND p.ID_COMPANY = 1;""")
SQL = """
SET NOCOUNT ON;
DECLARE @t date = '20261128';
DECLARE @f date = DATEADD(day, -41, @t);
DROP TABLE IF EXISTS #b;
CREATE TABLE #b (ID_CONTACT int NOT NULL, ID_KEY bigint NOT NULL, CHECKS int NOT NULL, LAST_DATA date NOT NULL, INDEX cx_b CLUSTERED COLUMNSTORE);
INSERT INTO #b WITH (TABLOCK) (ID_CONTACT, ID_KEY, CHECKS, LAST_DATA)
SELECT d.ID_CONTACT, d.ID_KEY, SUM(d.CHECKS), MAX(d.DATA)
FROM dbo.I_CLIENT_ITEM_KEY_DAY AS d (nolock)
JOIN #p AS p ON p.ID_KEY = d.ID_KEY
JOIN #o AS o ON o.ID_CONTACT = d.ID_CONTACT
WHERE d.DATA >= @f AND d.DATA <= @t AND d.ID_COMPANY = 1 AND d.KEY_TYPE <= 1
GROUP BY d.ID_CONTACT, d.ID_KEY
OPTION (RECOMPILE, MAX_GRANT_PERCENT = 10);
"""
cur.execute(SQL)
cur.execute("SELECT ID_CONTACT, ID_KEY, CHECKS, LAST_DATA FROM #b;")
n = 0
with open(W / "buy65.csv", "w", newline="") as fh:
    wr = csv.writer(fh)
    while True:
        rs = cur.fetchmany(200000)
        if not rs: break
        wr.writerows(rs); n += len(rs)
cn.close()
print("buy65 строк", n, "сек", round(time.time() - t0), flush=True)
con.execute(f"""CREATE OR REPLACE TABLE b65 AS SELECT * FROM read_csv('{W}/buy65.csv', header=false,
                columns={{'id_contact':'INTEGER','id_product':'BIGINT','checks':'INTEGER','last_data':'DATE'}})""")
con.execute("CREATE OR REPLACE TABLE g65 (gold VARCHAR, id_product BIGINT)")
con.executemany("INSERT INTO g65 VALUES (?, ?)", [tuple(r) for r in gp])
con.execute("CREATE OR REPLACE TABLE x65 (gold VARCHAR, ds VARCHAR)")
con.executemany("INSERT INTO x65 VALUES (?, ?)", U65)
con.execute("""CREATE OR REPLACE TABLE f65 AS SELECT DISTINCT b.id_contact
    FROM b65 b JOIN e ON e.id_contact = b.id_contact
    JOIN g65 g ON g.id_product = b.id_product
    JOIN (SELECT x.gold, trim(dd.d) AS d FROM x65 x, unnest(string_split(x.ds, ',')) AS dd(d)) xd ON xd.gold = g.gold AND xd.d = e.d""")
print("в базе без списков 65 — были в раздаче 65 (свой товар первых 65)", con.execute("SELECT count(*) FROM f65").fetchone()[0],
      "из них в раздаче добавки", con.execute("SELECT count(*) FROM pick WHERE id_contact IN (SELECT id_contact FROM f65)").fetchone()[0], flush=True)
shutil.copy(W / "dco02b.csv", W / "dco02b_all.csv")
con.execute("CREATE OR REPLACE TABLE pick2 AS SELECT * FROM pick WHERE id_contact NOT IN (SELECT id_contact FROM f65)")
tot = con.execute("SELECT count(*), count(DISTINCT id_contact) FROM pick2").fetchone()
print("раздача без них", tot, "чеков своего товара: среднее, медиана, % 2+",
      con.execute("SELECT round(avg(checks), 2), median(checks), round(avg((checks >= 2)::INT) * 100, 1) FROM pick2").fetchone(), flush=True)
con.execute(f"COPY (SELECT num, id_contact FROM pick2 ORDER BY 1, 2) TO '{W}/dco02b.tmp' (HEADER false, FORMAT csv)")
(W / "dco02b.tmp").replace(W / "dco02b.csv")
for r in con.execute("SELECT x.num, count(p.id_contact) FROM x LEFT JOIN pick2 p USING (num) GROUP BY 1 ORDER BY 1").fetchall():
    print("REF", r[0], r[1])
print("DONE", round(time.time() - t0), flush=True)
