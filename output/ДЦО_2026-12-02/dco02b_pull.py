# ДЦО ср 02.12.2026, добавка 35 акций 101709–101743 (Елена 30.11 «3 б»): места 66–100 жадного подбора 29.11 (curve.txt) —
# только клиентам, которых нет в списках 101644–101708. Только чтение mci_model. Запуск в контейнере cvm-api на ru:
#   python mk_pull02b.py && ssh kz 'ssh ru "docker exec -i cvm-api python -"' < dco02b_pull_run.py
# Шаблон — dco02_pull.py (ревью sql-senior 29.11). Отличия:
#   · номера: проверка, что 101709–101743 свободны в I_PROMO;
#   · база — тот же снимок клиентов 29.11 (дата 28.11), минус клиенты списков 101644–101708 (I_PROMO_OFFER, как cover_pull.py 26.11);
#   · товары — только 35 кодов GOLD добавки; окно покупок то же (18.10–28.11), SQL покупок без изменений;
#   · раздача здесь же (duckdb): клиенту — акция его самого частого товара из добавки, в округе его магазина
#     (затем глубже скидка — у «на второй» половина, затем свежее покупка, затем место в подборе), как assign02.py.
# Результат — /tmp/dco0212b: dco02b.csv (id_promo, id_contact), печать REF <номер> <клиентов>.
import sys, csv, time, pathlib, pyodbc, duckdb
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
t0 = time.time(); W = pathlib.Path("/tmp/dco0212b"); W.mkdir(exist_ok=True)
UNITS = []   # (k, номер, GOLD, typ, disc, округа через запятую) — подставляется mk_pull02b.py
SNAP = "snapshot_20261129_072021.duckdb"
if (W / "dco02b.csv").exists():
    print("dco02b.csv уже есть"); raise SystemExit
s = Settings.from_env()
cn = pyodbc.connect(s.connection_string(), timeout=30, autocommit=True); cn.timeout = 2400
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("SET NOCOUNT ON;")

# 0. номера добавки свободны
cur.execute("select ID_PROMO, PROMO_NAME from dbo.I_PROMO (nolock) where ID_COMPANY = 1 and ID_PROMO between 101709 and 101743")
busy = cur.fetchall()
if busy:
    raise SystemExit(f"номера заняты: {busy[:5]}")
print("номера 101709–101743 свободны", flush=True)

# 1. клиенты первых 65 списков (ЦГ и КГ)
cur.execute("""SELECT DISTINCT o.ID_CONTACT FROM dbo.I_PROMO_OFFER AS o (nolock)
               WHERE o.ID_PROMO BETWEEN 101644 AND 101708 AND o.ID_COMPANY = 1 AND o.ID_CONTACT IS NOT NULL""")
nc = 0
with open(W / "covered.csv", "w", newline="") as fh:
    wr = csv.writer(fh)
    while True:
        rs = cur.fetchmany(200000)
        if not rs: break
        wr.writerows(rs); nc += len(rs)
print("в списках 101644–101708", nc, flush=True)
if nc != 1716961:   # эталон state02.out: ЦГ 1 545 228 + КГ 171 733, клиент один раз (ревью sql-senior 30.11, страховка А)
    raise SystemExit(f"в списках 101644–101708 прочитано {nc}, ожидалось 1 716 961")

# 2. база рассылки из того же снимка минус клиенты первых 65 списков
sql = open("/srv/cvm_api/sql/dco/district_cities.sql", encoding="utf-8").read()
cur.execute("\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")))
cities = {1: [], 2: []}
for cid, did in cur.fetchall():
    if int(did) in cities: cities[int(did)].append(int(cid))
c1 = ",".join(map(str, cities[1])); c2 = ",".join(map(str, cities[2]))
con = duckdb.connect(str(W / "b.duckdb"))
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute(f"ATTACH '/srv/cvm_api/data/contact_bi/{SNAP}' AS s (READ_ONLY)")
con.execute(f"""CREATE OR REPLACE TABLE e0 AS
    SELECT DISTINCT (c.ckey & 4294967295)::INT AS id_contact, CASE WHEN c.k_city IN ({c1}) THEN 'ЦФО' ELSE 'СЗФО' END AS d
    FROM s.c AS c
    WHERE c.org = 1 AND c.k_push_app = 1 AND c.k_segment IN (1, 2, 3) AND c.k_city IN ({c1},{c2})""")
con.execute("DETACH s")
con.execute(f"CREATE OR REPLACE TABLE cov AS SELECT * FROM read_csv('{W}/covered.csv', header=false, columns={{'id_contact':'INTEGER'}})")
con.execute("CREATE OR REPLACE TABLE e AS SELECT * FROM e0 WHERE id_contact NOT IN (SELECT id_contact FROM cov)")
print("база", con.execute("SELECT count(*) FROM e0").fetchone()[0], "из них в списках 65",
      con.execute("SELECT count(*) FROM e0 WHERE id_contact IN (SELECT id_contact FROM cov)").fetchone()[0],
      "остаётся", con.execute("SELECT count(*), count(DISTINCT id_contact) FROM e").fetchone(), flush=True)
ids = [r[0] for r in con.execute("SELECT DISTINCT id_contact FROM e ORDER BY 1").fetchall()]

# 3. клиенты и товары во временные таблицы (как dco02_pull.py)
cur.execute("DROP TABLE IF EXISTS #o0; CREATE TABLE #o0 (ID_CONTACT int NOT NULL);")
cur.fast_executemany = True
for i in range(0, len(ids), 200000):
    cur.executemany("INSERT INTO #o0 (ID_CONTACT) VALUES (?)", [(x,) for x in ids[i:i + 200000]])
cur.execute("""DROP TABLE IF EXISTS #o; SELECT DISTINCT ID_CONTACT INTO #o FROM #o0; DROP TABLE #o0;
               CREATE CLUSTERED COLUMNSTORE INDEX cx_o ON #o;""")
cur.execute("SELECT COUNT(*) FROM #o"); print("#o", cur.fetchone()[0], round(time.time() - t0), flush=True)
golds = sorted({u[2] for u in UNITS})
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

# 4. покупки: клиент × товар за 6 недель — SQL без изменений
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
print("#b собрана", round(time.time() - t0), flush=True)
cur.execute("SELECT ID_CONTACT, ID_KEY, CHECKS, LAST_DATA FROM #b;")
n = 0
with open(W / "buy.csv", "w", newline="") as fh:
    wr = csv.writer(fh)
    while True:
        rs = cur.fetchmany(200000)
        if not rs: break
        wr.writerows(rs); n += len(rs)
cn.close()
print("buy строк", n, "сек", round(time.time() - t0), flush=True)

# 5. раздача (как assign02.py, режим assign)
con.execute(f"""CREATE OR REPLACE TABLE b AS SELECT * FROM read_csv('{W}/buy.csv', header=false,
                columns={{'id_contact':'INTEGER','id_product':'BIGINT','checks':'INTEGER','last_data':'DATE'}})""")
con.execute("CREATE OR REPLACE TABLE g (gold VARCHAR, id_product BIGINT)")
con.executemany("INSERT INTO g VALUES (?, ?)", [tuple(r) for r in gp])
con.execute("CREATE OR REPLACE TABLE x (k INTEGER, num INTEGER, gold VARCHAR, typ VARCHAR, disc INTEGER, ds VARCHAR)")
con.executemany("INSERT INTO x VALUES (?, ?, ?, ?, ?, ?)", UNITS)
con.execute("""CREATE OR REPLACE TABLE cu AS SELECT x.num, trim(dd.d) AS d, g.id_product
               FROM x, unnest(string_split(x.ds, ',')) AS dd(d) JOIN g ON g.gold = x.gold""")
con.execute("""CREATE OR REPLACE TABLE pick AS
    SELECT b.id_contact, x.num, b.checks
    FROM b JOIN e ON e.id_contact = b.id_contact
    JOIN cu ON cu.id_product = b.id_product AND cu.d = e.d
    JOIN x ON x.num = cu.num
    QUALIFY row_number() OVER (PARTITION BY b.id_contact
             ORDER BY b.checks DESC, CASE WHEN x.typ = 'C' THEN x.disc / 2.0 ELSE x.disc END DESC, b.last_data DESC, x.k) = 1""")
tot = con.execute("SELECT count(*), count(DISTINCT id_contact) FROM pick").fetchone()
print("раздача", tot, "чеков своего товара: среднее, медиана, % 2+",
      con.execute("SELECT round(avg(checks), 2), median(checks), round(avg((checks >= 2)::INT) * 100, 1) FROM pick").fetchone(), flush=True)
con.execute(f"COPY (SELECT num, id_contact FROM pick ORDER BY 1, 2) TO '{W}/dco02b.tmp' (HEADER false, FORMAT csv)")
(W / "dco02b.tmp").rename(W / "dco02b.csv")
for r in con.execute("SELECT x.num, count(p.id_contact) FROM x LEFT JOIN pick p USING (num) GROUP BY 1 ORDER BY 1").fetchall():
    print("REF", r[0], r[1])
print("DONE", round(time.time() - t0), flush=True)
