# ДЦО ср 02.12.2026, правило «свой товар ДЦО» (решение Елены 29.11: «1 а» — вся база, КГ 10 %; «2 б» — один свой товар в пуше).
# Только чтение mci_model. Запуск в контейнере cvm-api на ru:
#   python mk_pull02.py && ssh kz 'ssh ru "docker exec -i cvm-api python -"' < dco02_pull_run.py
# 0) I_PROMO: занятые номера с 101644 и акции, идущие 02.12 (пересечения пушей);
# 1) база рассылки — снимок конструктора 29.11 (дата 28.11): org 1, пуш и приложение, сегменты 1–3 (Активные, Новые), город ЦФО/СЗФО;
# 2) товары ДЦО на 02.12 (cand02.tsv, 1 778 кодов GOLD) → ID_PRODUCT (I_PRODUCT, GOLD + '_0'), проверка «один товар на код»;
# 3) покупки этих товаров клиентами базы за 6 недель 18.10–28.11 (витрина I_CLIENT_ITEM_KEY_DAY, KEY_TYPE 1, организации 1 и 3 вместе):
#    клиент × товар — чеков и последний день. Шаблон — cover_pull.py 26.11 (ревью sql-senior: «запускать без правок»).
# Ревью sql-senior 29.11 (круг 1): правки 1–3 внесены (NOCOUNT на сессию, результат сначала в #b, проверка повтора в начале).
# Результат — /tmp/dco0212: base.csv (id_contact, d), gold.csv (gold, id_product), buy.csv (id_contact, id_product, checks, last_data).
import sys, csv, json, time, pathlib, pyodbc, duckdb
sys.path.insert(0, "/srv/cvm_api")
from app.config import Settings
t0 = time.time(); W = pathlib.Path("/tmp/dco0212"); W.mkdir(exist_ok=True)
GOLDS = []   # коды GOLD кандидатов — подставляются при сборке запуска (mk_pull02.py)
if (W / "buy.csv").exists():
    print("buy.csv уже есть"); raise SystemExit
s = Settings.from_env()
cn = pyodbc.connect(s.connection_string(), timeout=30, autocommit=True); cn.timeout = 2400
cur = cn.cursor(); cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;")
cur.execute("SET NOCOUNT ON;")

# 0. номера и пуши 02.12
cur.execute("""select ID_PROMO, PROMO_NAME, START_DATE, FINISH_DATE, CHANNEL
               from dbo.I_PROMO (nolock)
               where ID_COMPANY = 1 and (ID_PROMO >= 101644 or (START_DATE <= '20261202' and FINISH_DATE >= '20261202' and CHANNEL = N'PUSH'))
               order by ID_PROMO""")
for r in cur.fetchall():
    print("I_PROMO", *r, flush=True)

# 1. база рассылки из снимка конструктора
sql = open("/srv/cvm_api/sql/dco/district_cities.sql", encoding="utf-8").read()
cur.execute("\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")))
cities = {1: [], 2: []}
for cid, did in cur.fetchall():
    if int(did) in cities: cities[int(did)].append(int(cid))
c1 = ",".join(map(str, cities[1])); c2 = ",".join(map(str, cities[2]))
snap = json.load(open("/srv/cvm_api/data/contact_bi/current.json"))
print("снимок", snap, flush=True)
con = duckdb.connect()
con.execute("SET memory_limit='3GB'; SET threads=2")
con.execute(f"ATTACH '/srv/cvm_api/data/contact_bi/{snap['file']}' AS s (READ_ONLY)")
con.execute(f"""CREATE TABLE e AS
    SELECT DISTINCT (c.ckey & 4294967295)::INT AS id_contact, CASE WHEN c.k_city IN ({c1}) THEN 'ЦФО' ELSE 'СЗФО' END AS d
    FROM s.c AS c
    WHERE c.org = 1 AND c.k_push_app = 1 AND c.k_segment IN (1, 2, 3) AND c.k_city IN ({c1},{c2})""")
print("база", con.execute("SELECT count(*), count(DISTINCT id_contact), count(*) FILTER (WHERE d = 'ЦФО') FROM e").fetchone(), flush=True)
con.execute(f"COPY e TO '{W}/base.csv' (HEADER false)")
ids = [r[0] for r in con.execute("SELECT DISTINCT id_contact FROM e ORDER BY 1").fetchall()]

# 2. клиенты и товары во временные таблицы
cur.execute("DROP TABLE IF EXISTS #o0; CREATE TABLE #o0 (ID_CONTACT int NOT NULL);")
cur.fast_executemany = True
for i in range(0, len(ids), 200000):
    cur.executemany("INSERT INTO #o0 (ID_CONTACT) VALUES (?)", [(x,) for x in ids[i:i + 200000]])
cur.execute("""DROP TABLE IF EXISTS #o; SELECT DISTINCT ID_CONTACT INTO #o FROM #o0; DROP TABLE #o0;
               CREATE CLUSTERED COLUMNSTORE INDEX cx_o ON #o;""")
cur.execute("SELECT COUNT(*) FROM #o"); print("#o", cur.fetchone()[0], round(time.time() - t0), flush=True)
cur.execute("DROP TABLE IF EXISTS #g; CREATE TABLE #g (GOLD varchar(40) NOT NULL PRIMARY KEY);")
cur.executemany("INSERT INTO #g (GOLD) VALUES (?)", [(g,) for g in sorted(set(GOLDS))])
cur.fast_executemany = False
cur.execute("""SELECT g.GOLD, ID_PRODUCT = CAST(p.ID_PRODUCT AS bigint)
               FROM #g AS g JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = g.GOLD + '_0' AND p.ID_COMPANY = 1""")
gp = cur.fetchall()
with open(W / "gold.csv", "w", newline="") as fh:
    csv.writer(fh).writerows(gp)
multi = [g for g in {r[0] for r in gp} if sum(1 for r in gp if r[0] == g) > 1]
print("кодов", len(set(GOLDS)), "сопоставлено", len({r[0] for r in gp}), "несколько товаров на код", multi[:20], flush=True)
cur.execute("DROP TABLE IF EXISTS #p; CREATE TABLE #p (ID_KEY bigint NOT NULL PRIMARY KEY);")
cur.execute("""INSERT INTO #p (ID_KEY) SELECT DISTINCT CAST(p.ID_PRODUCT AS bigint)
               FROM #g AS g JOIN dbo.I_PRODUCT AS p (nolock) ON p.ID_PRODUCT_EXTERNAL = g.GOLD + '_0' AND p.ID_COMPANY = 1;""")

# 3. покупки: клиент × товар за 6 недель
cur.execute("SELECT TOP (1) 1 FROM dbo.I_CLIENT_ITEM_KEY_DAY (nolock) WHERE DATA = '20261128' AND ID_COMPANY = 1")
print("витрина за 28.11", "есть" if cur.fetchone() else "НЕТ", flush=True)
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
f = W / "buy.csv"
cur.execute(SQL)
print("#b собрана", round(time.time() - t0), flush=True)
cur.execute("SELECT ID_CONTACT, ID_KEY, CHECKS, LAST_DATA FROM #b;")
n = 0; tmp = f.with_suffix(".tmp")
with open(tmp, "w", newline="") as fh:
    wr = csv.writer(fh)
    while True:
        rs = cur.fetchmany(200000)
        if not rs: break
        wr.writerows(rs); n += len(rs)
tmp.rename(f)
print("buy строк", n, "сек", round(time.time() - t0), flush=True)
print("DONE", flush=True)
